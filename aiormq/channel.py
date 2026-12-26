import asyncio
import io
import logging
from collections import OrderedDict
from collections.abc import AsyncGenerator, Callable, Mapping
from contextlib import asynccontextmanager
from functools import partial, wraps
from io import BytesIO
from random import getrandbits
from types import MappingProxyType
from typing import Any, Literal, TypeVar, overload
from uuid import UUID

import pamqp.frame
from pamqp import commands as spec
from pamqp.base import Frame
from pamqp.body import ContentBody
from pamqp.constants import REPLY_SUCCESS
from pamqp.header import ContentHeader

from aiormq.tools import Countdown, awaitable

from .abc import (
    AbstractChannel, AbstractConnection, ArgumentsType, ChannelFrame,
    ConfirmationFrameType, ConsumerCallback, ConsumerCancelCallback,
    DeliveredMessage, ExceptionType,
    FrameType, GetResultType, InvalidContentHeader, ReturnCallback,
    RpcReturnType, TimeoutType,
)
from .base import Base
from .exceptions import (
    AMQPChannelError, AMQPError, ChannelAccessRefused, ChannelClosed,
    ChannelInvalidStateError, ChannelLockedResource, ChannelNotFoundEntity,
    ChannelPreconditionFailed, DeliveryError, DuplicateConsumerTag,
    InvalidFrameError, MethodNotImplemented, PublishError,
)


log = logging.getLogger(__name__)


EXCEPTION_MAPPING: Mapping[int, type[AMQPChannelError]] = MappingProxyType({
    403: ChannelAccessRefused,
    404: ChannelNotFoundEntity,
    405: ChannelLockedResource,
    406: ChannelPreconditionFailed,
})


T = TypeVar("T")

# AMQP 0-9-1 reply code "syntax-error": a frame contains illegal values.
SYNTAX_ERROR = 502

# Methods that precede a content header on the client side.
ContentMethod = spec.Basic.Deliver | spec.Basic.GetOk | spec.Basic.Return

TaskFunctionType = Callable[..., T]


def task(func: TaskFunctionType) -> TaskFunctionType:
    """Run the method as a channel task. Reject the call on a closed channel.

    A call that starts after the channel closed would create a future in
    a rejected FutureStore and wait for it forever.
    """
    @wraps(func)
    async def wrap(self: "Channel", *args: Any, **kwargs: Any) -> Any:
        if self.is_closed:
            raise ChannelInvalidStateError("%r closed" % self)
        return await self.create_task(func(self, *args, **kwargs))

    return wrap


def exception_by_code(frame: spec.Channel.Close) -> AMQPError:
    if frame.reply_code is None:
        return ChannelClosed(frame.reply_code, frame.reply_text)

    exception_class = EXCEPTION_MAPPING.get(frame.reply_code)

    if exception_class is None:
        return ChannelClosed(frame.reply_code, frame.reply_text)

    return exception_class(frame.reply_text)


def _check_routing_key(key: str) -> None:
    if len(key) > 255:
        raise ValueError("Routing key too long (max 255 bytes)")


class Returning(asyncio.Future):
    pass


ConfirmationType = asyncio.Future | Returning


class Channel(Base, AbstractChannel):
    # noinspection PyTypeChecker
    CONTENT_FRAME_SIZE = len(pamqp.frame.marshal(ContentBody(b""), 0))
    CHANNEL_CLOSE_TIMEOUT = 10
    confirmations: dict[int, ConfirmationType]

    def __init__(
        self,
        connector: AbstractConnection,
        number: int,
        publisher_confirms: bool = True,
        frame_buffer: int | None = None,
        on_return_raises: bool = True,
    ):

        super().__init__(loop=connector.loop, parent=connector)

        self.connection = connector

        if (
            publisher_confirms and not connector.publisher_confirms
        ):  # pragma: no cover
            raise ValueError("Server doesn't support publisher confirms")

        self.consumers: dict[str, ConsumerCallback] = {}
        # The broker expects no answer for a delivery to these consumers.
        self.__no_ack_consumers: set[str] = set()
        self.__getter_no_ack = False
        self.confirmations = OrderedDict()
        self.message_id_delivery_tag: dict[str, int] = dict()

        self.delivery_tag = 0

        self.getter: asyncio.Future | None = None
        self.getter_lock = asyncio.Lock()

        self.frames: asyncio.Queue = asyncio.Queue(maxsize=frame_buffer or 0)

        self.max_content_size = (
            connector.connection_tune.frame_max - self.CONTENT_FRAME_SIZE
        )

        self.__lock = asyncio.Lock()
        self.number: int = number
        self.publisher_confirms = publisher_confirms
        self.rpc_frames: asyncio.Queue = asyncio.Queue(
            maxsize=frame_buffer or 0,
        )
        self.write_queue = connector.write_queue
        # Calls which wait for a place in the write queue
        self.__pending_writes = 0
        self.__no_pending_writes = asyncio.Event()
        self.__no_pending_writes.set()
        self.on_return_raises = on_return_raises
        self.on_return_callbacks: set[ReturnCallback] = set()
        self.on_consumer_cancel_callbacks: set[
            ConsumerCancelCallback
        ] = set()
        self._close_exception: BaseException | None = None

        self.__reader_task = self.create_task(self._reader())

        self.__close_reply_code: int = REPLY_SUCCESS
        self.__close_reply_text: str = ""
        self.__close_class_id: int = 0
        self.__close_method_id: int = 0
        self.__close_event: asyncio.Event = asyncio.Event()
        # True after Channel.Open reached the writer. From that point
        # the broker has (or will have) a channel with this number.
        self.__open_sent = False

    def set_close_reason(
        self, reply_code: int = REPLY_SUCCESS,
        reply_text: str = "", class_id: int = 0, method_id: int = 0,
    ) -> None:
        self.__close_reply_code = reply_code
        self.__close_reply_text = reply_text
        self.__close_class_id = class_id
        self.__close_method_id = method_id

    @property
    @asynccontextmanager
    async def lock(self) -> AsyncGenerator[None, None]:
        """Hold the channel lock. Reject the caller if the channel closed.

        The second check covers a close that happened while the caller
        waited for the lock.
        """
        if self.is_closed:
            raise ChannelInvalidStateError("%r closed" % self)
        async with self.__lock:
            if self.is_closed:
                raise ChannelInvalidStateError("%r closed" % self)
            yield

    async def _get_frame(self) -> FrameType | InvalidContentHeader:
        weight, frame = await self.frames.get()
        self.frames.task_done()
        return frame

    async def _write(self, channel_frame: ChannelFrame) -> None:
        self.__pending_writes += 1
        self.__no_pending_writes.clear()
        try:
            await self.write_queue.put(channel_frame)
        finally:
            self.__pending_writes -= 1
            if not self.__pending_writes:
                self.__no_pending_writes.set()

    async def wait_last_write(self) -> None:
        """Wait until the channel is closed and will not write any frame."""
        await asyncio.wait([self.closing])
        await self.__no_pending_writes.wait()

    def __str__(self) -> str:
        return str(self.number)

    # The overloads give each RPC call the type of its reply frame.
    # A call with nowait=True returns None; see the last overload.
    @overload
    async def rpc(
        self, frame: spec.Channel.Open, timeout: TimeoutType = None,
    ) -> spec.Channel.OpenOk: ...

    @overload
    async def rpc(
        self, frame: spec.Channel.Close, timeout: TimeoutType = None,
    ) -> spec.Channel.CloseOk: ...

    @overload
    async def rpc(
        self, frame: spec.Channel.Flow, timeout: TimeoutType = None,
    ) -> spec.Channel.FlowOk: ...

    @overload
    async def rpc(
        self, frame: spec.Confirm.Select, timeout: TimeoutType = None,
    ) -> spec.Confirm.SelectOk: ...

    @overload
    async def rpc(
        self, frame: spec.Basic.Get, timeout: TimeoutType = None,
    ) -> GetResultType: ...

    @overload
    async def rpc(
        self, frame: spec.Basic.Cancel, timeout: TimeoutType = None,
    ) -> spec.Basic.CancelOk: ...

    @overload
    async def rpc(
        self, frame: spec.Basic.Consume, timeout: TimeoutType = None,
    ) -> spec.Basic.ConsumeOk: ...

    @overload
    async def rpc(
        self, frame: spec.Basic.Qos, timeout: TimeoutType = None,
    ) -> spec.Basic.QosOk: ...

    @overload
    async def rpc(
        self,
        frame: spec.Basic.Recover | spec.Basic.RecoverAsync,
        timeout: TimeoutType = None,
    ) -> spec.Basic.RecoverOk: ...

    @overload
    async def rpc(
        self, frame: spec.Exchange.Declare, timeout: TimeoutType = None,
    ) -> spec.Exchange.DeclareOk: ...

    @overload
    async def rpc(
        self, frame: spec.Exchange.Delete, timeout: TimeoutType = None,
    ) -> spec.Exchange.DeleteOk: ...

    @overload
    async def rpc(
        self, frame: spec.Exchange.Bind, timeout: TimeoutType = None,
    ) -> spec.Exchange.BindOk: ...

    @overload
    async def rpc(
        self, frame: spec.Exchange.Unbind, timeout: TimeoutType = None,
    ) -> spec.Exchange.UnbindOk: ...

    @overload
    async def rpc(
        self, frame: spec.Queue.Declare, timeout: TimeoutType = None,
    ) -> spec.Queue.DeclareOk: ...

    @overload
    async def rpc(
        self, frame: spec.Queue.Delete, timeout: TimeoutType = None,
    ) -> spec.Queue.DeleteOk: ...

    @overload
    async def rpc(
        self, frame: spec.Queue.Bind, timeout: TimeoutType = None,
    ) -> spec.Queue.BindOk: ...

    @overload
    async def rpc(
        self, frame: spec.Queue.Unbind, timeout: TimeoutType = None,
    ) -> spec.Queue.UnbindOk: ...

    @overload
    async def rpc(
        self, frame: spec.Queue.Purge, timeout: TimeoutType = None,
    ) -> spec.Queue.PurgeOk: ...

    @overload
    async def rpc(
        self, frame: spec.Tx.Select, timeout: TimeoutType = None,
    ) -> spec.Tx.SelectOk: ...

    @overload
    async def rpc(
        self, frame: spec.Tx.Commit, timeout: TimeoutType = None,
    ) -> spec.Tx.CommitOk: ...

    @overload
    async def rpc(
        self, frame: spec.Tx.Rollback, timeout: TimeoutType = None,
    ) -> spec.Tx.RollbackOk: ...

    @overload
    async def rpc(
        self, frame: Frame, timeout: TimeoutType = None,
    ) -> RpcReturnType: ...

    @task
    async def rpc(
        self, frame: Frame, timeout: TimeoutType = None,
    ) -> RpcReturnType:

        if self.__close_event.is_set():
            raise ChannelInvalidStateError("Channel closed by RPC timeout")

        countdown = Countdown(timeout)
        lock = self.lock

        async with countdown.enter_context(lock):
            # Another call can close the channel while this call waits for
            # the lock. Do not send a frame on a closed channel.
            if self.__close_event.is_set():
                raise ChannelInvalidStateError("Channel closed by RPC timeout")

            try:
                await countdown(
                    self._write(
                        ChannelFrame.marshall(
                            channel_number=self.number,
                            frames=[frame],
                        ),
                    ),
                )

                if isinstance(frame, spec.Channel.Open):
                    self.__open_sent = True

                # An asynchronous method has no reply. A synchronous method
                # sent with nowait gets no reply either, because AMQP 0-9-1
                # forbids the broker to answer a no-wait request.
                if not frame.synchronous or getattr(frame, "nowait", False):
                    return None

                result = await countdown(self.rpc_frames.get())

                self.rpc_frames.task_done()

                if result.name not in frame.valid_responses:  # pragma: no cover
                    raise InvalidFrameError(frame)

                return result
            except (asyncio.CancelledError, asyncio.TimeoutError):
                if self.is_closed:
                    raise

                await self.__close_after_failure(frame)
                raise

    async def __close_after_failure(self, frame: Frame | None) -> None:
        """Close the channel after a cancelled or timed out RPC call.

        When Channel.Open reached the writer, the broker has a channel
        with this number and a Channel.Close handshake frees the number.
        Otherwise the channel is closed locally.
        """
        self.__close_event.set()

        if not self.__open_sent:
            log.warning(
                "Closing channel %r locally because RPC call %s cancelled "
                "before Channel.Open was sent", self, frame,
            )
            self._close_locally()
            return

        log.warning(
            "Closing channel %r because RPC call %s cancelled", self, frame,
        )

        await self._write(
            ChannelFrame.marshall(
                channel_number=self.number,
                frames=[
                    spec.Channel.Close(
                        class_id=0,
                        method_id=0,
                        reply_code=504,
                        reply_text="RPC timeout on frame {!s}".format(frame),
                    ),
                ],
            ),
        )

    def _close_locally(self) -> None:
        """Close the channel without a Channel.Close handshake.

        Use it only when Channel.Open did not reach the writer. The broker
        has no channel with this number, so the number is free at once.
        """
        self.__close_event.set()
        self.__reader_task.cancel()
        if self.connection.channels.get(self.number) is self:
            del self.connection.channels[self.number]

    async def open(self, timeout: TimeoutType = None) -> spec.Channel.OpenOk:
        try:
            frame: spec.Channel.OpenOk = await self.rpc(
                spec.Channel.Open(), timeout=timeout,
            )

            if self.publisher_confirms:
                await self.rpc(spec.Confirm.Select())
        except BaseException:
            if not self.__close_event.is_set():
                # rpc() did not run, or it failed before its own cleanup.
                # Cancellation before the rpc task starts takes this path,
                # also between Channel.OpenOk and Confirm.Select.
                await self.__close_after_failure(None)
            raise

        if frame is None:  # pragma: no cover
            raise InvalidFrameError(frame)
        return frame

    async def __get_content_frame(self) -> ContentBody:
        content_frame = await self._get_frame()
        if not isinstance(content_frame, ContentBody):
            raise ValueError(
                "Unexpected frame {!r}".format(content_frame),
                content_frame,
            )
        return content_frame

    async def _read_content(
        self,
        frame: spec.Basic.Deliver | spec.Basic.Return | GetResultType,
        header: ContentHeader,
    ) -> DeliveredMessage:
        with BytesIO() as body:
            content: ContentBody | None = None

            if header.body_size:
                content = await self.__get_content_frame()

            while content and body.tell() < header.body_size:
                body.write(content.value)

                if body.tell() < header.body_size:
                    content = await self.__get_content_frame()

            return DeliveredMessage(
                delivery=frame,
                header=header,
                body=body.getvalue(),
                channel=self,
            )

    def __needs_ack(self, delivery: ContentMethod) -> bool:
        match delivery:
            case spec.Basic.Deliver():
                return delivery.consumer_tag not in self.__no_ack_consumers
            case spec.Basic.GetOk():
                return not self.__getter_no_ack
        # The broker returned a message of this publisher.
        return False

    async def __refuse_content(
        self, delivery: ContentMethod, error: Exception,
    ) -> None:
        """Reject a message with an invalid content header, close the channel.

        The channel rejects the message without requeue. If the broker put
        the message back into the queue, each next consumer would fail in
        the same way. The other channels of the connection stay open.
        """
        log.warning(
            "Content header of %r is invalid on %r. The message is "
            "rejected without requeue and the channel closes: %s",
            delivery, self, error,
        )

        frames: list[Frame] = []
        delivery_tag = getattr(delivery, "delivery_tag", None)

        if delivery_tag is not None and self.__needs_ack(delivery):
            frames.append(
                spec.Basic.Reject(delivery_tag=delivery_tag, requeue=False),
            )

        frames.append(
            spec.Channel.Close(
                reply_code=SYNTAX_ERROR,
                reply_text="Content header is invalid",
                class_id=delivery.index >> 16,
                method_id=delivery.index & 0xFFFF,
            ),
        )

        # No other frame must follow Channel.Close on this channel.
        self._close_exception = error
        self.__close_event.set()

        await self.write_queue.put(
            ChannelFrame.marshall(channel_number=self.number, frames=frames),
        )

        # The broker sends the body and possibly other frames before its
        # answer. Read them, a full frame queue would block the connection.
        while True:
            match await self._get_frame():
                case spec.Channel.CloseOk():
                    return
                case spec.Channel.Close():
                    await self.write_queue.put(
                        ChannelFrame.marshall(
                            channel_number=self.number,
                            frames=[spec.Channel.CloseOk()],
                        ),
                    )
                    return

    async def __get_content_header(
        self, delivery: ContentMethod,
    ) -> ContentHeader:
        frame = await self._get_frame()

        if isinstance(frame, InvalidContentHeader):
            await self.__refuse_content(delivery, frame.error)
            raise frame.error

        if not isinstance(frame, ContentHeader):
            raise ValueError(
                "Unexpected frame {!r} instead of ContentHeader".format(frame),
                frame,
            )

        return frame

    @staticmethod
    def _on_consumer_done(task: asyncio.Task) -> None:
        if task.cancelled():
            return
        exception = task.exception()
        if exception is not None:
            log.error("Consumer callback failed", exc_info=exception)

    async def _on_deliver_frame(self, frame: spec.Basic.Deliver) -> None:
        header: ContentHeader = await self.__get_content_header(frame)
        message = await self._read_content(frame, header)

        if frame.consumer_tag is None:
            log.warning("Frame %r has no consumer tag", frame)
            return

        consumer = self.consumers.get(frame.consumer_tag)
        if consumer is not None:
            # noinspection PyAsyncCall
            task = self.create_task(consumer(message))
            task.add_done_callback(self._on_consumer_done)

    async def _on_get_frame(
        self, frame: spec.Basic.GetOk | spec.Basic.GetEmpty,
    ) -> None:
        message = None
        if isinstance(frame, spec.Basic.GetOk):
            header: ContentHeader = await self.__get_content_header(frame)
            message = await self._read_content(frame, header)
        if isinstance(frame, spec.Basic.GetEmpty):
            message = DeliveredMessage(
                delivery=frame,
                header=ContentHeader(),
                body=b"",
                channel=self,
            )

        getter = getattr(self, "getter", None)

        if getter is None:
            raise RuntimeError("Getter is None")

        if getter.done():
            log.error("Got message but no active getter")
            return

        getter.set_result((frame, message))
        return

    async def _on_return_frame(self, frame: spec.Basic.Return) -> None:
        header: ContentHeader = await self.__get_content_header(frame)
        message = await self._read_content(frame, header)
        message_id = message.header.properties.message_id

        if message_id is None:
            log.error("message_id if None on returned message %r", message)
            return

        delivery_tag = self.message_id_delivery_tag.get(message_id)

        if delivery_tag is None:  # pragma: nocover
            log.error("Unhandled message %r returning", message)
            return

        confirmation = self.confirmations.pop(delivery_tag, None)
        if confirmation is None:  # pragma: nocover
            return

        self.confirmations[delivery_tag] = Returning()

        if self.on_return_raises:
            confirmation.set_exception(PublishError(message, frame))
            return

        for cb in self.on_return_callbacks:
            # noinspection PyBroadException
            try:
                cb(message)
            except Exception:
                log.exception("Unhandled return callback exception")

        confirmation.set_result(message)

    def _confirm_delivery(
        self, delivery_tag: int | None,
        frame: ConfirmationFrameType,
    ) -> None:
        if delivery_tag not in self.confirmations:
            return

        confirmation = self.confirmations.pop(delivery_tag)

        if isinstance(confirmation, Returning):
            return
        elif confirmation.done():
            # Cancellation or a publish timeout can precede the broker's reply.
            level = (
                logging.DEBUG if confirmation.cancelled() else logging.WARNING
            )
            log.log(
                level,
                "Delivery tag %r confirmed %r was ignored", delivery_tag, frame,
            )
            return
        elif isinstance(frame, spec.Basic.Ack):
            confirmation.set_result(frame)
            return

        confirmation.set_exception(
            DeliveryError(None, frame),
        )  # pragma: nocover

    async def _on_confirm_frame(self, frame: ConfirmationFrameType) -> None:
        if not self.publisher_confirms:  # pragma: nocover
            return

        if frame.delivery_tag not in self.confirmations:
            log.error("Unexpected confirmation frame %r from broker", frame)
            return

        multiple = getattr(frame, "multiple", False)

        if multiple:
            for delivery_tag in self.confirmations.keys():
                if frame.delivery_tag >= delivery_tag:
                    # Should be called later to avoid keys copying
                    self.loop.call_soon(
                        self._confirm_delivery, delivery_tag, frame,
                    )
        else:
            self._confirm_delivery(frame.delivery_tag, frame)

    async def _on_cancel_frame(
        self,
        frame: spec.Basic.CancelOk | spec.Basic.Cancel,
    ) -> None:
        was_consuming = frame.consumer_tag in self.consumers

        if frame.consumer_tag is not None:
            self.consumers.pop(frame.consumer_tag, None)

        if not isinstance(frame, spec.Basic.Cancel):
            # Basic.CancelOk answers a client basic_cancel() call.
            return

        if was_consuming and self.connection.accept_consumer_cancel_ok:
            # RabbitMQ 4.3 and later keeps the consumer tag until the client
            # answers the broker's Basic.Cancel. The broker always sets the
            # nowait flag in that frame, so only the server capability
            # decides. Older brokers close the channel on an unexpected
            # Basic.CancelOk, therefore the answer stays capability-gated.
            # The queue is a FIFO shared with the connection writer, so a
            # callback that consumes again with the same tag reaches the
            # broker after this answer.
            await self._write(
                ChannelFrame.marshall(
                    channel_number=self.number,
                    frames=[
                        spec.Basic.CancelOk(consumer_tag=frame.consumer_tag),
                    ],
                ),
            )

        # The broker cancelled the consumer, for example because the queue
        # was deleted. Tell the user, a callback error must not stop the
        # channel reader.
        log.warning(
            "Consumer %r cancelled by the broker on %r",
            frame.consumer_tag, self,
        )

        for cb in self.on_consumer_cancel_callbacks:
            # noinspection PyBroadException
            try:
                await awaitable(cb)(frame)
            except Exception:
                log.exception("Unhandled consumer cancel callback exception")

    async def _on_close_frame(self, frame: spec.Channel.Close) -> None:
        exc: BaseException = exception_by_code(frame)
        self._close_exception = exc
        # The connection sends Channel.Close-Ok when this channel is closed.
        self.__close_event.set()
        raise exc

    async def _on_close_ok_frame(self, _: spec.Channel.CloseOk) -> None:
        self.__close_event.set()
        raise ChannelClosed(None, None)

    async def _reader(self) -> None:
        last_exception: BaseException | None = None

        try:
            while True:
                frame = await self._get_frame()
                should_add_to_rpc = False
                match frame:
                    case spec.Basic.Deliver():
                        await self._on_deliver_frame(frame)
                    case spec.Basic.GetOk() | spec.Basic.GetEmpty():
                        await self._on_get_frame(frame)
                        should_add_to_rpc = True
                    case spec.Basic.Return():
                        await self._on_return_frame(frame)
                    case spec.Basic.Cancel():
                        await self._on_cancel_frame(frame)
                    case spec.Basic.CancelOk():
                        await self._on_cancel_frame(frame)
                        should_add_to_rpc = True
                    case spec.Channel.Close():
                        await self._on_close_frame(frame)
                    case spec.Channel.CloseOk():
                        await self._on_close_ok_frame(frame)
                    case spec.Basic.Ack() | spec.Basic.Nack():
                        await self._on_confirm_frame(frame)
                    case _:
                        should_add_to_rpc = True

                if should_add_to_rpc:
                    await self.rpc_frames.put(frame)
        except asyncio.CancelledError as e:
            self.__close_event.set()
            last_exception = e
            return
        except Exception as e:
            last_exception = e
            raise
        finally:
            await self.close(
                last_exception, timeout=self.CHANNEL_CLOSE_TIMEOUT,
            )

    @task
    async def _on_close(self, exc: ExceptionType | None = None) -> None:
        if not self.connection.is_opened or self.__close_event.is_set():
            return

        await self.rpc(
            spec.Channel.Close(
                reply_code=self.__close_reply_code,
                class_id=self.__close_class_id,
                method_id=self.__close_method_id,
            ),
            timeout=self.connection.connection_tune.heartbeat or None,
        )

        await self.__close_event.wait()

    async def basic_get(
        self, queue: str = "", no_ack: bool = False,
        timeout: TimeoutType = None,
    ) -> DeliveredMessage:

        countdown = Countdown(timeout)
        async with countdown.enter_context(self.getter_lock):
            self.getter = self.create_future()
            self.__getter_no_ack = no_ack
            try:
                await self.rpc(
                    spec.Basic.Get(queue=queue, no_ack=no_ack),
                    timeout=countdown.get_timeout(),
                )
            except BaseException:
                self.getter.cancel()
                raise
            else:
                frame: spec.Basic.GetEmpty | spec.Basic.GetOk
                message: DeliveredMessage

                frame, message = await countdown(self.getter)
            finally:
                del self.getter

        return message

    @overload
    async def basic_cancel(
        self, consumer_tag: str, *, nowait: Literal[False] = False,
        timeout: TimeoutType = None,
    ) -> spec.Basic.CancelOk: ...

    @overload
    async def basic_cancel(
        self, consumer_tag: str, *, nowait: Literal[True] = True,
        timeout: TimeoutType = None,
    ) -> None: ...

    async def basic_cancel(
        self, consumer_tag: str, *, nowait: bool = False,
        timeout: TimeoutType = None,
    ) -> spec.Basic.CancelOk | None:
        result = await self.rpc(
            spec.Basic.Cancel(consumer_tag=consumer_tag, nowait=nowait),
            timeout=timeout,
        )

        if nowait:
            # No Basic.CancelOk arrives, so remove the consumer here.
            self.consumers.pop(consumer_tag, None)

        return result

    async def basic_consume(
        self,
        queue: str,
        consumer_callback: ConsumerCallback,
        *,
        no_ack: bool = False,
        exclusive: bool = False,
        arguments: ArgumentsType | None = None,
        consumer_tag: str | None = None,
        timeout: TimeoutType = None,
    ) -> spec.Basic.ConsumeOk:

        consumer_tag = consumer_tag or "ctag%i.%s" % (
            self.number,
            UUID(int=getrandbits(128), version=4).hex,
        )

        if consumer_tag in self.consumers:
            raise DuplicateConsumerTag(self.number)

        self.consumers[consumer_tag] = awaitable(consumer_callback)

        if no_ack:
            self.__no_ack_consumers.add(consumer_tag)
        else:
            self.__no_ack_consumers.discard(consumer_tag)

        return await self.rpc(
            spec.Basic.Consume(
                queue=queue,
                no_ack=no_ack,
                exclusive=exclusive,
                consumer_tag=consumer_tag,
                arguments=arguments,
            ),
            timeout=timeout,
        )

    def _check_not_closed_while_writing(self) -> None:
        """Raise if the channel closed while a frame waited for the queue.

        After a connection loss the queue only releases the waiting calls,
        nobody sends their frames.
        """
        if not self.is_closed:
            return
        if not self._closing.cancelled():
            exc = self._closing.exception()
            if isinstance(exc, Exception):
                raise exc
        raise ChannelInvalidStateError("%r closed" % self)

    async def __send_and_drain(self, frame: Frame, *, wait: bool) -> None:
        drain_future = self.create_future() if wait else None

        try:
            await self._write(
                ChannelFrame.marshall(
                    frames=[frame],
                    channel_number=self.number,
                    drain_future=drain_future,
                ),
            )
            self._check_not_closed_while_writing()
        except BaseException:
            if drain_future is not None:
                drain_future.cancel()
            raise

        if drain_future is not None:
            await drain_future

    async def basic_ack(
        self, delivery_tag: int, multiple: bool = False, wait: bool = True,
    ) -> None:
        if self.is_closed or self.__close_event.is_set():
            raise ChannelInvalidStateError("%r closed" % self)

        await self.__send_and_drain(
            spec.Basic.Ack(delivery_tag=delivery_tag, multiple=multiple),
            wait=wait,
        )

    async def basic_nack(
        self,
        delivery_tag: int,
        multiple: bool = False,
        requeue: bool = True,
        wait: bool = True,
    ) -> None:
        if self.is_closed or self.__close_event.is_set():
            raise ChannelInvalidStateError("%r closed" % self)

        if not self.connection.basic_nack:
            raise MethodNotImplemented

        await self.__send_and_drain(
            spec.Basic.Nack(
                delivery_tag=delivery_tag,
                multiple=multiple,
                requeue=requeue,
            ),
            wait=wait,
        )

    async def basic_reject(
        self, delivery_tag: int, *, requeue: bool = True, wait: bool = True,
    ) -> None:
        if self.is_closed or self.__close_event.is_set():
            raise ChannelInvalidStateError("%r closed" % self)

        await self.__send_and_drain(
            spec.Basic.Reject(delivery_tag=delivery_tag, requeue=requeue),
            wait=wait,
        )

    def _split_body(self, body: bytes) -> list[ContentBody]:
        if not body:
            return []

        if len(body) < self.max_content_size:
            return [ContentBody(body)]

        with io.BytesIO(body) as fp:
            reader = partial(fp.read, self.max_content_size)
            return list(map(ContentBody, iter(reader, b"")))

    @asynccontextmanager
    async def _raise_on_channel_close(self) -> AsyncGenerator[None, None]:
        try:
            yield
        except asyncio.CancelledError as exc:
            # Closing the channel cancels its consumer tasks as well as
            # rejecting pending confirmations. Inside a consumer, expose
            # the error that caused this cancellation to the publisher.
            task = asyncio.current_task()
            if self._closing.done() and not self._closing.cancelled():
                reason = self._close_exception
                if (
                    isinstance(reason, Exception)
                    and self._closing.exception() is reason
                    and len(exc.args) == 1
                    and exc.args[0] is reason
                    and task is not None
                    and task.cancelling() == 1
                ):
                    # Remove only our cancellation. A concurrent external
                    # cancellation must remain a CancelledError.
                    task.uncancel()
                    raise reason from exc
            raise

    async def basic_publish(
        self,
        body: bytes,
        *,
        exchange: str = "",
        routing_key: str = "",
        properties: spec.Basic.Properties | None = None,
        mandatory: bool = False,
        immediate: bool = False,
        timeout: TimeoutType = None,
        wait: bool = True,
    ) -> ConfirmationFrameType | None:
        _check_routing_key(routing_key)
        countdown = Countdown(timeout=timeout)

        publish_frame = spec.Basic.Publish(
            exchange=exchange,
            routing_key=routing_key,
            mandatory=mandatory,
            immediate=immediate,
        )

        content_header = ContentHeader(
            properties=properties or spec.Basic.Properties(delivery_mode=1),
            body_size=len(body),
        )

        if not content_header.properties.message_id:
            # UUID compatible random bytes
            rnd_uuid = UUID(int=getrandbits(128), version=4)
            content_header.properties.message_id = rnd_uuid.hex

        confirmation: asyncio.Future | None = None

        # Keep cancellation in this task: a wait_for task could enqueue a
        # frame just before its caller is cancelled, making rollback unsafe.
        async with (
            self._raise_on_channel_close(),
            asyncio.timeout(countdown.get_timeout()),
        ):
            async with self.lock:
                self.delivery_tag += 1
                delivery_tag = self.delivery_tag
                message_id = content_header.properties.message_id
                drain_future: asyncio.Future | None = None
                sent = False

                try:
                    if self.publisher_confirms:
                        confirmation = self.create_future()
                        self.confirmations[delivery_tag] = confirmation
                        self.message_id_delivery_tag[message_id] = delivery_tag

                        def forget_message_id(_: asyncio.Future) -> None:
                            if self.message_id_delivery_tag.get(
                                message_id,
                            ) == delivery_tag:
                                self.message_id_delivery_tag.pop(message_id)

                    body_frames: list[FrameType | ContentBody]
                    body_frames = [publish_frame, content_header]
                    body_frames += self._split_body(body)

                    drain_future = self.create_future() if wait else None
                    await self._write(
                        ChannelFrame.marshall(
                            frames=body_frames,
                            channel_number=self.number,
                            drain_future=drain_future,
                        ),
                    )
                    self._check_not_closed_while_writing()
                    sent = True
                    if confirmation is not None:
                        confirmation.add_done_callback(forget_message_id)

                    if drain_future is not None:
                        await drain_future
                except BaseException:
                    if not sent:
                        # The broker has not seen this publish. Reuse its
                        # sequence number while still holding the lock.
                        self.delivery_tag -= 1
                        self.confirmations.pop(delivery_tag, None)
                        if self.message_id_delivery_tag.get(
                            message_id,
                        ) == delivery_tag:
                            self.message_id_delivery_tag.pop(message_id)
                        if confirmation is not None:
                            confirmation.cancel()
                    if drain_future is not None:
                        drain_future.cancel()
                    raise

            if confirmation is None:
                return None

            return await confirmation

    async def basic_qos(
        self,
        *,
        prefetch_size: int | None = None,
        prefetch_count: int | None = None,
        global_: bool = False,
        timeout: TimeoutType = None,
    ) -> spec.Basic.QosOk:
        return await self.rpc(
            spec.Basic.Qos(
                prefetch_size=prefetch_size or 0,
                prefetch_count=prefetch_count or 0,
                global_=global_,
            ),
            timeout=timeout,
        )

    @overload
    async def basic_recover(
        self, *, nowait: Literal[False] = False, requeue: bool = False,
        timeout: TimeoutType = None,
    ) -> spec.Basic.RecoverOk: ...

    @overload
    async def basic_recover(
        self, *, nowait: Literal[True] = True, requeue: bool = False,
        timeout: TimeoutType = None,
    ) -> None: ...

    async def basic_recover(
        self, *, nowait: bool = False, requeue: bool = False,
        timeout: TimeoutType = None,
    ) -> spec.Basic.RecoverOk | None:
        frame: spec.Basic.RecoverAsync | spec.Basic.Recover
        if nowait:
            frame = spec.Basic.RecoverAsync(requeue=requeue)
        else:
            frame = spec.Basic.Recover(requeue=requeue)

        return await self.rpc(frame, timeout=timeout)

    @overload
    async def exchange_declare(
        self,
        exchange: str = "",
        *,
        exchange_type: str = "direct",
        passive: bool = False,
        durable: bool = False,
        auto_delete: bool = False,
        internal: bool = False,
        nowait: Literal[False] = False,
        arguments: dict[str, Any] | None = None,
        timeout: TimeoutType = None,
    ) -> spec.Exchange.DeclareOk: ...

    @overload
    async def exchange_declare(
        self,
        exchange: str = "",
        *,
        exchange_type: str = "direct",
        passive: bool = False,
        durable: bool = False,
        auto_delete: bool = False,
        internal: bool = False,
        nowait: Literal[True] = True,
        arguments: dict[str, Any] | None = None,
        timeout: TimeoutType = None,
    ) -> None: ...

    async def exchange_declare(
        self,
        exchange: str = "",
        *,
        exchange_type: str = "direct",
        passive: bool = False,
        durable: bool = False,
        auto_delete: bool = False,
        internal: bool = False,
        nowait: bool = False,
        arguments: dict[str, Any] | None = None,
        timeout: TimeoutType = None,
    ) -> spec.Exchange.DeclareOk | None:
        return await self.rpc(
            spec.Exchange.Declare(
                exchange=str(exchange),
                exchange_type=str(exchange_type),
                passive=bool(passive),
                durable=bool(durable),
                auto_delete=bool(auto_delete),
                internal=bool(internal),
                nowait=bool(nowait),
                arguments=arguments,
            ),
            timeout=timeout,
        )

    @overload
    async def exchange_delete(
        self,
        exchange: str = "",
        *,
        if_unused: bool = False,
        nowait: Literal[False] = False,
        timeout: TimeoutType = None,
    ) -> spec.Exchange.DeleteOk: ...

    @overload
    async def exchange_delete(
        self,
        exchange: str = "",
        *,
        if_unused: bool = False,
        nowait: Literal[True] = True,
        timeout: TimeoutType = None,
    ) -> None: ...

    async def exchange_delete(
        self,
        exchange: str = "",
        *,
        if_unused: bool = False,
        nowait: bool = False,
        timeout: TimeoutType = None,
    ) -> spec.Exchange.DeleteOk | None:
        return await self.rpc(
            spec.Exchange.Delete(
                exchange=exchange, nowait=nowait, if_unused=if_unused,
            ),
            timeout=timeout,
        )

    @overload
    async def exchange_bind(
        self,
        destination: str = "",
        source: str = "",
        routing_key: str = "",
        *,
        nowait: Literal[False] = False,
        arguments: ArgumentsType | None = None,
        timeout: TimeoutType = None,
    ) -> spec.Exchange.BindOk: ...

    @overload
    async def exchange_bind(
        self,
        destination: str = "",
        source: str = "",
        routing_key: str = "",
        *,
        nowait: Literal[True] = True,
        arguments: ArgumentsType | None = None,
        timeout: TimeoutType = None,
    ) -> None: ...

    async def exchange_bind(
        self,
        destination: str = "",
        source: str = "",
        routing_key: str = "",
        *,
        nowait: bool = False,
        arguments: ArgumentsType | None = None,
        timeout: TimeoutType = None,
    ) -> spec.Exchange.BindOk | None:
        _check_routing_key(routing_key)
        return await self.rpc(
            spec.Exchange.Bind(
                destination=destination,
                source=source,
                routing_key=routing_key,
                nowait=nowait,
                arguments=arguments,
            ),
            timeout=timeout,
        )

    @overload
    async def exchange_unbind(
        self,
        destination: str = "",
        source: str = "",
        routing_key: str = "",
        *,
        nowait: Literal[False] = False,
        arguments: ArgumentsType | None = None,
        timeout: TimeoutType = None,
    ) -> spec.Exchange.UnbindOk: ...

    @overload
    async def exchange_unbind(
        self,
        destination: str = "",
        source: str = "",
        routing_key: str = "",
        *,
        nowait: Literal[True] = True,
        arguments: ArgumentsType | None = None,
        timeout: TimeoutType = None,
    ) -> None: ...

    async def exchange_unbind(
        self,
        destination: str = "",
        source: str = "",
        routing_key: str = "",
        *,
        nowait: bool = False,
        arguments: ArgumentsType | None = None,
        timeout: TimeoutType = None,
    ) -> spec.Exchange.UnbindOk | None:
        _check_routing_key(routing_key)
        return await self.rpc(
            spec.Exchange.Unbind(
                destination=destination,
                source=source,
                routing_key=routing_key,
                nowait=nowait,
                arguments=arguments,
            ),
            timeout=timeout,
        )

    async def flow(
        self, active: bool,
        timeout: TimeoutType = None,
    ) -> spec.Channel.FlowOk:
        return await self.rpc(
            spec.Channel.Flow(active=active),
            timeout=timeout,
        )

    @overload
    async def queue_bind(
        self,
        queue: str,
        exchange: str,
        routing_key: str = "",
        nowait: Literal[False] = False,
        arguments: ArgumentsType | None = None,
        timeout: TimeoutType = None,
    ) -> spec.Queue.BindOk: ...

    @overload
    async def queue_bind(
        self,
        queue: str,
        exchange: str,
        routing_key: str = "",
        nowait: Literal[True] = True,
        arguments: ArgumentsType | None = None,
        timeout: TimeoutType = None,
    ) -> None: ...

    async def queue_bind(
        self,
        queue: str,
        exchange: str,
        routing_key: str = "",
        nowait: bool = False,
        arguments: ArgumentsType | None = None,
        timeout: TimeoutType = None,
    ) -> spec.Queue.BindOk | None:
        _check_routing_key(routing_key)
        return await self.rpc(
            spec.Queue.Bind(
                queue=queue,
                exchange=exchange,
                routing_key=routing_key,
                nowait=nowait,
                arguments=arguments,
            ),
            timeout=timeout,
        )

    @overload
    async def queue_declare(
        self,
        queue: str = "",
        *,
        passive: bool = False,
        durable: bool = False,
        exclusive: bool = False,
        auto_delete: bool = False,
        nowait: Literal[False] = False,
        arguments: ArgumentsType | None = None,
        timeout: TimeoutType = None,
    ) -> spec.Queue.DeclareOk: ...

    @overload
    async def queue_declare(
        self,
        queue: str = "",
        *,
        passive: bool = False,
        durable: bool = False,
        exclusive: bool = False,
        auto_delete: bool = False,
        nowait: Literal[True] = True,
        arguments: ArgumentsType | None = None,
        timeout: TimeoutType = None,
    ) -> None: ...

    async def queue_declare(
        self,
        queue: str = "",
        *,
        passive: bool = False,
        durable: bool = False,
        exclusive: bool = False,
        auto_delete: bool = False,
        nowait: bool = False,
        arguments: ArgumentsType | None = None,
        timeout: TimeoutType = None,
    ) -> spec.Queue.DeclareOk | None:
        return await self.rpc(
            spec.Queue.Declare(
                queue=queue,
                passive=bool(passive),
                durable=bool(durable),
                exclusive=bool(exclusive),
                auto_delete=bool(auto_delete),
                nowait=bool(nowait),
                arguments=arguments,
            ),
            timeout=timeout,
        )

    @overload
    async def queue_delete(
        self,
        queue: str = "",
        if_unused: bool = False,
        if_empty: bool = False,
        nowait: Literal[False] = False,
        timeout: TimeoutType = None,
    ) -> spec.Queue.DeleteOk: ...

    @overload
    async def queue_delete(
        self,
        queue: str = "",
        if_unused: bool = False,
        if_empty: bool = False,
        nowait: Literal[True] = True,
        timeout: TimeoutType = None,
    ) -> None: ...

    async def queue_delete(
        self,
        queue: str = "",
        if_unused: bool = False,
        if_empty: bool = False,
        nowait: bool = False,
        timeout: TimeoutType = None,
    ) -> spec.Queue.DeleteOk | None:
        return await self.rpc(
            spec.Queue.Delete(
                queue=queue,
                if_unused=if_unused,
                if_empty=if_empty,
                nowait=nowait,
            ),
            timeout=timeout,
        )

    @overload
    async def queue_purge(
        self, queue: str = "", nowait: Literal[False] = False,
        timeout: TimeoutType = None,
    ) -> spec.Queue.PurgeOk: ...

    @overload
    async def queue_purge(
        self, queue: str = "", nowait: Literal[True] = True,
        timeout: TimeoutType = None,
    ) -> None: ...

    async def queue_purge(
        self, queue: str = "", nowait: bool = False,
        timeout: TimeoutType = None,
    ) -> spec.Queue.PurgeOk | None:
        return await self.rpc(
            spec.Queue.Purge(queue=queue, nowait=nowait),
            timeout=timeout,
        )

    async def queue_unbind(
        self,
        queue: str = "",
        exchange: str = "",
        routing_key: str = "",
        arguments: ArgumentsType | None = None,
        timeout: TimeoutType = None,
    ) -> spec.Queue.UnbindOk:
        _check_routing_key(routing_key)
        return await self.rpc(
            spec.Queue.Unbind(
                routing_key=routing_key,
                arguments=arguments,
                queue=queue,
                exchange=exchange,
            ),
            timeout=timeout,
        )

    async def tx_commit(
        self, timeout: TimeoutType = None,
    ) -> spec.Tx.CommitOk:
        return await self.rpc(spec.Tx.Commit(), timeout=timeout)

    async def tx_rollback(
        self, timeout: TimeoutType = None,
    ) -> spec.Tx.RollbackOk:
        return await self.rpc(spec.Tx.Rollback(), timeout=timeout)

    async def tx_select(self, timeout: TimeoutType = None) -> spec.Tx.SelectOk:
        return await self.rpc(spec.Tx.Select(), timeout=timeout)

    @overload
    async def confirm_delivery(
        self, nowait: Literal[False] = False,
        timeout: TimeoutType = None,
    ) -> spec.Confirm.SelectOk: ...

    @overload
    async def confirm_delivery(
        self, nowait: Literal[True] = True,
        timeout: TimeoutType = None,
    ) -> None: ...

    async def confirm_delivery(
        self, nowait: bool = False,
        timeout: TimeoutType = None,
    ) -> spec.Confirm.SelectOk | None:
        return await self.rpc(
            spec.Confirm.Select(nowait=nowait),
            timeout=timeout,
        )
