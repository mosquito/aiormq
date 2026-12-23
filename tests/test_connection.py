import asyncio
import errno
import inspect
import itertools
import logging
import os
import struct
import ssl
import sys
import uuid
import warnings
from binascii import hexlify
from typing import Any, Optional, Tuple

import aiomisc
import pytest
from pamqp import exceptions as pamqp_exceptions
from pamqp.commands import Basic
from yarl import URL

import aiormq
from aiormq.abc import ChannelFrame, DeliveredMessage, SSLCerts
from aiormq.auth import AuthBase, ExternalAuth, PlainAuth
from aiormq.channel import Channel
from aiormq.exceptions import AMQPConnectionError
from aiormq.connection import (
    Connection,
    SSLContextProvider,
    TransportFactory,
    parse_int,
    parse_timeout,
    parse_bool
)

from .conftest import cert_path


CERT_PATH = os.path.abspath(os.path.join(os.path.dirname(__file__), "certs"))


async def test_simple(amqp_connection: aiormq.Connection):
    channel1 = await amqp_connection.channel()
    await channel1.basic_qos(prefetch_count=1)

    assert channel1.number

    channel2 = await amqp_connection.channel(11)
    assert channel2.number

    await channel1.close()
    await channel2.close()

    channel = await amqp_connection.channel()

    queue = asyncio.Queue()

    deaclare_ok = await channel.queue_declare(auto_delete=True)
    consume_ok = await channel.basic_consume(deaclare_ok.queue, queue.put)
    await channel.basic_publish(b"foo", routing_key=deaclare_ok.queue)

    message: DeliveredMessage = await queue.get()
    assert message.body == b"foo"

    with pytest.raises(aiormq.exceptions.PublishError) as e:
        await channel.basic_publish(
            b"bar", routing_key=deaclare_ok.queue + "foo", mandatory=True,
        )

    message = e.value.message

    assert message.delivery.routing_key == deaclare_ok.queue + "foo"
    assert message.body == b"bar"
    assert "reply_text='NO_ROUTE'" in repr(e.value)
    assert f"routing_key={message.delivery.routing_key!r}" in repr(e.value)

    cancel_ok = await channel.basic_cancel(consume_ok.consumer_tag)
    assert cancel_ok.consumer_tag == consume_ok.consumer_tag
    await channel.queue_delete(deaclare_ok.queue)

    deaclare_ok = await channel.queue_declare(auto_delete=True)
    await channel.basic_publish(b"foo bar", routing_key=deaclare_ok.queue)

    message = await channel.basic_get(deaclare_ok.queue, no_ack=True)
    assert message.body == b"foo bar"

    await amqp_connection.close()

    with pytest.raises(RuntimeError):
        await channel.basic_get(deaclare_ok.queue)

    with pytest.raises(RuntimeError):
        await amqp_connection.channel()


async def test_channel_reuse(amqp_connection: aiormq.Connection):
    for _ in range(10):
        channel = await amqp_connection.channel(channel_number=1)
        await channel.basic_qos(prefetch_count=1)
        await channel.close()
        del channel


async def test_channel_closed_reuse(amqp_connection: aiormq.Connection):
    for _ in range(10):
        channel = await amqp_connection.channel(channel_number=1)
        with pytest.raises(aiormq.ChannelAccessRefused):
            await channel.exchange_declare("", passive=True, auto_delete=True)


async def test_bad_channel(amqp_connection: aiormq.Connection):
    with pytest.raises(ValueError):
        await amqp_connection.channel(65536)

    with pytest.raises(ValueError):
        await amqp_connection.channel(-1)

    channel = await amqp_connection.channel(65535)

    with pytest.raises(aiormq.exceptions.ChannelNotFoundEntity):
        await channel.queue_bind(uuid.uuid4().hex, uuid.uuid4().hex)


async def test_properties(amqp_connection):
    assert amqp_connection.connection_tune.channel_max > 0
    assert amqp_connection.connection_tune.heartbeat > 1
    assert amqp_connection.connection_tune.frame_max > 1024
    await amqp_connection.close()


async def test_open(amqp_connection):
    with pytest.raises(RuntimeError):
        await amqp_connection.connect()

    channel = await amqp_connection.channel()
    await channel.close()
    await amqp_connection.close()


class _TcpTransportFactory(TransportFactory):
    async def create(
            self,
            url: URL,
            **kwargs: Any,
    ) -> Tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        ssl_context_provider = kwargs.pop("ssl_context_provider")
        assert isinstance(ssl_context_provider, SSLContextProvider)

        loop = asyncio.get_event_loop()
        reader = asyncio.StreamReader(loop=loop)
        protocol = asyncio.StreamReaderProtocol(reader, loop=loop)
        if url.scheme == "amqps":
            ssl = await ssl_context_provider.get_context()
        else:
            ssl = None

        transport, _ = await loop.create_connection(
            lambda: protocol, url.host, url.port, ssl=ssl,
        )
        writer = asyncio.StreamWriter(transport, protocol, reader, loop)
        return reader, writer


async def test_open_with_transport_factory(amqp_url):
    async with aiormq.connect(
        amqp_url,
        transport_factory=_TcpTransportFactory(),
    ) as amqp_connection:
        channel = await amqp_connection.channel()
        await channel.close()


async def test_connect_context_manager(amqp_url: URL):
    # aiormq.connect() prepares a connection. The context manager opens it
    # and closes it on exit.
    context = aiormq.connect(amqp_url)
    assert isinstance(context.connection, aiormq.Connection)
    assert not context.connection.is_opened

    async with context as connection:
        assert connection is context.connection
        assert connection.is_opened
        channel = await connection.channel()
        await channel.close()

    assert connection.is_closed


async def test_connect_await(amqp_url: URL):
    # The pre-7.1 form works without a warning.
    with warnings.catch_warnings():
        warnings.filterwarnings("error", message=".*aiormq.connect.*")
        connection = await aiormq.connect(amqp_url)

    assert isinstance(connection, aiormq.Connection)
    assert connection.is_opened
    await connection.close()


async def test_connect_result_is_a_coroutine(amqp_url: URL, event_loop):
    # Callers that need a real coroutine, such as asyncio.create_task(),
    # keep working. connect() is still seen as a coroutine function:
    # inspect.markcoroutinefunction() needs Python 3.12, on 3.11 only the
    # asyncio check sees the legacy mark.
    if sys.version_info >= (3, 12):
        assert inspect.iscoroutinefunction(aiormq.connect)
    else:
        assert asyncio.iscoroutinefunction(aiormq.connect)

    context = aiormq.connect(amqp_url)
    assert asyncio.iscoroutine(context)

    connection = await event_loop.create_task(context)
    assert connection.is_opened
    await connection.close()

    # The Connection is created on first use, so a bad URL fails on
    # await, not on the connect() call, as before.
    context = aiormq.connect("not a url")
    with pytest.raises(Exception):
        await context


async def test_connect_client_properties(amqp_url: URL):
    async with aiormq.connect(
        amqp_url, client_properties={"connection_name": "from-constructor"},
    ) as connection:
        assert connection.is_opened

    # connect() still accepts client_properties and they win.
    connection = aiormq.Connection(
        amqp_url, client_properties={"connection_name": "from-constructor"},
    )
    await connection.connect({"connection_name": "from-connect"})
    assert connection.is_opened
    await connection.close()


async def test_channel_close(amqp_connection):
    channel = await amqp_connection.channel()

    assert channel.number in amqp_connection.channels

    await channel.close()

    assert channel.number not in amqp_connection.channels


async def test_conncetion_reject(event_loop):
    with pytest.raises(ConnectionError):
        async with aiormq.connect(
            "amqp://guest:guest@127.0.0.1:59999/", loop=event_loop,
        ):
            pass

    connection = aiormq.Connection(
        "amqp://guest:guest@127.0.0.1:59999/", loop=event_loop,
    )

    with pytest.raises(ConnectionError):
        await event_loop.create_task(connection.connect())


async def test_auth_base(amqp_connection):
    with pytest.raises(NotImplementedError):
        AuthBase(amqp_connection).marshal()


async def test_auth_plain(amqp_connection, event_loop):
    auth = PlainAuth(amqp_connection).marshal()

    assert auth == PlainAuth(amqp_connection).marshal()

    auth_parts = auth.split("\x00")
    assert auth_parts == ["", "guest", "guest"]

    connection = aiormq.Connection(
        amqp_connection.url.with_user("foo").with_password("bar"),
        loop=event_loop,
    )

    auth = PlainAuth(connection).marshal()

    auth_parts = auth.split("\x00")
    assert auth_parts == ["", "foo", "bar"]

    auth = PlainAuth(connection)
    auth.value = "boo"

    assert auth.marshal() == "boo"


async def test_auth_external(amqp_direct_url):

    url = amqp_direct_url.with_scheme("amqps")
    url.update_query(auth="external")

    connection = aiormq.Connection

    auth = ExternalAuth(connection).marshal()

    auth = ExternalAuth(connection)
    auth.value = ""

    assert auth.marshal() == ""


async def test_channel_closed(amqp_connection):

    for i in range(10):
        channel = await amqp_connection.channel()

        with pytest.raises(aiormq.exceptions.ChannelNotFoundEntity):
            await channel.basic_consume("foo", lambda x: None)

        channel = await amqp_connection.channel()

        with pytest.raises(aiormq.exceptions.ChannelNotFoundEntity):
            await channel.queue_declare(
                "foo_%s" % i, auto_delete=True, passive=True,
            )

    await amqp_connection.close()


async def test_timeout_default(amqp_direct_url, event_loop):
    connection = aiormq.Connection(amqp_direct_url, loop=event_loop)
    await connection.connect()
    assert connection.timeout == 60
    await connection.close()


async def test_timeout_1000(amqp_direct_url, event_loop):
    url = amqp_direct_url.update_query(timeout=1000)
    connection = aiormq.Connection(url, loop=event_loop)
    await connection.connect()
    assert connection.timeout
    await connection.close()


async def test_heartbeat_0(amqp_direct_url, event_loop):
    url = amqp_direct_url.update_query(heartbeat=0)
    connection = aiormq.Connection(url, loop=event_loop)
    await connection.connect()
    assert connection.connection_tune.heartbeat == 0
    await connection.close()


async def test_heartbeat_default(amqp_direct_url, event_loop):
    connection = aiormq.Connection(amqp_direct_url, loop=event_loop)
    await connection.connect()
    assert connection.connection_tune.heartbeat == 60
    await connection.close()


async def test_heartbeat_above_range(amqp_direct_url, event_loop):
    url = amqp_direct_url.update_query(heartbeat=70000)
    connection = aiormq.Connection(url, loop=event_loop)
    await connection.connect()
    assert connection.connection_tune.heartbeat == 0
    await connection.close()


async def test_heartbeat_under_range(amqp_direct_url, event_loop):
    url = amqp_direct_url.update_query(heartbeat=-1)
    connection = aiormq.Connection(url, loop=event_loop)
    await connection.connect()
    assert connection.connection_tune.heartbeat == 0
    await connection.close()


async def test_heartbeat_not_int(amqp_direct_url, event_loop):
    url = amqp_direct_url.update_query(heartbeat="None")
    connection = aiormq.Connection(url, loop=event_loop)
    await connection.connect()
    assert connection.connection_tune.heartbeat == 0
    await connection.close()


async def test_bad_credentials(amqp_url: URL):
    with pytest.raises(aiormq.exceptions.ProbableAuthenticationError):
        async with aiormq.connect(amqp_url.with_password(uuid.uuid4().hex)):
            pass


async def test_non_publisher_confirms(amqp_connection):
    amqp_connection.server_capabilities["publisher_confirms"] = False

    with pytest.raises(ValueError):
        await amqp_connection.channel(publisher_confirms=True)

    await amqp_connection.channel(publisher_confirms=False)


@pytest.mark.slow
async def test_no_free_channels(amqp_connection: aiormq.Connection):
    await asyncio.wait_for(
        asyncio.gather(
            *[
                amqp_connection.channel(n + 1)
                for n in range(amqp_connection.connection_tune.channel_max)
            ],
        ),
        timeout=120,
    )

    with pytest.raises(aiormq.exceptions.ConnectionNotAllowed):
        await asyncio.wait_for(amqp_connection.channel(), timeout=5)


async def test_huge_message(amqp_connection: aiormq.Connection):
    conn: aiormq.Connection = amqp_connection
    body = os.urandom(int(conn.connection_tune.frame_max * 2.5))
    channel: aiormq.Channel = await conn.channel()

    queue = asyncio.Queue()

    deaclare_ok = await channel.queue_declare(auto_delete=True)
    await channel.basic_consume(deaclare_ok.queue, queue.put)
    await channel.basic_publish(body, routing_key=deaclare_ok.queue)

    message: DeliveredMessage = await queue.get()
    assert message.body == body


async def test_return_message(amqp_connection: aiormq.Connection):
    conn: aiormq.Connection = amqp_connection
    body = os.urandom(512)
    routing_key = hexlify(os.urandom(16)).decode()

    channel: aiormq.Channel = await conn.channel(
        on_return_raises=False,
    )

    result: Optional[Basic.Return] = await channel.basic_publish(
        body, routing_key=routing_key, mandatory=True,
    )

    assert result is not None

    assert result.delivery.name == "Basic.Return"
    assert result.delivery.routing_key == routing_key


async def test_cancel_on_queue_deleted(amqp_connection):
    conn: aiormq.Connection = amqp_connection
    channel: aiormq.Channel = await conn.channel()
    deaclare_ok = await channel.queue_declare(auto_delete=True)
    consume_ok = await channel.basic_consume(deaclare_ok.queue, print)

    assert consume_ok.consumer_tag in channel.consumers

    with pytest.raises(aiormq.DuplicateConsumerTag):
        await channel.basic_consume(
            deaclare_ok.queue, print, consumer_tag=consume_ok.consumer_tag,
        )

    await channel.queue_delete(deaclare_ok.queue)

    await asyncio.sleep(0.1)

    assert consume_ok.consumer_tag not in channel.consumers


URL_VHOSTS = [
    ("amqp:///", "/"),
    ("amqp:////", "/"),
    ("amqp:///test", "test"),
    ("amqp:////test", "/test"),
    ("amqp://localhost/test", "test"),
    ("amqp://localhost//test", "/test"),
    ("amqps://localhost:5678//test", "/test"),
    ("amqps://localhost:5678/-test", "-test"),
    ("amqp://guest:guest@localhost/@test", "@test"),
    ("amqp://guest:guest@localhost//@test", "/@test"),
]


async def test_ssl_verification_fails_without_trusted_ca(
    amqp_direct_url, rabbitmq_container,
):
    url = amqp_direct_url.with_scheme("amqps").with_port(
        rabbitmq_container.ports["5671/tcp"],
    )
    with pytest.raises(ConnectionError, match=".*CERTIFICATE_VERIFY_FAILED.*"):
        connection = aiormq.Connection(url)
        await connection.connect()


async def test_ssl_context(amqp_direct_url, rabbitmq_container):
    url = amqp_direct_url.with_scheme("amqps").with_port(
        rabbitmq_container.ports["5671/tcp"],
    )
    context = ssl.create_default_context(
        purpose=ssl.Purpose.SERVER_AUTH,
        cafile=cert_path("ca.pem"),
    )
    context.load_cert_chain(cert_path("client.pem"), cert_path("client.key"))
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    connection = aiormq.Connection(url, context=context)
    await connection.connect()
    await connection.close()


@pytest.mark.parametrize("url,vhost", URL_VHOSTS)
async def test_connection_urls_vhosts(url, vhost, event_loop):
    assert aiormq.Connection(url, loop=event_loop).vhost == vhost


@pytest.mark.parametrize(
    "value,verify", [
        (None, True), ("0", True), ("false", True), ("False", True),
        ("no", True), ("off", True), ("", True),
        ("1", False), ("true", False), ("True", False), ("yes", False),
        ("on", False),
    ],
)
async def test_no_verify_ssl_values(event_loop, value, verify):
    url = URL("amqps://localhost/")
    if value is not None:
        url = url.update_query(no_verify_ssl=value)
    connection = aiormq.Connection(url, loop=event_loop)
    assert connection.ssl_certs.verify is verify


async def test_update_secret(amqp_connection, amqp_url: URL):
    respone = await amqp_connection.update_secret(
        amqp_url.password, timeout=1,
    )
    assert isinstance(respone, aiormq.spec.Connection.UpdateSecretOk)


@aiomisc.timeout(20)
async def test_connection_stuck(proxy, amqp_url: URL):
    url = amqp_url.with_host(
        proxy.proxy_host,
    ).with_port(
        proxy.proxy_port,
    ).update_query(heartbeat="1")

    async with aiormq.connect(url) as connection:
        # delay the delivery of each packet by 5 seconds, which
        # is more than the heartbeat
        with proxy.slowdown(50, 50):
            while connection.is_opened:
                await asyncio.sleep(1)

        writer_task: asyncio.Task = connection._writer_task      # type: ignore

        assert writer_task.done()

        with pytest.raises(asyncio.CancelledError):
            assert writer_task.result()

        reader_task: asyncio.Task = connection._reader_task      # type: ignore

        assert reader_task.done()

        with pytest.raises(asyncio.CancelledError):
            assert reader_task.result()


class WriterCapturingTransportFactory(TransportFactory):
    """Wrap a transport factory and keep the last created StreamWriter."""

    def __init__(self, inner: TransportFactory):
        self.inner = inner
        self.writer: Optional[asyncio.StreamWriter] = None

    async def create(
        self, url: URL, **kwargs: Any,
    ) -> Tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        reader, writer = await self.inner.create(url, **kwargs)
        self.writer = writer
        return reader, writer


@aiomisc.timeout(30)
@pytest.mark.parametrize(
    "scenario", ["server-close", "eof", "eof-reset", "heartbeat-timeout"],
)
async def test_writer_closed_on_connection_loss(
    scenario: str, proxy, amqp_url: URL, event_loop,
):
    # Regression test for issue #231. The StreamWriter must be closed when
    # the connection is lost without a client-initiated close.
    url = amqp_url.with_host(
        proxy.proxy_host,
    ).with_port(
        proxy.proxy_port,
    ).update_query(heartbeat="1")

    connection = Connection(url, loop=event_loop)
    factory = WriterCapturingTransportFactory(connection._transport_factory)
    connection._transport_factory = factory
    await connection.connect()

    writer = factory.writer
    assert writer is not None
    assert not writer.is_closing()

    if scenario == "server-close":
        # A channel method on channel 0 is a protocol error. The broker
        # replies with Connection.Close (504 CHANNEL_ERROR).
        connection.write_queue.put_nowait(
            ChannelFrame.marshall(
                channel_number=0, frames=[aiormq.spec.Basic.Ack()],
            ),
        )
        await asyncio.wait([connection.closing], timeout=10)
        assert isinstance(
            connection.closing.exception(),
            aiormq.exceptions.ConnectionClosed,
        )
    elif scenario == "eof":
        await proxy.disconnect_all()
        await asyncio.wait([connection.closing], timeout=10)
    elif scenario == "eof-reset":
        # After a TCP reset, write_eof() raises ENOTCONN. The writer must
        # still be closed.
        def write_eof() -> None:
            raise OSError(errno.ENOTCONN, "Transport endpoint is not connected")

        writer.write_eof = write_eof     # type: ignore[method-assign]
        await proxy.disconnect_all()
        await asyncio.wait([connection.closing], timeout=10)
    elif scenario == "heartbeat-timeout":
        # Delay each packet longer than the heartbeat grace timeout.
        with proxy.slowdown(50, 50):
            await asyncio.wait([connection.closing], timeout=20)

    assert connection.closing.done()
    assert writer.is_closing(), "StreamWriter is not closed"


@aiomisc.timeout(30)
@pytest.mark.parametrize("cancel_after", [0.0, 0.1, 0.3, 0.5])
async def test_channel_open_cancelled(
    cancel_after: float, proxy, amqp_url: URL, event_loop,
):
    # Regression test for issue #139. A cancelled channel open must not
    # break the connection and must not leak the socket.
    url = amqp_url.with_host(
        proxy.proxy_host,
    ).with_port(
        proxy.proxy_port,
    )

    connection = Connection(url, loop=event_loop)
    factory = WriterCapturingTransportFactory(connection._transport_factory)
    connection._transport_factory = factory
    await connection.connect()

    # Each proxied packet is delayed, so Channel.Open and Confirm.Select
    # take about 0.4 s each. The cancel points hit both RPC calls.
    with proxy.slowdown(0.2, 0.2):
        task = asyncio.ensure_future(connection.channel())
        await asyncio.sleep(cancel_after)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    # The connection must stay usable.
    channel = await connection.channel()
    await channel.close()
    assert not connection.channels

    await connection.close()
    assert factory.writer is not None
    assert factory.writer.is_closing()


@aiomisc.timeout(20)
async def test_channel_open_cancelled_after_open_ok(
    amqp_connection: aiormq.Connection, monkeypatch,
):
    # A cancel between Channel.OpenOk and Confirm.Select must close the
    # channel on the broker. A local close would leave the broker channel
    # open, and a later channel with the same number would break the
    # connection.
    original_rpc = Channel.rpc

    async def rpc(self, frame, timeout=None):
        if isinstance(frame, aiormq.spec.Confirm.Select):
            task = asyncio.current_task()
            assert task is not None
            task.cancel()
        return await original_rpc(self, frame, timeout=timeout)

    monkeypatch.setattr(Channel, "rpc", rpc)
    task = asyncio.ensure_future(amqp_connection.channel())
    with pytest.raises(asyncio.CancelledError):
        await task
    monkeypatch.undo()

    numbers = set(amqp_connection.channels)
    assert len(numbers) == 1, "the number stays reserved until CloseOk"
    number = numbers.pop()

    # The broker confirms the close and the number becomes free.
    while number in amqp_connection.channels:
        await asyncio.sleep(0.05)

    channel = await amqp_connection.channel(channel_number=number)
    await channel.queue_declare(auto_delete=True)
    await channel.close()


FIRST_FRAME_FAILURES = {
    # The server closes the connection before it sends a frame.
    "eof": b"",
    # The server sends bytes that are not an AMQP frame.
    "garbage": b"HTTP/1.1 400 Bad Request\r\n\r\n",
    # The server sends a valid frame that is not Connection.Start.
    "heartbeat": b"\x08\x00\x00\x00\x00\x00\x00\xce",
    "unknown-type": b"\x09\x00\x00\x00\x00\x00\x01\x00\xce",
    "protocol-header": b"AMQP\x00\x00\x09\x01",
}


@aiomisc.timeout(10)
@pytest.mark.parametrize("reply", list(FIRST_FRAME_FAILURES))
async def test_connect_first_frame_failure_closes_transport(
    reply: str, event_loop,
):
    # Regression test for issue #138. A failure before Connection.Start
    # is received must close the transport.
    async def serve(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
    ) -> None:
        await reader.readexactly(8)     # the protocol header
        writer.write(FIRST_FRAME_FAILURES[reply])
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(serve, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    try:
        connection = Connection(
            URL(f"amqp://guest:guest@127.0.0.1:{port}/"), loop=event_loop,
        )
        factory = WriterCapturingTransportFactory(
            connection._transport_factory,
        )
        connection._transport_factory = factory

        with pytest.raises(aiormq.AMQPError):
            await connection.connect()

        assert factory.writer is not None
        assert factory.writer.is_closing(), "transport is not closed"
        assert connection.is_closed
    finally:
        server.close()
        await server.wait_closed()


class BadNetwork:
    def __init__(self, proxy, stair: int, disconnect_time: float):
        self.proxy = proxy
        self.stair = stair
        self.disconnect_time = disconnect_time
        self.num_bytes = 0
        self.loop = asyncio.get_event_loop()
        self.lock = asyncio.Lock()

        proxy.set_content_processors(
            self.client_to_server,
            self.server_to_client,
        )

    async def disconnect(self):
        async with self.lock:
            await asyncio.sleep(self.disconnect_time)
            await self.proxy.disconnect_all()
            self.stair *= 2
            self.num_bytes = 0

    async def server_to_client(self, chunk: bytes) -> bytes:
        async with self.lock:
            self.num_bytes += len(chunk)
            if self.num_bytes < self.stair:
                return chunk
            self.loop.create_task(self.disconnect())
            return chunk

    @staticmethod
    def client_to_server(chunk: bytes) -> bytes:
        return chunk


DISCONNECT_OFFSETS = [2 << i for i in range(1, 10)]
STAIR_STEPS = list(
    itertools.product([0.0, 0.005, 0.05, 0.1], DISCONNECT_OFFSETS),
)
STAIR_STEPS_IDS = [
    f"[{i // len(DISCONNECT_OFFSETS)}] {t}-{s}"
    for i, (t, s) in enumerate(STAIR_STEPS)
]


@aiomisc.timeout(30)
@pytest.mark.parametrize(
    "disconnect_time,stair", STAIR_STEPS,
    ids=STAIR_STEPS_IDS,
)
async def test_connection_close_stairway(
    disconnect_time: float, stair: int, proxy, amqp_url: URL,
):
    url = amqp_url.with_host(
        proxy.proxy_host,
    ).with_port(
        proxy.proxy_port,
    ).update_query(heartbeat="1")

    BadNetwork(proxy, stair, disconnect_time)

    async def run():
        connection = aiormq.Connection(url)
        await connection.connect()
        queue = asyncio.Queue()
        channel = await connection.channel()
        declare_ok = await channel.queue_declare(auto_delete=True)
        await channel.basic_consume(
            declare_ok.queue, queue.put, no_ack=True,
        )

        while True:
            await channel.basic_publish(
                b"test", routing_key=declare_ok.queue,
            )
            message: DeliveredMessage = await queue.get()
            assert message.body == b"test"

    for _ in range(5):
        with pytest.raises(aiormq.AMQPError):
            await run()


async def test_ssl_context_provider_static(event_loop):
    certs = SSLCerts(
        cert=None,
        key=None,
        capath=None,
        cafile=None,
        cadata=None,
        verify=False,
    )

    static_context = ssl.create_default_context()
    provider = SSLContextProvider(
        ssl_context=static_context,
        ssl_certs=certs,
        loop=event_loop
    )

    provided_context = await provider.get_context()
    assert provided_context is static_context


async def test_ssl_context_provider_created(event_loop):
    certs = SSLCerts(
        cert=cert_path("client.pem"),
        key=cert_path("client.key"),
        capath=None,
        cafile=cert_path("ca.pem"),
        cadata=None,
        verify=True,
    )

    default_context = ssl.create_default_context()

    provider = SSLContextProvider(
        ssl_context=None,
        ssl_certs=certs,
        loop=event_loop
    )

    provided_context = await provider.get_context()
    assert provided_context != default_context

    second_provided_context = await provider.get_context()
    assert provided_context is second_provided_context


async def test_connection_close_publish(proxy, amqp_url: URL):
    url = amqp_url.with_host(
        proxy.proxy_host,
    ).with_port(
        proxy.proxy_port,
    ).update_query(heartbeat="1")

    async def run():
        connection = await aiormq.connect(url)
        channel = await connection.channel()
        declare_ok = await channel.queue_declare(auto_delete=True)

        # This test a bug where a disconnection happening during a call waiting
        # for the channel lock would result in a deadlock. Here we get the lock
        # so the call to basic_publish end up holding the lock when we have the
        # proxy disconnecting.
        async with channel.lock:
            task = asyncio.create_task(channel.basic_publish(
                b"data", routing_key=declare_ok.queue
            ))
            await asyncio.sleep(0.5)
            await proxy.disconnect_all()
            await asyncio.sleep(0.5)

        with pytest.raises(aiormq.ChannelInvalidStateError):
            await task

    await asyncio.wait_for(run(), timeout=5)


async def test_close_waits_for_close_ok(amqp_connection, monkeypatch):
    connection = amqp_connection
    close_ok_received = asyncio.Event()
    handle_close_ok = connection._Connection__handle_close_ok

    async def on_close_ok(frame):
        close_ok_received.set()
        await handle_close_ok(frame)

    monkeypatch.setattr(
        connection, "_Connection__handle_close_ok", on_close_ok,
    )
    channel = await connection.channel()
    await channel.queue_declare(auto_delete=True)

    await asyncio.wait_for(connection.close(), timeout=5)

    assert close_ok_received.is_set()
    # The reader stops by itself after Close-Ok, it is not cancelled.
    reader_task: asyncio.Task = connection._reader_task      # type: ignore
    assert reader_task.done()
    assert not reader_task.cancelled()
    assert reader_task.exception() is None


@aiomisc.timeout(20)
async def test_close_does_not_wait_forever_for_close_ok(
    amqp_connection, monkeypatch,
):
    connection = amqp_connection
    monkeypatch.setattr(connection, "READER_CLOSE_TIMEOUT", 0.5)

    async def never_handle_close_ok(_):
        # Act like Close-Ok never comes back from the broker.
        await asyncio.Event().wait()

    monkeypatch.setattr(
        connection, "_Connection__handle_close_ok", never_handle_close_ok,
    )

    started = connection.loop.time()
    await asyncio.wait_for(connection.close(), timeout=5)
    elapsed = connection.loop.time() - started

    assert connection.is_closed
    assert 0.5 <= elapsed < 5

    reader_task: asyncio.Task = connection._reader_task      # type: ignore
    assert reader_task.done()
    assert reader_task.cancelled()


PARSE_INT_PARAMS = (
    (1, 1),
    ("1", 1),
    ("0.1", 0),
    ("-1", -1),
)


@pytest.mark.parametrize("value,expected", PARSE_INT_PARAMS)
def test_parse_int(value, expected):
    assert parse_int(value) == expected


PARSE_TIMEOUT_PARAMS = (
    (1, 1),
    (1.0, 1),
    ("0", 0),
    ("0.0", 0),
    ("0.111", 0.111),
)


@pytest.mark.parametrize("value,expected", PARSE_TIMEOUT_PARAMS)
def test_parse_timeout(value, expected):
    assert parse_timeout(value) == expected


PARSE_BOOL_PARAMS = (
    ("no", False),
    ("nope", False),
    ("do not do it bro", False),
    ("YES", True),
    ("yes", True),
    ("yeS", True),
    ("yEs", True),
    ("True", True),
    ("true", True),
    ("TRUE", True),
    ("1", True),
    ("ENABLE", True),
    ("ENAbled", True),
    ("y", True),
    ("Y", True),
)


@pytest.mark.parametrize("value,expected", PARSE_BOOL_PARAMS)
def test_parse_bool(value, expected):
    assert parse_bool(value) == expected


async def test_reader_failure_is_logged_with_cause(
    proxy_connection: aiormq.Connection, proxy, caplog,
):
    # A frame with an unknown type makes pamqp fail inside the reader task
    bad_frame = struct.pack(">BHI", 9, 0, 0) + b"\xce"

    proxy.set_content_processors(
        lambda chunk: chunk,
        lambda chunk: bad_frame,
    )

    with caplog.at_level(logging.WARNING, logger="aiormq.connection"):
        with pytest.raises(Exception):
            await asyncio.wait_for(proxy_connection.channel(), timeout=5)

        with pytest.raises(aiormq.AMQPError) as closed:
            await asyncio.wait_for(proxy_connection.closing, timeout=5)

    records = [
        record for record in caplog.records
        if record.getMessage().startswith(
            "Cancelling cause reader exited abnormally",
        )
    ]

    assert len(records) == 1
    assert records[0].levelno == logging.WARNING
    assert records[0].exc_info is not None

    if proxy_connection.url.scheme == "amqps":
        # The garbage breaks the TLS record before pamqp sees it
        expected_cause = AMQPConnectionError
    else:
        expected_cause = aiormq.InvalidFrameError
        assert isinstance(
            records[0].exc_info[1].__cause__,
            pamqp_exceptions.UnmarshalingException,
        )

    assert isinstance(records[0].exc_info[1], expected_cause)
    assert closed.value is records[0].exc_info[1]


@pytest.mark.parametrize("close_error", [False, True])
@pytest.mark.parametrize("target", ["connection", "channel"])
@pytest.mark.parametrize("cancel_method", ["cancel", "timeout"])
@aiomisc.timeout(20)
async def test_closing_waiter_cancellation(
    amqp_url, event_loop, target, cancel_method, close_error,
):
    amqp_connection = Connection(amqp_url, loop=event_loop)
    factory = WriterCapturingTransportFactory(
        amqp_connection._transport_factory,
    )
    amqp_connection._transport_factory = factory
    await amqp_connection.connect()
    channel = await amqp_connection.channel()
    resource = amqp_connection if target == "connection" else channel
    observer = resource.closing
    entered = asyncio.Event()

    async def wait_for_close():
        entered.set()
        await resource.closing

    waiter = asyncio.create_task(wait_for_close())
    await entered.wait()
    try:
        if cancel_method == "cancel":
            waiter.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiter
        else:
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(waiter, timeout=0.01)

        assert not resource.is_closed
        assert not observer.done()
        # The channel must still support RPC after an observer is cancelled.
        await channel.basic_qos(prefetch_count=1)
        reason = AMQPConnectionError("test close") if close_error else None
        await resource.close(exc=reason)
        if target == "channel":
            with pytest.raises(aiormq.ChannelClosed):
                await observer
        elif close_error:
            with pytest.raises(AMQPConnectionError) as caught:
                await observer
            assert caught.value is reason
        else:
            await observer
        assert resource.is_closed
        if target == "connection":
            assert amqp_connection._reader_task.done()
            assert amqp_connection._writer_task.done()
            assert factory.writer.is_closing()
        else:
            assert not amqp_connection.is_closed
    finally:
        observer.cancel()
        await amqp_connection.close()


@pytest.mark.parametrize("target", ["connection", "channel"])
@pytest.mark.parametrize("cancel_method", ["cancel", "timeout"])
@pytest.mark.parametrize("failure", ["disconnect", "heartbeat-timeout"])
@aiomisc.timeout(30)
async def test_closing_waiter_cancelled_before_connection_loss(
    proxy, amqp_url, event_loop, target, cancel_method, failure,
):
    url = amqp_url.with_host(proxy.proxy_host).with_port(
        proxy.proxy_port,
    ).update_query(heartbeat="1")
    connection = Connection(url, loop=event_loop)
    factory = WriterCapturingTransportFactory(connection._transport_factory)
    connection._transport_factory = factory
    await connection.connect()
    channel = await connection.channel()
    resource = connection if target == "connection" else channel
    # Include heartbeat and channel tasks, not just the transport reader/writer.
    background = tuple(connection._Base__future_store.futures)
    observer = resource.closing
    entered = asyncio.Event()

    async def wait_for_close():
        entered.set()
        await resource.closing

    waiter = asyncio.create_task(wait_for_close())
    await entered.wait()
    try:
        if cancel_method == "cancel":
            waiter.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiter
        else:
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(waiter, timeout=0.01)

        assert not resource.is_closed
        assert not observer.done()
        await channel.basic_qos(prefetch_count=1)

        if failure == "disconnect":
            await proxy.disconnect_all()
            with pytest.raises(AMQPConnectionError):
                await asyncio.wait_for(observer, timeout=10)
        else:
            # Keep TCP open but delay traffic beyond the heartbeat grace time.
            with proxy.slowdown(50, 50):
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(observer, timeout=20)

        # No explicit close() before these checks: the network failure must
        # complete cleanup even after the first observer was cancelled.
        await asyncio.wait_for(
            asyncio.gather(*background, return_exceptions=True), timeout=5,
        )
        assert connection.is_closed
        assert channel.is_closed
        assert connection._reader_task.done()
        assert connection._writer_task.done()
        assert factory.writer.is_closing()
    finally:
        observer.cancel()
        await connection.close()
