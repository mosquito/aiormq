import asyncio
import struct

import pamqp.frame
import pytest
from pamqp import commands as spec
from pamqp.exceptions import UnmarshalingException

import aiormq
from aiormq import InvalidFrameError
from aiormq.abc import ChannelFrame, InvalidContentHeader
from aiormq.connection import FrameReceiver


# Property flags and property bytes of content headers that RabbitMQ
# accepts and forwards, but pamqp cannot decode.
INVALID_HEADERS = {
    "message_id is not UTF-8": (1 << 7, b"\x02\xff\xfe"),
    "header name is not UTF-8": (
        1 << 13, struct.pack(">I", 3) + b"\x01\xffV",
    ),
    "timestamp out of range": (1 << 6, struct.pack(">Q", 2 ** 63 - 1)),
}

invalid_headers = pytest.mark.parametrize(
    "flags,properties", INVALID_HEADERS.values(), ids=INVALID_HEADERS.keys(),
)


def message_frames(
    channel: int, routing_key: str, flags: int, properties: bytes,
) -> bytes:
    """Build Basic.Publish with a raw content header and the body ``x``."""
    header = struct.pack(">HHQH", 60, 0, 1, flags) + properties
    return b"".join((
        pamqp.frame.marshal(
            spec.Basic.Publish(routing_key=routing_key), channel,
        ),
        struct.pack(">BHI", 2, channel, len(header)), header, b"\xce",
        struct.pack(">BHI", 3, channel, 1), b"x", b"\xce",
    ))


def header_frame(channel: int, flags: int, properties: bytes) -> bytes:
    header = struct.pack(">HHQH", 60, 0, 1, flags) + properties
    return struct.pack(">BHI", 2, channel, len(header)) + header + b"\xce"


async def wait_message_count(
    channel: aiormq.abc.AbstractChannel, queue: str, expected: int,
) -> None:
    async def poll() -> None:
        while True:
            declare_ok = await channel.queue_declare(queue, passive=True)
            if declare_ok.message_count == expected:
                return
            await asyncio.sleep(0.05)

    await asyncio.wait_for(poll(), timeout=10)


@pytest.fixture
async def publisher(amqp_connection):
    # The raw frames bypass basic_publish(), which counts delivery tags.
    return await amqp_connection.channel(publisher_confirms=False)


@pytest.fixture
async def queue(publisher):
    declare_ok = await publisher.queue_declare(auto_delete=False)
    try:
        yield declare_ok.queue
    finally:
        await publisher.queue_delete(declare_ok.queue)


async def publish_invalid(publisher, queue, flags, properties) -> None:
    await publisher.connection.write_queue.put(
        ChannelFrame(
            message_frames(publisher.number, queue, flags, properties),
            False,
        ),
    )


@invalid_headers
async def test_frame_receiver_returns_marker(flags, properties):
    reader = asyncio.StreamReader()
    reader.feed_data(header_frame(7, flags, properties))
    reader.feed_eof()

    size, channel, frame = await FrameReceiver(reader).get_frame()

    assert channel == 7
    assert isinstance(frame, InvalidContentHeader)
    assert isinstance(frame.error, InvalidFrameError)
    assert isinstance(frame.error.__cause__, UnmarshalingException)


async def test_frame_receiver_raises_without_channel():
    flags, properties = INVALID_HEADERS["message_id is not UTF-8"]
    reader = asyncio.StreamReader()
    reader.feed_data(header_frame(0, flags, properties))
    reader.feed_eof()

    with pytest.raises(InvalidFrameError):
        await FrameReceiver(reader).get_frame()


async def test_frame_receiver_raises_on_wrong_frame_end():
    flags, properties = INVALID_HEADERS["message_id is not UTF-8"]
    reader = asyncio.StreamReader()
    reader.feed_data(header_frame(7, flags, properties)[:-1] + b"\x00")
    reader.feed_eof()

    with pytest.raises(InvalidFrameError):
        await FrameReceiver(reader).get_frame()


@invalid_headers
async def test_consumer_channel_closes_and_message_is_rejected(
    amqp_connection, publisher, queue, flags, properties,
):
    await publish_invalid(publisher, queue, flags, properties)
    await publisher.basic_publish(b"valid", routing_key=queue)
    await wait_message_count(publisher, queue, 2)

    idle = await amqp_connection.channel()
    consumer = await amqp_connection.channel()
    received = []

    async def on_message(message):
        received.append(message)

    await consumer.basic_consume(queue, on_message)

    with pytest.raises(InvalidFrameError):
        await asyncio.wait_for(consumer.closing, timeout=10)

    assert received == []
    assert not amqp_connection.is_closed
    assert not idle.is_closed
    assert consumer.number not in amqp_connection.channels

    # The broker dropped the rejected message. The channel close put the
    # valid message back into the queue.
    await wait_message_count(publisher, queue, 1)
    message = await idle.basic_get(queue, no_ack=True)
    assert message.body == b"valid"


@invalid_headers
async def test_no_ack_consumer_channel_closes(
    amqp_connection, publisher, queue, flags, properties,
):
    await publish_invalid(publisher, queue, flags, properties)
    await wait_message_count(publisher, queue, 1)

    consumer = await amqp_connection.channel()
    await consumer.basic_consume(queue, lambda message: None, no_ack=True)

    # A Basic.Reject for a no_ack delivery would make the broker close the
    # channel with PRECONDITION_FAILED instead.
    with pytest.raises(InvalidFrameError):
        await asyncio.wait_for(consumer.closing, timeout=10)

    assert not amqp_connection.is_closed
    await wait_message_count(publisher, queue, 0)


@invalid_headers
@pytest.mark.parametrize("no_ack", [False, True])
async def test_basic_get_raises_and_message_is_rejected(
    amqp_connection, publisher, queue, flags, properties, no_ack,
):
    await publish_invalid(publisher, queue, flags, properties)
    await wait_message_count(publisher, queue, 1)

    getter = await amqp_connection.channel()

    with pytest.raises(InvalidFrameError):
        await asyncio.wait_for(
            getter.basic_get(queue, no_ack=no_ack), timeout=10,
        )

    with pytest.raises(InvalidFrameError):
        await asyncio.wait_for(getter.closing, timeout=10)

    assert not amqp_connection.is_closed
    await wait_message_count(publisher, queue, 0)


@invalid_headers
async def test_rejected_message_is_dead_lettered(
    amqp_connection, publisher, flags, properties,
):
    dead_letters = (await publisher.queue_declare()).queue
    queue = (
        await publisher.queue_declare(
            arguments={
                "x-dead-letter-exchange": "",
                "x-dead-letter-routing-key": dead_letters,
            },
        )
    ).queue

    try:
        await publish_invalid(publisher, queue, flags, properties)
        await wait_message_count(publisher, queue, 1)

        consumer = await amqp_connection.channel()
        await consumer.basic_consume(queue, lambda message: None)

        with pytest.raises(InvalidFrameError):
            await asyncio.wait_for(consumer.closing, timeout=10)

        await wait_message_count(publisher, dead_letters, 1)
    finally:
        await publisher.queue_delete(queue)
        await publisher.queue_delete(dead_letters)
