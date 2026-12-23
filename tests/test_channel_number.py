import asyncio
from uuid import uuid4

import pytest
from pamqp.heartbeat import Heartbeat

import aiormq
from aiormq.abc import ChannelFrame


@pytest.mark.parametrize("owner", ["old", "new", "absent"])
async def test_local_channel_number_cleanup(
    event_loop: asyncio.AbstractEventLoop, owner: str,
) -> None:
    connection = aiormq.Connection(
        "amqp://guest:guest@localhost/", loop=event_loop,
    )
    connection.connection_tune = aiormq.spec.Connection.Tune(frame_max=131072)
    channel = aiormq.Channel(connection, number=1, publisher_confirms=False)
    replacement = object()
    if owner == "old":
        connection.channels[1] = channel
    elif owner == "new":
        connection.channels[1] = replacement

    try:
        channel._close_locally()

        if owner == "new":
            assert connection.channels[1] is replacement
        else:
            assert 1 not in connection.channels
    finally:
        connection.channels.clear()
        await channel.close()
        await connection.close()


async def test_close_ok_after_channel_number_reuse(
    amqp_connection: aiormq.Connection, monkeypatch: pytest.MonkeyPatch,
) -> None:
    channel = await amqp_connection.channel()
    received = asyncio.Event()
    resume = asyncio.Event()
    handled = asyncio.Event()
    original = channel._on_close_ok_frame

    async def delayed_close_ok(frame: aiormq.spec.Channel.CloseOk) -> None:
        received.set()
        await resume.wait()
        try:
            await original(frame)
        finally:
            handled.set()

    monkeypatch.setattr(channel, "_on_close_ok_frame", delayed_close_ok)
    closing = asyncio.create_task(channel.close())
    try:
        await asyncio.wait_for(received.wait(), timeout=5)
        assert channel.number not in amqp_connection.channels
        other = await amqp_connection.channel(
            channel_number=channel.number, timeout=5,
        )
        resume.set()
        await asyncio.wait_for(handled.wait(), timeout=5)
        await asyncio.wait_for(closing, timeout=5)
        assert amqp_connection.channels[channel.number] is other
        await other.queue_declare(auto_delete=True, timeout=5)
        await other.close()
        assert not amqp_connection.is_closed
    finally:
        resume.set()
        await asyncio.wait_for(closing, timeout=5)


async def test_channel_number_reuse_after_broker_close(
    amqp_connection: aiormq.Connection, monkeypatch: pytest.MonkeyPatch,
) -> None:
    channel = await amqp_connection.channel()
    received = asyncio.Event()
    resume = asyncio.Event()
    original = channel._on_close_frame

    async def delayed_close(frame: aiormq.spec.Channel.Close) -> None:
        received.set()
        await resume.wait()
        await original(frame)

    monkeypatch.setattr(channel, "_on_close_frame", delayed_close)
    declaration = asyncio.create_task(
        channel.queue_declare(str(uuid4()), passive=True, timeout=5),
    )
    try:
        await asyncio.wait_for(received.wait(), timeout=5)
        assert channel.number not in amqp_connection.channels
    finally:
        resume.set()
        with pytest.raises(aiormq.exceptions.ChannelNotFoundEntity):
            await asyncio.wait_for(declaration, timeout=5)

    other = await amqp_connection.channel(
        channel_number=channel.number, timeout=5,
    )
    await other.queue_declare(auto_delete=True, timeout=5)
    await other.close()
    assert not amqp_connection.is_closed


async def test_concurrent_channel_number_reuse(
    amqp_connection: aiormq.Connection,
) -> None:
    persistent = await amqp_connection.channel()

    async def churn() -> None:
        for _ in range(50):
            await asyncio.sleep(0)
            channel = await amqp_connection.channel(timeout=5)
            await channel.close(timeout=5)

    await asyncio.wait_for(
        asyncio.gather(*(churn() for _ in range(10))), timeout=20,
    )
    assert amqp_connection.channels == {persistent.number: persistent}
    await persistent.queue_declare(auto_delete=True, timeout=5)
    assert not amqp_connection.is_closed


@pytest.mark.parametrize("publisher_confirms", [False, True])
@pytest.mark.parametrize("wait", [False, True])
async def test_concurrent_publish_on_channel_closed_by_broker(
    amqp_connection: aiormq.Connection, publisher_confirms: bool, wait: bool,
) -> None:
    other = await amqp_connection.channel()

    for _ in range(5):
        channel = await amqp_connection.channel(
            publisher_confirms=publisher_confirms,
        )
        # The broker closes the channel on the first message. The rest of the
        # calls must not write a frame after Channel.Close-Ok, because
        # the broker closes the whole connection in this case.
        await asyncio.wait_for(
            asyncio.gather(
                *(
                    channel.basic_publish(
                        b"test", exchange=str(uuid4()), wait=wait,
                    ) for _ in range(100)
                ), return_exceptions=True,
            ), timeout=10,
        )
        with pytest.raises(aiormq.exceptions.ChannelNotFoundEntity):
            await asyncio.wait_for(channel.closing, timeout=5)

    await other.basic_qos(prefetch_count=1, timeout=5)
    assert not amqp_connection.is_closed


async def test_channel_number_reuse_with_full_write_queue(
    amqp_connection: aiormq.Connection, monkeypatch: pytest.MonkeyPatch,
) -> None:
    channel = await amqp_connection.channel()
    write_queue = amqp_connection.write_queue
    heartbeat = ChannelFrame.marshall(0, [Heartbeat()])
    resume = asyncio.Event()
    drain = asyncio.StreamWriter.drain

    async def blocked_drain(writer: asyncio.StreamWriter) -> None:
        await resume.wait()
        await drain(writer)

    declaration = asyncio.create_task(
        channel.queue_declare(str(uuid4()), passive=True, timeout=5),
    )
    while write_queue.empty():
        await asyncio.sleep(0)

    with monkeypatch.context() as patch:
        patch.setattr(asyncio.StreamWriter, "drain", blocked_drain)
        # The writer sends the declaration, and then it waits for the drain
        # of this frame.
        drained = asyncio.get_running_loop().create_future()
        await write_queue.put(
            ChannelFrame.marshall(0, [Heartbeat()], drain_future=drained),
        )
        while not write_queue.empty():
            await asyncio.sleep(0)
        while not write_queue.full():
            write_queue.put_nowait(heartbeat)

        with pytest.raises(aiormq.exceptions.ChannelNotFoundEntity):
            await asyncio.wait_for(declaration, timeout=5)
        resume.set()
        await asyncio.wait_for(drained, timeout=5)

    other = await amqp_connection.channel(
        channel_number=channel.number, timeout=5,
    )
    await other.queue_declare(auto_delete=True, timeout=5)
    await other.close()
    assert not amqp_connection.is_closed


async def test_open_timeout_while_channel_number_is_closing(
    amqp_connection: aiormq.Connection, monkeypatch: pytest.MonkeyPatch,
) -> None:
    channel = await amqp_connection.channel()
    received = asyncio.Event()
    resume = asyncio.Event()
    original = channel._on_close_frame

    async def delayed_close(frame: aiormq.spec.Channel.Close) -> None:
        received.set()
        await resume.wait()
        await original(frame)

    monkeypatch.setattr(channel, "_on_close_frame", delayed_close)
    declaration = asyncio.create_task(
        channel.queue_declare(str(uuid4()), passive=True, timeout=5),
    )
    try:
        await asyncio.wait_for(received.wait(), timeout=5)
        with pytest.raises(asyncio.TimeoutError):
            await amqp_connection.channel(
                channel_number=channel.number, timeout=0.1,
            )
        assert channel.number not in amqp_connection.channels
    finally:
        resume.set()
        with pytest.raises(aiormq.exceptions.ChannelNotFoundEntity):
            await asyncio.wait_for(declaration, timeout=5)

    other = await amqp_connection.channel(
        channel_number=channel.number, timeout=5,
    )
    await other.queue_declare(auto_delete=True, timeout=5)
    assert not amqp_connection.is_closed


async def test_open_channel_while_another_one_is_closing(
    amqp_connection: aiormq.Connection, monkeypatch: pytest.MonkeyPatch,
) -> None:
    channel = await amqp_connection.channel()
    opened = asyncio.get_running_loop().create_future()
    original = channel._on_close_frame

    async def open_another(frame: aiormq.spec.Channel.Close) -> None:
        # The reader of the closing channel waits for the new channel
        try:
            opened.set_result(await amqp_connection.channel(timeout=5))
        except Exception as e:
            opened.set_exception(e)
        await original(frame)

    monkeypatch.setattr(channel, "_on_close_frame", open_another)
    with pytest.raises(aiormq.exceptions.ChannelNotFoundEntity):
        await channel.queue_declare(str(uuid4()), passive=True, timeout=10)

    other = await opened
    assert other.number != channel.number
    await other.queue_declare(auto_delete=True, timeout=5)
    assert not amqp_connection.is_closed
