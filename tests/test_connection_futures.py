import asyncio
import gc
import weakref

import pytest
from pamqp.heartbeat import Heartbeat

from aiormq.abc import ChannelFrame
from aiormq.exceptions import (
    AMQPConnectionError, ChannelInvalidStateError, ConnectionClosed,
)


async def test_connection_close_during_publish_drain(
    amqp_connection, monkeypatch, event_loop,
):
    channel = await amqp_connection.channel()
    entered = asyncio.Event()
    contexts = []
    previous = event_loop.get_exception_handler()
    event_loop.set_exception_handler(
        lambda loop, context: contexts.append(context),
    )

    class Queue:
        async def put(self, frame):
            # Hold the frame before the writer drains it. Connection shutdown
            # rejects both futures while publish is only awaiting the drain.
            entered.set()

    try:
        with monkeypatch.context() as patch:
            patch.setattr(channel, "write_queue", Queue())
            task = asyncio.create_task(channel.basic_publish(b"test"))
            await asyncio.wait_for(entered.wait(), 2)
            confirmation = weakref.ref(channel.confirmations[1])
            error = ConnectionClosed(320, "CONNECTION_FORCED")
            await amqp_connection.close(error)
            with pytest.raises(ConnectionClosed):
                await task
            # Closing futures retain the shared exception. Drop its traceback
            # so the publish frame does not keep the confirmation alive.
            error.__traceback__ = None
            del task, error
        channel.confirmations.clear()
        await asyncio.sleep(0)
        gc.collect()
        assert not contexts
        assert confirmation() is None
    finally:
        event_loop.set_exception_handler(previous)


async def test_connection_loss_with_full_write_queue(
    proxy, proxy_connection, monkeypatch, event_loop,
):
    connection = proxy_connection
    channels = [
        await connection.channel(publisher_confirms=confirms)
        for confirms in (False, True) for _ in range(10)
    ]
    write_queue = connection.write_queue

    drain = asyncio.StreamWriter.drain
    reader_stopped = asyncio.Event()

    async def blocked_drain(writer):
        # The proxy uses streams in the same process
        if writer.get_extra_info("peername")[1] == proxy.proxy_port:
            await reader_stopped.wait()
        await drain(writer)

    monkeypatch.setattr(asyncio.StreamWriter, "drain", blocked_drain)
    # The writer waits for the drain of this frame and does not read the queue
    await write_queue.put(
        ChannelFrame.marshall(
            0, [Heartbeat()], drain_future=event_loop.create_future(),
        ),
    )
    while not write_queue.empty():
        await asyncio.sleep(0)
    while not write_queue.full():
        write_queue.put_nowait(ChannelFrame.marshall(0, [Heartbeat()]))

    calls = [
        *(
            channel.basic_publish(b"test", wait=wait)
            for channel in channels for wait in (True, False)
        ),
        channels[0].basic_ack(1),
        channels[0].basic_ack(1, wait=False),
        connection.update_secret("guest"),
    ]
    tasks = [asyncio.create_task(call) for call in calls]
    await asyncio.sleep(0.1)
    assert not any(task.done() for task in tasks)

    connection._reader_task.add_done_callback(
        lambda _: reader_stopped.set(),
    )
    await proxy.disconnect_all()
    results = await asyncio.wait_for(
        asyncio.gather(*tasks, return_exceptions=True), timeout=10,
    )
    assert connection.is_closed
    for result in results:
        # One call per channel waits for the queue, others wait for the lock
        if isinstance(result, ChannelInvalidStateError):
            continue
        assert isinstance(result, AMQPConnectionError)


async def test_update_secret_connection_loss(proxy, proxy_connection):
    with proxy.slowdown(1, 1):
        task = asyncio.create_task(proxy_connection.update_secret("guest"))
        await asyncio.sleep(0.1)
        await proxy.disconnect_all()
        with pytest.raises(AMQPConnectionError):
            await asyncio.wait_for(task, timeout=10)

    with pytest.raises(RuntimeError):
        await proxy_connection.update_secret("guest", timeout=1)
