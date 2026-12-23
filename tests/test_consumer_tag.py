import asyncio

import pytest


async def test_consumer_tag_after_failed_consume(amqp_connection):
    channel = await amqp_connection.channel()
    queue = (await channel.queue_declare(exclusive=True)).queue

    async def callback(message):  # pragma: no cover
        pass

    with pytest.raises(TypeError):
        await channel.basic_consume(
            queue, callback, consumer_tag="tag",
            arguments={"unsupported": object()},
        )

    assert "tag" not in channel.consumers
    result = await channel.basic_consume(queue, callback, consumer_tag="tag")
    assert result.consumer_tag == "tag"


async def test_consumer_tag_after_timeout_of_sent_consume(
    amqp_connection, monkeypatch,
):
    channel = await amqp_connection.channel()
    queue = (await channel.queue_declare(exclusive=True)).queue

    async def callback(message):  # pragma: no cover
        pass

    class Queue:
        async def get(self):
            await asyncio.Event().wait()

    # The broker starts the consumer, but the client does not get ConsumeOk
    monkeypatch.setattr(channel, "rpc_frames", Queue())
    with pytest.raises(asyncio.TimeoutError):
        await channel.basic_consume(
            queue, callback, consumer_tag="tag", timeout=0.1,
        )
    assert "tag" in channel.consumers
