import asyncio

import pytest


@pytest.mark.parametrize("on_return_raises", [False, True])
async def test_return_callback_without_publisher_confirms(
    amqp_connection, on_return_raises,
):
    channel = await amqp_connection.channel(
        publisher_confirms=False, on_return_raises=on_return_raises,
    )
    returned = asyncio.get_running_loop().create_future()
    channel.on_return_callbacks.add(returned.set_result)

    await channel.basic_publish(
        b"unroutable", routing_key="absent", mandatory=True,
    )

    message = await asyncio.wait_for(returned, timeout=5)
    assert message.body == b"unroutable"
    assert message.delivery.routing_key == "absent"
    # The channel must stay usable
    await channel.basic_qos(prefetch_count=1, timeout=5)


@pytest.mark.parametrize("publisher_confirms", [False, True])
async def test_return_callback_removes_itself(
    amqp_connection, publisher_confirms,
):
    channel = await amqp_connection.channel(
        publisher_confirms=publisher_confirms, on_return_raises=False,
    )
    returned = asyncio.get_running_loop().create_future()

    def callback(message):
        channel.on_return_callbacks.discard(callback)
        returned.set_result(message)

    channel.on_return_callbacks.add(callback)
    channel.on_return_callbacks.add(lambda _: None)
    await channel.basic_publish(
        b"unroutable", routing_key="absent", mandatory=True, timeout=5,
    )

    assert (await asyncio.wait_for(returned, timeout=5)).body == b"unroutable"
    await channel.basic_qos(prefetch_count=1, timeout=5)
