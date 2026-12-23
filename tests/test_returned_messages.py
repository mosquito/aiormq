import asyncio

import pytest

import aiormq


@pytest.mark.parametrize("message_id", [None, "same"])
async def test_return_with_same_message_id(amqp_connection, message_id):
    channel = await amqp_connection.channel()
    queue = (await channel.queue_declare(exclusive=True)).queue
    # The first call sets a message_id if there is none, so all the messages
    # have the same message_id in both cases.
    properties = aiormq.spec.Basic.Properties(message_id=message_id)
    routing_keys = ["absent", queue, "absent", "other-absent", queue]

    results = await asyncio.wait_for(
        asyncio.gather(
            *(
                channel.basic_publish(
                    b"test", routing_key=routing_key, properties=properties,
                    mandatory=True,
                ) for routing_key in routing_keys
            ), return_exceptions=True,
        ), timeout=10,
    )

    for routing_key, result in zip(routing_keys, results, strict=True):
        if routing_key == queue:
            assert isinstance(result, aiormq.spec.Basic.Ack)
        else:
            assert isinstance(result, aiormq.exceptions.PublishError)
            assert result.message.delivery.routing_key == routing_key

    await asyncio.sleep(0)
    assert not channel.message_id_delivery_tag
    assert not channel.confirmations


async def test_return_does_not_reject_not_mandatory_message(amqp_connection):
    channel = await amqp_connection.channel()

    results = await asyncio.wait_for(
        asyncio.gather(
            *(
                channel.basic_publish(
                    b"test", routing_key="absent", mandatory=mandatory,
                    properties=aiormq.spec.Basic.Properties(message_id="same"),
                ) for mandatory in (False, True, False)
            ), return_exceptions=True,
        ), timeout=10,
    )

    assert [type(result) for result in results] == [
        aiormq.spec.Basic.Ack,
        aiormq.exceptions.PublishError,
        aiormq.spec.Basic.Ack,
    ]
