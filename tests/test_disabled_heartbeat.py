import asyncio
import ssl
from contextlib import suppress

import pamqp.frame
import pytest

import aiormq
from aiormq.abc import ChannelFrame
from aiormq.connection import TCPTransportFactory, TLSTransportFactory

from .conftest import cert_path


@pytest.mark.parametrize("heartbeat", [0, 60])
async def test_close_idle_connection(amqp_url, monkeypatch, heartbeat):
    connection = await aiormq.connect(
        amqp_url.update_query(heartbeat=heartbeat),
    )
    # The last frame was received 30 seconds ago
    connection._Connection__last_frame_time -= 30
    assert not connection.is_connection_was_stuck

    written = []
    write = asyncio.StreamWriter.write

    def record_write(writer, data):
        written.append(pamqp.frame.unmarshal(data)[2])
        write(writer, data)

    monkeypatch.setattr(asyncio.StreamWriter, "write", record_write)
    await asyncio.wait_for(connection.close(), timeout=5)

    assert [type(frame) for frame in written] == [
        aiormq.spec.Connection.Close,
    ]


@pytest.mark.parametrize(
    "scheme,peer", [("amqp", "stopped"), ("amqp", "slow"), ("amqps", "slow")],
)
@pytest.mark.parametrize("cancel", [False, True])
async def test_close_with_unsent_data(scheme, peer, cancel):
    size = 20_000_000
    release = asyncio.Event()
    received = 0

    async def broker(reader, writer):
        """Accept the connection, then read slowly or do not read."""
        nonlocal received
        frames = [
            aiormq.spec.Connection.Start(server_properties={}),
            aiormq.spec.Connection.Tune(frame_max=131072),
            aiormq.spec.Connection.OpenOk(),
        ]
        await reader.readexactly(8)
        for frame in frames:
            writer.write(pamqp.frame.marshal(frame, 0))
            received += len(await reader.read(65536))
        while peer == "slow" and (data := await reader.read(65536)):
            received += len(data)
            await asyncio.sleep(0.004)
        await release.wait()
        writer.close()

    context = None
    factory = TCPTransportFactory
    if scheme == "amqps":
        context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
        context.load_cert_chain(
            cert_path("server.pem"), cert_path("server.key"),
        )
        factory = TLSTransportFactory

    server = await asyncio.start_server(broker, "127.0.0.1", 0, ssl=context)
    port = server.sockets[0].getsockname()[1]
    transport = None

    class Factory(factory):
        async def create(self, url, **kwargs):
            nonlocal transport
            reader, writer = await super().create(url, **kwargs)
            transport = writer.transport
            return reader, writer

    connection = await aiormq.connect(
        f"{scheme}://guest:guest@127.0.0.1:{port}/?heartbeat=0&no_verify_ssl=1",
        transport_factory=Factory(),
    )
    connection._Connection__heartbeat_grace_timeout = 0.3
    try:
        await connection.write_queue.put(
            ChannelFrame(payload=b"0" * size, should_close=False),
        )
        await asyncio.sleep(0.1)
        with suppress(asyncio.TimeoutError):
            await asyncio.wait_for(
                connection.close(), timeout=0.5 if cancel else 15,
            )

        def is_finished():
            if peer == "slow":
                return received > size
            return transport.get_write_buffer_size() == 0

        for _ in range(100):
            if is_finished():
                break
            await asyncio.sleep(0.1)
        assert is_finished()
        assert transport.is_closing()
    finally:
        release.set()
        server.close()
