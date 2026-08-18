"""Serve the digital twin and relay MaixCAM2 IMU packets to its browser clients.

The bridge deliberately keeps the payload local: MaixCAM2 sends UDP JSON on the
USB-NCM link, and this process forwards only that telemetry to local WebSocket
clients.  It does not upload raw video, audio, or IMU data to the internet.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import time
from pathlib import Path
from typing import Any

from aiohttp import web


ROOT = Path(__file__).resolve().parent
CLIENTS: set[web.WebSocketResponse] = set()
LATEST_PACKET: dict[str, Any] | None = None


def valid_packet(value: Any) -> dict[str, Any] | None:
    if not isinstance(value, dict) or value.get("type") != "maixcam2.imu.euler.v1":
        return None
    try:
        for field in ("pitch", "roll", "yaw"):
            float(value[field])
    except (KeyError, TypeError, ValueError):
        return None
    return value


async def broadcast(packet: dict[str, Any]) -> None:
    disconnected: list[web.WebSocketResponse] = []
    for client in CLIENTS:
        if client.closed:
            disconnected.append(client)
            continue
        try:
            await client.send_json(packet)
        except ConnectionError:
            disconnected.append(client)
    for client in disconnected:
        CLIENTS.discard(client)


class IMUDatagramProtocol(asyncio.DatagramProtocol):
    def datagram_received(self, data: bytes, _addr: tuple[str, int]) -> None:
        global LATEST_PACKET
        try:
            candidate = json.loads(data.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return
        packet = valid_packet(candidate)
        if packet is None:
            return
        packet["bridge_received_ms"] = round(time.time() * 1000)
        LATEST_PACKET = packet
        asyncio.create_task(broadcast(packet))


async def index(_request: web.Request) -> web.FileResponse:
    return web.FileResponse(ROOT / "index.html")


async def health(_request: web.Request) -> web.Response:
    return web.json_response({"ok": True, "latest_packet": LATEST_PACKET})


async def imu_websocket(request: web.Request) -> web.WebSocketResponse:
    socket = web.WebSocketResponse(heartbeat=20)
    await socket.prepare(request)
    CLIENTS.add(socket)
    await socket.send_json({"type": "bridge.status.v1", "connected": True, "has_packet": LATEST_PACKET is not None})
    if LATEST_PACKET is not None:
        await socket.send_json(LATEST_PACKET)
    try:
        async for _message in socket:
            pass
    finally:
        CLIENTS.discard(socket)
    return socket


async def on_startup(app: web.Application) -> None:
    loop = asyncio.get_running_loop()
    transport, _ = await loop.create_datagram_endpoint(
        IMUDatagramProtocol,
        local_addr=(app["udp_host"], app["udp_port"]),
    )
    app["udp_transport"] = transport


async def on_cleanup(app: web.Application) -> None:
    app["udp_transport"].close()


def make_app(udp_host: str, udp_port: int) -> web.Application:
    app = web.Application()
    app["udp_host"] = udp_host
    app["udp_port"] = udp_port
    app.router.add_get("/", index)
    app.router.add_get("/healthz", health)
    app.router.add_get("/ws/imu", imu_websocket)
    app.router.add_static("/", ROOT, show_index=False)
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="Local MaixCAM2 IMU-to-browser relay")
    parser.add_argument("--host", default="0.0.0.0", help="HTTP/WebSocket bind address")
    parser.add_argument("--port", type=int, default=8786, help="HTTP/WebSocket port")
    parser.add_argument("--udp-host", default="0.0.0.0", help="UDP bind address")
    parser.add_argument("--udp-port", type=int, default=9010, help="UDP receive port")
    args = parser.parse_args()
    print(f"Open http://127.0.0.1:{args.port}/?room=living")
    print(f"Awaiting MaixCAM2 UDP telemetry on {args.udp_host}:{args.udp_port}")
    web.run_app(make_app(args.udp_host, args.udp_port), host=args.host, port=args.port)


if __name__ == "__main__":
    main()
