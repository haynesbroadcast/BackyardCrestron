from __future__ import annotations

import asyncio
import logging
import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from pydantic import BaseModel
from dotenv import load_dotenv

from .controller import CrestronBridge

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)

load_dotenv()

bridge = CrestronBridge(
    host=os.getenv("CRESTRON_HOST", "192.168.1.25"),
    port=int(os.getenv("CRESTRON_PORT", "41794")),
    ip_id=int(os.getenv("CRESTRON_IP_ID", "4"), 0),
)

websocket_clients: set[WebSocket] = set()
event_loop: asyncio.AbstractEventLoop | None = None


class DesiredState(BaseModel):
    on: bool


def bridge_state_changed(state: dict) -> None:
    if event_loop is None:
        return

    asyncio.run_coroutine_threadsafe(
        broadcast_state(state),
        event_loop,
    )


async def broadcast_state(state: dict) -> None:
    disconnected: list[WebSocket] = []

    for websocket in websocket_clients:
        try:
            await websocket.send_json(state)
        except Exception:
            disconnected.append(websocket)

    for websocket in disconnected:
        websocket_clients.discard(websocket)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global event_loop

    event_loop = asyncio.get_running_loop()
    bridge.add_listener(bridge_state_changed)

    try:
        await asyncio.to_thread(bridge.start)
        yield
    finally:
        await asyncio.to_thread(bridge.stop)


app = FastAPI(
    title="Crestron Bridge",
    version="0.1.0",
    lifespan=lifespan,
)


@app.get("/")
async def index():
    return FileResponse(
        Path(__file__).parent / "static" / "index.html"
    )



@app.get("/neo")
async def neo_interface():
    return FileResponse(
        Path(__file__).parent / "static" / "neo.html"
    )



@app.get("/apple")
async def apple_interface():
    return FileResponse(
        Path(__file__).parent / "static" / "apple.html"
    )


@app.get("/api/state")
async def get_state():
    return bridge.state()


@app.post("/api/volume/up")
async def volume_up():
    bridge.volume_up()
    return {"ok": True}


@app.post("/api/volume/down")
async def volume_down():
    bridge.volume_down()
    return {"ok": True}


@app.post("/api/volume/mute")
async def volume_mute():
    await asyncio.to_thread(bridge.mute)
    return {
        "ok": True,
        "volume": bridge.state().get("volume_text"),
    }


@app.post("/api/input/{input_name}")
async def select_input(input_name: str):
    try:
        bridge.select_input(input_name)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    return {"ok": True, "input": input_name}


@app.post("/api/light/{light_name}")
async def set_light(light_name: str, desired: DesiredState):
    try:
        bridge.set_light(light_name, desired.on)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    return {
        "ok": True,
        "light": light_name,
        "requested_state": desired.on,
    }


@app.post("/api/stereo")
async def set_stereo(desired: DesiredState):
    bridge.set_stereo(desired.on)
    return {
        "ok": True,
        "requested_state": desired.on,
    }


@app.post("/api/fountain")
async def set_fountain(desired: DesiredState):
    bridge.set_fountain(desired.on)
    return {
        "ok": True,
        "requested_state": desired.on,
    }


@app.websocket("/ws")
async def websocket_state(websocket: WebSocket):
    await websocket.accept()
    websocket_clients.add(websocket)

    try:
        await websocket.send_json(bridge.state())

        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        websocket_clients.discard(websocket)
