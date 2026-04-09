import json
import logging
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket, WebSocketDisconnect

from app.websocket.manager import manager
from app.services.pubsub import PubSubService

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")

pubsub = PubSubService(REDIS_URL)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await pubsub.connect()
    yield
    await pubsub.disconnect()


app = FastAPI(title="Real-Time Event Streaming Engine", lifespan=lifespan)


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.websocket("/ws/{channel}")
async def websocket_endpoint(websocket: WebSocket, channel: str):
    await manager.connect(websocket, channel)
    await pubsub.subscribe(channel, _on_redis_message)

    try:
        while True:
            data = await websocket.receive_text()
            message = json.dumps({"channel": channel, "data": data})
            await pubsub.publish(channel, message)
    except WebSocketDisconnect:
        manager.disconnect(websocket, channel)
        if not manager.has_subscribers(channel):
            await pubsub.unsubscribe(channel)


async def _on_redis_message(channel: str, message: str):
    await manager.broadcast(channel, message)
