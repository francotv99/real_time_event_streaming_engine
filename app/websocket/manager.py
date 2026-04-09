import logging
from fastapi import WebSocket

logger = logging.getLogger(__name__)


class ConnectionManager:
    def __init__(self):
        self._channels: dict[str, set[WebSocket]] = {}

    async def connect(self, websocket: WebSocket, channel: str):
        await websocket.accept()
        self._channels.setdefault(channel, set()).add(websocket)
        logger.info(f"Client connected to channel '{channel}'")

    def disconnect(self, websocket: WebSocket, channel: str):
        if channel in self._channels:
            self._channels[channel].discard(websocket)
            if not self._channels[channel]:
                del self._channels[channel]
        logger.info(f"Client disconnected from channel '{channel}'")

    def has_subscribers(self, channel: str) -> bool:
        return bool(self._channels.get(channel))

    async def broadcast(self, channel: str, message: str):
        connections = self._channels.get(channel, set()).copy()
        dead = set()
        for ws in connections:
            try:
                await ws.send_text(message)
            except Exception:
                dead.add(ws)
        for ws in dead:
            self._channels.get(channel, set()).discard(ws)


manager = ConnectionManager()
