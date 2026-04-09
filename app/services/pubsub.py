import asyncio
import logging
from typing import Awaitable, Callable

import redis.asyncio as redis

logger = logging.getLogger(__name__)


class PubSubService:
    def __init__(self, redis_url: str):
        self._redis_url = redis_url
        self._redis: redis.Redis | None = None
        self._tasks: dict[str, asyncio.Task] = {}

    async def connect(self):
        self._redis = redis.from_url(self._redis_url, decode_responses=True)
        logger.info("Connected to Redis")

    async def disconnect(self):
        for task in self._tasks.values():
            task.cancel()
        if self._redis:
            await self._redis.aclose()

    async def publish(self, channel: str, message: str):
        await self._redis.publish(channel, message)

    async def subscribe(self, channel: str, callback: Callable[[str, str], Awaitable[None]]):
        if channel in self._tasks:
            return
        task = asyncio.create_task(self._listen(channel, callback))
        self._tasks[channel] = task
        logger.info(f"Subscribed to Redis channel '{channel}'")

    async def unsubscribe(self, channel: str):
        task = self._tasks.pop(channel, None)
        if task:
            task.cancel()
            logger.info(f"Unsubscribed from Redis channel '{channel}'")

    async def _listen(self, channel: str, callback: Callable[[str, str], Awaitable[None]]):
        sub = self._redis.pubsub()
        await sub.subscribe(channel)
        try:
            async for message in sub.listen():
                if message["type"] == "message":
                    await callback(channel, message["data"])
        except asyncio.CancelledError:
            await sub.unsubscribe(channel)
            await sub.aclose()
