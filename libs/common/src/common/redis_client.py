"""Redis client for task queue and pub/sub."""

import json
import logging
from typing import Any

import redis.asyncio as redis

from common.config import get_common_settings
from common.models.schemas import TaskMessage, TaskResult

logger = logging.getLogger(__name__)

# Queue names
TASK_QUEUE = "jupyter_eg:tasks"
RESULT_CHANNEL_PREFIX = "jupyter_eg:results:"
KERNEL_MSG_CHANNEL_PREFIX = "jupyter_eg:kernel_msg:"


class RedisClient:
    """Redis client for Gateway <-> Worker communication."""

    def __init__(self) -> None:
        self._client: redis.Redis | None = None

    async def connect(self) -> None:
        """Connect to Redis."""
        if self._client is None:
            settings = get_common_settings()
            self._client = redis.from_url(
                str(settings.redis.url),
                encoding="utf-8",
                decode_responses=True,
            )
            logger.info("Connected to Redis")

    async def close(self) -> None:
        """Close Redis connection."""
        if self._client is not None:
            await self._client.close()
            self._client = None
            logger.info("Redis connection closed")

    @property
    def client(self) -> redis.Redis:
        """Get Redis client."""
        if self._client is None:
            raise RuntimeError("Redis client not connected")
        return self._client

    # --- Task Queue Operations (for Gateway) ---

    async def enqueue_task(self, task: TaskMessage) -> None:
        """Enqueue a task for worker processing."""
        await self.client.lpush(TASK_QUEUE, task.model_dump_json())
        logger.debug(f"Enqueued task {task.task_id}: {task.task_type}")

    async def wait_for_result(
        self, task_id: str, timeout: float = 30.0
    ) -> TaskResult | None:
        """Wait for task result from worker."""
        channel = f"{RESULT_CHANNEL_PREFIX}{task_id}"
        pubsub = self.client.pubsub()

        try:
            await pubsub.subscribe(channel)

            # Wait for message with timeout
            async for message in pubsub.listen():
                if message["type"] == "message":
                    data = json.loads(message["data"])
                    return TaskResult(**data)

        except TimeoutError:
            logger.warning(f"Timeout waiting for task {task_id}")
            return None
        finally:
            await pubsub.unsubscribe(channel)
            await pubsub.close()

    # --- Task Queue Operations (for Worker) ---

    async def dequeue_task(self, timeout: float = 0) -> TaskMessage | None:
        """Dequeue a task for processing (blocking)."""
        result = await self.client.brpop(TASK_QUEUE, timeout=int(timeout))
        if result is None:
            return None

        _, data = result
        return TaskMessage(**json.loads(data))

    async def publish_result(self, result: TaskResult) -> None:
        """Publish task result to waiting gateway."""
        channel = f"{RESULT_CHANNEL_PREFIX}{result.task_id}"
        await self.client.publish(channel, result.model_dump_json())
        logger.debug(f"Published result for task {result.task_id}")

    # --- Kernel Message Channel Operations ---

    async def publish_kernel_message(self, kernel_id: str, message: dict[str, Any]) -> None:
        """Publish kernel message (from worker to gateway)."""
        channel = f"{KERNEL_MSG_CHANNEL_PREFIX}{kernel_id}"
        await self.client.publish(channel, json.dumps(message))

    async def subscribe_kernel_messages(self, kernel_id: str):
        """Subscribe to kernel messages (for gateway)."""
        channel = f"{KERNEL_MSG_CHANNEL_PREFIX}{kernel_id}"
        logger.info(f"Subscribing to kernel messages channel: {channel}")
        pubsub = self.client.pubsub()
        await pubsub.subscribe(channel)
        logger.info(f"Subscribed to kernel messages channel: {channel}")

        try:
            async for message in pubsub.listen():
                logger.debug(f"Redis pubsub message received: type={message['type']}")
                if message["type"] == "message":
                    data = json.loads(message["data"])
                    logger.info(f"Kernel message received from Redis: {data.get('header', {}).get('msg_type', 'unknown')}")
                    yield data
        finally:
            await pubsub.unsubscribe(channel)
            await pubsub.close()

    # --- General Operations ---

    async def set(self, key: str, value: Any, ex: int | None = None) -> None:
        """Set a key-value pair."""
        if isinstance(value, (dict, list)):
            value = json.dumps(value)
        await self.client.set(key, value, ex=ex)

    async def get(self, key: str) -> str | None:
        """Get a value by key."""
        return await self.client.get(key)

    async def delete(self, key: str) -> None:
        """Delete a key."""
        await self.client.delete(key)


# Global instance
_redis_client: RedisClient | None = None


async def get_redis_client() -> RedisClient:
    """Get or create Redis client instance."""
    global _redis_client
    if _redis_client is None:
        _redis_client = RedisClient()
        await _redis_client.connect()
    return _redis_client


async def close_redis_client() -> None:
    """Close Redis client."""
    global _redis_client
    if _redis_client is not None:
        await _redis_client.close()
        _redis_client = None
