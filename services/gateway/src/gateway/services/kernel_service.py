"""Kernel service for gateway - coordinates with worker via Redis."""

import logging
from datetime import datetime
from typing import Any, AsyncIterator
from uuid import uuid4

from common.models.schemas import KernelResponse, KernelStatus, TaskMessage, TaskType
from common.redis_client import RedisClient, get_redis_client
from gateway.config import get_gateway_settings

logger = logging.getLogger(__name__)


class KernelService:
    """
    Gateway's kernel service.

    Coordinates kernel operations with worker through Redis task queue.
    Does NOT directly manage containers - that's the worker's job.
    """

    def __init__(self, redis_client: RedisClient) -> None:
        self._redis = redis_client
        self._settings = get_gateway_settings()
        # In-memory kernel tracking (will be replaced with DB)
        self._kernels: dict[str, dict[str, Any]] = {}

    async def list_kernels(self) -> list[KernelResponse]:
        """List all active kernels."""
        return [
            KernelResponse(
                id=kernel_id,
                name=data["name"],
                status=data["status"],
                execution_count=data["execution_count"],
                last_activity=data["last_activity"],
            )
            for kernel_id, data in self._kernels.items()
        ]

    async def create_kernel(self, name: str = "python3") -> KernelResponse:
        """Create a new kernel via worker."""
        kernel_id = str(uuid4())
        task_id = str(uuid4())

        # Send task to worker
        task = TaskMessage(
            task_id=task_id,
            task_type=TaskType.CREATE_KERNEL,
            kernel_id=kernel_id,
            payload={"name": name},
        )
        await self._redis.enqueue_task(task)

        # Wait for result
        result = await self._redis.wait_for_result(
            task_id, timeout=self._settings.task_timeout
        )

        if result is None or not result.success:
            error = result.error if result else "Timeout"
            raise RuntimeError(f"Failed to create kernel: {error}")

        # Track kernel locally
        now = datetime.utcnow()
        self._kernels[kernel_id] = {
            "name": name,
            "status": KernelStatus.IDLE,
            "execution_count": 0,
            "last_activity": now,
        }

        logger.info(f"Created kernel {kernel_id}")

        return KernelResponse(
            id=kernel_id,
            name=name,
            status=KernelStatus.IDLE,
            execution_count=0,
            last_activity=now,
        )

    async def get_kernel(self, kernel_id: str) -> KernelResponse | None:
        """Get kernel information."""
        data = self._kernels.get(kernel_id)
        if data is None:
            return None

        return KernelResponse(
            id=kernel_id,
            name=data["name"],
            status=data["status"],
            execution_count=data["execution_count"],
            last_activity=data["last_activity"],
        )

    async def shutdown_kernel(self, kernel_id: str) -> bool:
        """Shutdown kernel via worker."""
        if kernel_id not in self._kernels:
            return False

        task_id = str(uuid4())
        task = TaskMessage(
            task_id=task_id,
            task_type=TaskType.SHUTDOWN_KERNEL,
            kernel_id=kernel_id,
        )
        await self._redis.enqueue_task(task)

        result = await self._redis.wait_for_result(
            task_id, timeout=self._settings.task_timeout
        )

        if result and result.success:
            del self._kernels[kernel_id]
            logger.info(f"Shutdown kernel {kernel_id}")
            return True

        return False

    async def restart_kernel(self, kernel_id: str) -> KernelResponse | None:
        """Restart kernel via worker."""
        if kernel_id not in self._kernels:
            return None

        task_id = str(uuid4())
        task = TaskMessage(
            task_id=task_id,
            task_type=TaskType.RESTART_KERNEL,
            kernel_id=kernel_id,
        )
        await self._redis.enqueue_task(task)

        result = await self._redis.wait_for_result(
            task_id, timeout=self._settings.task_timeout
        )

        if result and result.success:
            self._kernels[kernel_id]["status"] = KernelStatus.IDLE
            self._kernels[kernel_id]["execution_count"] = 0
            self._kernels[kernel_id]["last_activity"] = datetime.utcnow()
            logger.info(f"Restarted kernel {kernel_id}")
            return await self.get_kernel(kernel_id)

        return None

    async def interrupt_kernel(self, kernel_id: str) -> bool:
        """Interrupt kernel via worker."""
        if kernel_id not in self._kernels:
            return False

        task_id = str(uuid4())
        task = TaskMessage(
            task_id=task_id,
            task_type=TaskType.INTERRUPT_KERNEL,
            kernel_id=kernel_id,
        )
        await self._redis.enqueue_task(task)

        result = await self._redis.wait_for_result(
            task_id, timeout=self._settings.task_timeout
        )

        if result and result.success:
            logger.info(f"Interrupted kernel {kernel_id}")
            return True

        return False

    async def update_activity(self, kernel_id: str) -> None:
        """Update kernel last activity timestamp."""
        if kernel_id in self._kernels:
            self._kernels[kernel_id]["last_activity"] = datetime.utcnow()

    async def send_kernel_message(self, kernel_id: str, message: dict[str, Any]) -> None:
        """Send message to kernel via Redis (for WebSocket proxy)."""
        # Publish to kernel input channel
        channel = f"jupyter_eg:kernel_input:{kernel_id}"
        import json
        logger.info(f"send the message to kernel, message: {message}")
        await self._redis.client.publish(channel, json.dumps(message))

    async def receive_kernel_messages(self, kernel_id: str) -> AsyncIterator[dict[str, Any]]:
        """Receive messages from kernel via Redis pub/sub."""
        async for message in self._redis.subscribe_kernel_messages(kernel_id):
            yield message


# Dependency injection
_kernel_service: KernelService | None = None


async def get_kernel_service() -> KernelService:
    """Get or create KernelService instance."""
    global _kernel_service
    if _kernel_service is None:
        redis_client = await get_redis_client()
        _kernel_service = KernelService(redis_client)
    return _kernel_service


async def shutdown_kernel_service() -> None:
    """Shutdown KernelService."""
    global _kernel_service
    if _kernel_service is not None:
        # Shutdown all kernels
        kernel_ids = list(_kernel_service._kernels.keys())
        for kernel_id in kernel_ids:
            await _kernel_service.shutdown_kernel(kernel_id)
        _kernel_service = None
