"""Task processor for handling gateway requests."""

import asyncio
import logging

from common.models.schemas import TaskMessage, TaskResult, TaskType
from common.redis_client import RedisClient
from worker.services.container_manager import ContainerManager
from worker.services.zmq_bridge import ZMQBridge

logger = logging.getLogger(__name__)


class TaskProcessor:
    """
    Processes tasks from the gateway via Redis queue.

    Handles kernel lifecycle operations:
    - CREATE_KERNEL
    - SHUTDOWN_KERNEL
    - RESTART_KERNEL
    - INTERRUPT_KERNEL
    """

    def __init__(
        self,
        redis_client: RedisClient,
        container_manager: ContainerManager,
        zmq_bridge: ZMQBridge,
        worker_id: str,
    ) -> None:
        self._redis = redis_client
        self._container_manager = container_manager
        self._zmq_bridge = zmq_bridge
        self._worker_id = worker_id
        self._running = False

    async def start(self, poll_timeout: float = 5.0) -> None:
        """Start processing tasks from the queue."""
        self._running = True
        logger.info(f"Task processor started (worker: {self._worker_id})")

        while self._running:
            try:
                task = await self._redis.dequeue_task(timeout=poll_timeout)
                if task is not None:
                    await self._process_task(task)
            except Exception as e:
                logger.error(f"Error processing task: {e}")
                await asyncio.sleep(1)

    async def stop(self) -> None:
        """Stop processing tasks."""
        self._running = False
        logger.info("Task processor stopped")

    async def _process_task(self, task: TaskMessage) -> None:
        """Process a single task."""
        logger.info(f"Processing task {task.task_id}: {task.task_type}")

        try:
            result = await self._handle_task(task)
            await self._redis.publish_result(result)
        except Exception as e:
            logger.error(f"Task {task.task_id} failed: {e}")
            result = TaskResult(
                task_id=task.task_id,
                kernel_id=task.kernel_id,
                success=False,
                error=str(e),
            )
            await self._redis.publish_result(result)

    async def _handle_task(self, task: TaskMessage) -> TaskResult:
        """Handle task based on type."""
        if task.task_type == TaskType.CREATE_KERNEL:
            return await self._handle_create_kernel(task)
        elif task.task_type == TaskType.SHUTDOWN_KERNEL:
            return await self._handle_shutdown_kernel(task)
        elif task.task_type == TaskType.RESTART_KERNEL:
            return await self._handle_restart_kernel(task)
        elif task.task_type == TaskType.INTERRUPT_KERNEL:
            return await self._handle_interrupt_kernel(task)
        else:
            raise ValueError(f"Unknown task type: {task.task_type}")

    async def _handle_create_kernel(self, task: TaskMessage) -> TaskResult:
        """Handle kernel creation."""
        name = task.payload.get("name", "python3")

        # Create container
        connection_info = await self._container_manager.create_kernel_container(
            kernel_id=task.kernel_id,
            name=name,
        )

        # Wait a bit for kernel to start
        await asyncio.sleep(2)

        # Start ZMQ bridge for this kernel
        await self._zmq_bridge.start_bridge(task.kernel_id, connection_info)

        return TaskResult(
            task_id=task.task_id,
            kernel_id=task.kernel_id,
            success=True,
            result={"connection_info": connection_info},
        )

    async def _handle_shutdown_kernel(self, task: TaskMessage) -> TaskResult:
        """Handle kernel shutdown."""
        # Stop ZMQ bridge first
        await self._zmq_bridge.stop_bridge(task.kernel_id)

        # Then stop container
        success = await self._container_manager.stop_kernel_container(task.kernel_id)

        return TaskResult(
            task_id=task.task_id,
            kernel_id=task.kernel_id,
            success=success,
            error=None if success else "Kernel not found",
        )

    async def _handle_restart_kernel(self, task: TaskMessage) -> TaskResult:
        """Handle kernel restart."""
        try:
            # Stop ZMQ bridge
            await self._zmq_bridge.stop_bridge(task.kernel_id)

            # Restart container
            connection_info = await self._container_manager.restart_kernel_container(
                task.kernel_id
            )

            # Wait for kernel to restart
            await asyncio.sleep(2)

            # Restart ZMQ bridge
            await self._zmq_bridge.start_bridge(task.kernel_id, connection_info)

            return TaskResult(
                task_id=task.task_id,
                kernel_id=task.kernel_id,
                success=True,
                result={"connection_info": connection_info},
            )
        except ValueError as e:
            return TaskResult(
                task_id=task.task_id,
                kernel_id=task.kernel_id,
                success=False,
                error=str(e),
            )

    async def _handle_interrupt_kernel(self, task: TaskMessage) -> TaskResult:
        """Handle kernel interrupt."""
        success = await self._container_manager.interrupt_kernel_container(task.kernel_id)

        return TaskResult(
            task_id=task.task_id,
            kernel_id=task.kernel_id,
            success=success,
            error=None if success else "Kernel not found",
        )
