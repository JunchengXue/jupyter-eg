"""Worker application entry point."""

import asyncio
import logging
import signal

from common.redis_client import close_redis_client, get_redis_client
from worker.config import get_worker_settings
from worker.services.container_manager import get_container_manager, shutdown_container_manager
from worker.services.task_processor import TaskProcessor
from worker.services.zmq_bridge import get_zmq_bridge, shutdown_zmq_bridge

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


async def run_worker() -> None:
    """Run the worker process."""
    settings = get_worker_settings()
    logger.info(f"Starting Worker {settings.worker_id} in {settings.environment} mode")

    # Initialize services
    redis_client = await get_redis_client()
    container_manager = await get_container_manager()
    zmq_bridge = await get_zmq_bridge(redis_client)

    # Create task processor
    processor = TaskProcessor(
        redis_client=redis_client,
        container_manager=container_manager,
        zmq_bridge=zmq_bridge,
        worker_id=settings.worker_id,
    )

    # Setup shutdown handling
    shutdown_event = asyncio.Event()

    def signal_handler() -> None:
        logger.info("Received shutdown signal")
        shutdown_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, signal_handler)

    # Start processing in background
    processor_task = asyncio.create_task(
        processor.start(poll_timeout=settings.task_poll_timeout)
    )

    # Wait for shutdown signal
    await shutdown_event.wait()

    # Graceful shutdown
    logger.info("Shutting down worker")
    await processor.stop()
    processor_task.cancel()

    try:
        await processor_task
    except asyncio.CancelledError:
        pass

    await shutdown_zmq_bridge()
    await shutdown_container_manager()
    await close_redis_client()
    logger.info("Worker shutdown complete")


def main() -> None:
    """Entry point for console script."""
    asyncio.run(run_worker())


if __name__ == "__main__":
    main()
