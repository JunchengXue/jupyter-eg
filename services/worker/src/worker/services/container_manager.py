"""Docker container management for kernels."""

import logging
from typing import Any
from uuid import uuid4

import docker
from docker.models.containers import Container

from common.config import get_common_settings

logger = logging.getLogger(__name__)


class ContainerManager:
    """
    Manages Docker containers for kernel execution.

    Responsibilities:
    - Create, stop, restart kernel containers
    - Apply resource limits (CPU, memory, PIDs)
    - Handle container lifecycle events
    """

    def __init__(self) -> None:
        self._settings = get_common_settings()
        self._client = docker.from_env()
        self._containers: dict[str, Container] = {}

    async def create_kernel_container(
        self,
        kernel_id: str,
        name: str = "python3",
    ) -> dict[str, Any]:
        """
        Create a new kernel container.

        Returns:
            Connection info for the kernel.
        """
        kernel_config = self._settings.kernel

        container_config = {
            "image": kernel_config.image,
            "name": f"jupyter-kernel-{kernel_id}",
            "detach": True,
            "remove": True,
            # Resource limits
            "cpu_period": 100000,
            "cpu_quota": int(kernel_config.resources.cpu_limit * 100000),
            "mem_limit": kernel_config.resources.memory_limit,
            "pids_limit": kernel_config.resources.pids_limit,
            # Environment
            "environment": {
                "KERNEL_ID": kernel_id,
            },
            # Networking - expose ZMQ ports
            "ports": {
                "5555/tcp": None,
                "5556/tcp": None,
                "5557/tcp": None,
                "5558/tcp": None,
                "5559/tcp": None,
            },
        }

        try:
            container = self._client.containers.run(**container_config)
            self._containers[kernel_id] = container

            container.reload()
            connection_info = self._get_connection_info(container)

            logger.info(f"Created container for kernel {kernel_id}, connection_info: {connection_info}")
            return connection_info

        except Exception as e:
            logger.error(f"Failed to create kernel container: {e}")
            raise

    async def stop_kernel_container(self, kernel_id: str) -> bool:
        """Stop and remove a kernel container."""
        container = self._containers.get(kernel_id)
        if container is None:
            return False

        try:
            container.stop(timeout=5)
            del self._containers[kernel_id]
            logger.info(f"Stopped container for kernel {kernel_id}")
            return True
        except Exception as e:
            logger.error(f"Failed to stop kernel container {kernel_id}: {e}")
            return False

    async def restart_kernel_container(self, kernel_id: str) -> dict[str, Any]:
        """Restart a kernel container."""
        container = self._containers.get(kernel_id)
        if container is None:
            raise ValueError(f"Kernel {kernel_id} not found")

        try:
            container.restart(timeout=5)
            container.reload()
            connection_info = self._get_connection_info(container)
            logger.info(f"Restarted container for kernel {kernel_id}")
            return connection_info
        except Exception as e:
            logger.error(f"Failed to restart kernel container {kernel_id}: {e}")
            raise

    async def interrupt_kernel_container(self, kernel_id: str) -> bool:
        """Send interrupt signal (SIGINT) to kernel container."""
        container = self._containers.get(kernel_id)
        if container is None:
            return False

        try:
            container.kill(signal="SIGINT")
            logger.info(f"Sent interrupt to kernel {kernel_id}")
            return True
        except Exception as e:
            logger.error(f"Failed to interrupt kernel {kernel_id}: {e}")
            return False

    def _get_connection_info(self, container: Container) -> dict[str, Any]:
        """Extract connection info from container port mappings."""
        ports = container.ports or {}

        def get_port(internal: str) -> int | None:
            mapping = ports.get(internal)
            if mapping and len(mapping) > 0:
                return int(mapping[0]["HostPort"])
            return None

        # When running in Docker, kernel containers expose ports to the host.
        # Worker connects via host.docker.internal to reach those ports.
        # This is needed because Worker runs in a container and kernel ports
        # are mapped to the Docker host (accessed via DOCKER_HOST).
        import os
        docker_host = os.environ.get("DOCKER_HOST", "")
        if "host.docker.internal" in docker_host or docker_host.startswith("tcp://"):
            # Running in container, need to use host.docker.internal
            ip = "host.docker.internal"
        else:
            # Running locally with local Docker socket
            ip = "127.0.0.1"

        return {
            "shell_port": get_port("5555/tcp"),
            "iopub_port": get_port("5556/tcp"),
            "stdin_port": get_port("5557/tcp"),
            "control_port": get_port("5558/tcp"),
            "hb_port": get_port("5559/tcp"),
            "ip": ip,
            "transport": "tcp",
        }

    async def cleanup(self) -> None:
        """Cleanup all containers on shutdown."""
        for kernel_id in list(self._containers.keys()):
            await self.stop_kernel_container(kernel_id)


# Global instance
_container_manager: ContainerManager | None = None


async def get_container_manager() -> ContainerManager:
    """Get or create ContainerManager instance."""
    global _container_manager
    if _container_manager is None:
        _container_manager = ContainerManager()
    return _container_manager


async def shutdown_container_manager() -> None:
    """Shutdown ContainerManager."""
    global _container_manager
    if _container_manager is not None:
        await _container_manager.cleanup()
        _container_manager = None
