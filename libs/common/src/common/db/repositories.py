"""Data access layer for kernel operations."""

from datetime import datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from common.models.kernel import Kernel, KernelStatus


class KernelRepository:
    """Repository for kernel database operations."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create(
        self,
        kernel_id: str,
        name: str,
        container_id: str | None = None,
        connection_info: str | None = None,
    ) -> Kernel:
        """Create a new kernel record."""
        kernel = Kernel(
            id=kernel_id,
            name=name,
            status=KernelStatus.STARTING.value,
            container_id=container_id,
            connection_info=connection_info,
        )
        self._session.add(kernel)
        await self._session.flush()
        return kernel

    async def get_by_id(self, kernel_id: str) -> Kernel | None:
        """Get kernel by ID."""
        result = await self._session.execute(
            select(Kernel).where(Kernel.id == kernel_id)
        )
        return result.scalar_one_or_none()

    async def list_all(self) -> list[Kernel]:
        """List all kernels."""
        result = await self._session.execute(
            select(Kernel).order_by(Kernel.created_at.desc())
        )
        return list(result.scalars().all())

    async def list_active(self) -> list[Kernel]:
        """List all active (non-dead) kernels."""
        result = await self._session.execute(
            select(Kernel)
            .where(Kernel.status != KernelStatus.DEAD.value)
            .order_by(Kernel.created_at.desc())
        )
        return list(result.scalars().all())

    async def update_status(self, kernel_id: str, status: KernelStatus) -> bool:
        """Update kernel status."""
        kernel = await self.get_by_id(kernel_id)
        if kernel is None:
            return False
        kernel.status = status.value
        await self._session.flush()
        return True

    async def update_activity(self, kernel_id: str) -> bool:
        """Update kernel last activity timestamp."""
        kernel = await self.get_by_id(kernel_id)
        if kernel is None:
            return False
        kernel.last_activity = datetime.utcnow()
        await self._session.flush()
        return True

    async def increment_execution_count(self, kernel_id: str) -> int:
        """Increment execution count and return new value."""
        kernel = await self.get_by_id(kernel_id)
        if kernel is None:
            return 0
        kernel.execution_count += 1
        await self._session.flush()
        return kernel.execution_count

    async def delete(self, kernel_id: str) -> bool:
        """Delete kernel record."""
        kernel = await self.get_by_id(kernel_id)
        if kernel is None:
            return False
        await self._session.delete(kernel)
        await self._session.flush()
        return True

    async def get_idle_kernels(self, idle_since: datetime) -> list[Kernel]:
        """Get kernels that have been idle since the given time."""
        result = await self._session.execute(
            select(Kernel)
            .where(Kernel.status != KernelStatus.DEAD.value)
            .where(Kernel.last_activity < idle_since)
        )
        return list(result.scalars().all())
