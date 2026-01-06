"""Kernel REST API endpoints."""

from fastapi import APIRouter, Depends, HTTPException, status

from common.models.schemas import (
    KernelCreateRequest,
    KernelResponse,
    KernelSpecDetail,
    KernelSpecResponse,
    KernelSpecsResponse,
)
from gateway.services.kernel_service import KernelService, get_kernel_service

router = APIRouter(prefix="/api/kernels", tags=["kernels"])


@router.get("", response_model=list[KernelResponse])
async def list_kernels(
    kernel_service: KernelService = Depends(get_kernel_service),
) -> list[KernelResponse]:
    """List all running kernels."""
    return await kernel_service.list_kernels()


@router.post("", response_model=KernelResponse, status_code=status.HTTP_201_CREATED)
async def create_kernel(
    request: KernelCreateRequest,
    kernel_service: KernelService = Depends(get_kernel_service),
) -> KernelResponse:
    """Create a new kernel."""
    return await kernel_service.create_kernel(name=request.name)


@router.get("/{kernel_id}", response_model=KernelResponse)
async def get_kernel(
    kernel_id: str,
    kernel_service: KernelService = Depends(get_kernel_service),
) -> KernelResponse:
    """Get kernel information by ID."""
    kernel = await kernel_service.get_kernel(kernel_id)
    if kernel is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Kernel {kernel_id} not found",
        )
    return kernel


@router.delete("/{kernel_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_kernel(
    kernel_id: str,
    kernel_service: KernelService = Depends(get_kernel_service),
) -> None:
    """Shutdown and delete a kernel."""
    success = await kernel_service.shutdown_kernel(kernel_id)
    if not success:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Kernel {kernel_id} not found",
        )


@router.post("/{kernel_id}/restart", response_model=KernelResponse)
async def restart_kernel(
    kernel_id: str,
    kernel_service: KernelService = Depends(get_kernel_service),
) -> KernelResponse:
    """Restart a kernel."""
    kernel = await kernel_service.restart_kernel(kernel_id)
    if kernel is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Kernel {kernel_id} not found",
        )
    return kernel


@router.post("/{kernel_id}/interrupt", status_code=status.HTTP_204_NO_CONTENT)
async def interrupt_kernel(
    kernel_id: str,
    kernel_service: KernelService = Depends(get_kernel_service),
) -> None:
    """Interrupt a running kernel."""
    success = await kernel_service.interrupt_kernel(kernel_id)
    if not success:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Kernel {kernel_id} not found",
        )


# Kernelspecs endpoint
kernelspecs_router = APIRouter(prefix="/api/kernelspecs", tags=["kernelspecs"])


@kernelspecs_router.get("", response_model=KernelSpecsResponse)
async def list_kernelspecs() -> KernelSpecsResponse:
    """List available kernel specifications - Jupyter Server compatible format."""
    return KernelSpecsResponse(
        default="python3",
        kernelspecs={
            "python3": KernelSpecResponse(
                name="python3",
                spec=KernelSpecDetail(
                    argv=["python", "-m", "ipykernel_launcher", "-f", "{connection_file}"],
                    display_name="Python 3",
                    language="python",
                    interrupt_mode="signal",
                    metadata={},
                ),
                resources={},
            )
        },
    )
