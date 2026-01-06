"""Pydantic schemas for API request/response and task messages."""

from datetime import datetime
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


class KernelStatus(str, Enum):
    """Kernel status enum."""

    STARTING = "starting"
    IDLE = "idle"
    BUSY = "busy"
    DEAD = "dead"


# --- Request Schemas ---


class KernelCreateRequest(BaseModel):
    """Request schema for creating a kernel."""

    name: str = Field(default="python3", description="Kernel name/type")


# --- Response Schemas ---


class KernelResponse(BaseModel):
    """Response schema for kernel information."""

    id: str = Field(..., description="Kernel ID")
    name: str = Field(..., description="Kernel name/type")
    status: KernelStatus = Field(..., description="Current kernel status")
    execution_count: int = Field(..., description="Number of executions")
    last_activity: datetime = Field(..., description="Last activity timestamp")

    model_config = {"from_attributes": True}


class KernelListResponse(BaseModel):
    """Response schema for listing kernels."""

    kernels: list[KernelResponse] = Field(default_factory=list)


class KernelSpecDetail(BaseModel):
    """Kernel spec detail - the 'spec' field in Jupyter format."""

    argv: list[str] = []
    display_name: str
    language: str
    interrupt_mode: str = "signal"
    metadata: dict[str, Any] = {}


class KernelSpecResponse(BaseModel):
    """Response schema for a single kernel spec - Jupyter Server compatible."""

    name: str
    spec: KernelSpecDetail
    resources: dict[str, str] = {}


class KernelSpecsResponse(BaseModel):
    """Response schema for listing kernel specs."""

    default: str = "python3"
    kernelspecs: dict[str, KernelSpecResponse]


class ApiInfoResponse(BaseModel):
    """Response schema for API info - matches Jupyter Server format."""

    version: str = "2.0.0"


class SessionResponse(BaseModel):
    """Response schema for a session - matches Jupyter Server format."""

    id: str
    path: str
    name: str
    type: str = "notebook"
    kernel: dict[str, Any]


class ContentsResponse(BaseModel):
    """Response schema for contents API - matches Jupyter Server format."""

    name: str
    path: str
    type: str  # "directory", "file", "notebook"
    writable: bool = True
    created: str
    last_modified: str
    mimetype: str | None = None
    content: Any | None = None
    format: str | None = None  # "text", "base64", "json", or None
    size: int | None = None


class ErrorResponse(BaseModel):
    """Error response schema."""

    detail: str
    code: str | None = None


# --- Task Message Schemas (for Gateway <-> Worker communication) ---


class TaskType(str, Enum):
    """Task types for worker."""

    CREATE_KERNEL = "create_kernel"
    SHUTDOWN_KERNEL = "shutdown_kernel"
    RESTART_KERNEL = "restart_kernel"
    INTERRUPT_KERNEL = "interrupt_kernel"
    EXECUTE = "execute"


class TaskMessage(BaseModel):
    """Message schema for task queue."""

    task_id: str = Field(..., description="Unique task ID")
    task_type: TaskType = Field(..., description="Type of task")
    kernel_id: str = Field(..., description="Target kernel ID")
    payload: dict[str, Any] = Field(default_factory=dict, description="Task payload")
    created_at: datetime = Field(default_factory=datetime.utcnow)


class TaskResult(BaseModel):
    """Result schema for completed tasks."""

    task_id: str
    kernel_id: str
    success: bool
    result: dict[str, Any] = Field(default_factory=dict)
    error: str | None = None
