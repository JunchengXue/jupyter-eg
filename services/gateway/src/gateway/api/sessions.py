"""Sessions REST API endpoints - Jupyter Server compatible."""

import logging
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, Request, status

from common.models.schemas import SessionResponse
from gateway.services.kernel_service import KernelService, get_kernel_service

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/sessions", tags=["sessions"])

# In-memory session storage (maps session_id -> session_data)
_sessions: dict[str, dict[str, Any]] = {}


def _kernel_to_session_kernel(kernel: Any) -> dict[str, Any]:
    """Convert kernel response to session kernel format."""
    return {
        "id": kernel.id,
        "name": kernel.name,
        "last_activity": kernel.last_activity.isoformat() if kernel.last_activity else datetime.now(timezone.utc).isoformat(),
        "execution_state": kernel.status.value,
        "connections": 1,
    }


@router.get("", response_model=list[SessionResponse])
async def list_sessions(
    kernel_service: KernelService = Depends(get_kernel_service),
) -> list[SessionResponse]:
    """List all active sessions."""
    sessions = []
    kernels = await kernel_service.list_kernels()

    # Build sessions from existing kernels
    kernel_ids = {k.id for k in kernels}

    # Clean up sessions for dead kernels
    dead_sessions = [sid for sid, s in _sessions.items() if s["kernel"]["id"] not in kernel_ids]
    for sid in dead_sessions:
        del _sessions[sid]

    # Return existing sessions
    for session_id, session_data in _sessions.items():
        # Find the kernel to get current state
        kernel = next((k for k in kernels if k.id == session_data["kernel"]["id"]), None)
        if kernel:
            session_data["kernel"] = _kernel_to_session_kernel(kernel)
            sessions.append(SessionResponse(**session_data))

    return sessions


@router.post("", response_model=SessionResponse, status_code=status.HTTP_201_CREATED)
async def create_session(
    request: Request,
    kernel_service: KernelService = Depends(get_kernel_service),
) -> SessionResponse:
    """Create a new session with a kernel."""
    # Parse request body, handle empty body
    try:
        body = await request.json()
    except Exception:
        body = {}

    logger.info(f"Create session request: {body}")

    path = body.get("path", "")
    name = body.get("name", path.split("/")[-1] if path else "Untitled")
    session_type = body.get("type", "notebook")
    kernel_spec = body.get("kernel", {})
    kernel_name = kernel_spec.get("name", "python3") if isinstance(kernel_spec, dict) else "python3"

    # Check if session already exists for this path
    for session_id, session_data in _sessions.items():
        if session_data["path"] == path:
            # Return existing session
            kernel = await kernel_service.get_kernel(session_data["kernel"]["id"])
            if kernel:
                session_data["kernel"] = _kernel_to_session_kernel(kernel)
                return SessionResponse(**session_data)

    # Create new kernel
    kernel = await kernel_service.create_kernel(name=kernel_name)

    # Create session
    session_id = str(uuid4())
    session_data = {
        "id": session_id,
        "path": path,
        "name": name,
        "type": session_type,
        "kernel": _kernel_to_session_kernel(kernel),
    }
    _sessions[session_id] = session_data

    return SessionResponse(**session_data)


@router.get("/{session_id}", response_model=SessionResponse)
async def get_session(
    session_id: str,
    kernel_service: KernelService = Depends(get_kernel_service),
) -> SessionResponse:
    """Get session by ID."""
    if session_id not in _sessions:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Session {session_id} not found",
        )

    session_data = _sessions[session_id]
    kernel = await kernel_service.get_kernel(session_data["kernel"]["id"])
    if kernel:
        session_data["kernel"] = _kernel_to_session_kernel(kernel)

    return SessionResponse(**session_data)


@router.patch("/{session_id}", response_model=SessionResponse)
async def update_session(
    session_id: str,
    request: Request,
    kernel_service: KernelService = Depends(get_kernel_service),
) -> SessionResponse:
    """Update session (e.g., rename)."""
    # Parse request body
    try:
        body = await request.json()
    except Exception:
        body = {}

    if session_id not in _sessions:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Session {session_id} not found",
        )

    session_data = _sessions[session_id]

    # Update fields
    if "path" in body:
        session_data["path"] = body["path"]
    if "name" in body:
        session_data["name"] = body["name"]

    kernel = await kernel_service.get_kernel(session_data["kernel"]["id"])
    if kernel:
        session_data["kernel"] = _kernel_to_session_kernel(kernel)

    return SessionResponse(**session_data)


@router.delete("/{session_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_session(
    session_id: str,
    kernel_service: KernelService = Depends(get_kernel_service),
) -> None:
    """Delete session and shutdown kernel."""
    if session_id not in _sessions:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Session {session_id} not found",
        )

    session_data = _sessions.pop(session_id)

    # Shutdown the kernel
    kernel_id = session_data["kernel"]["id"]
    await kernel_service.shutdown_kernel(kernel_id)
