"""Contents REST API endpoints - Jupyter Server compatible.

This is a minimal implementation to satisfy VSCode Jupyter plugin requirements.
It provides a virtual file system view rather than actual file operations.
"""

from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, HTTPException, Query, status

from common.models.schemas import ContentsResponse

router = APIRouter(prefix="/api/contents", tags=["contents"])


def _get_current_timestamp() -> str:
    """Get current timestamp in ISO format."""
    return datetime.now(timezone.utc).isoformat()


@router.get("", response_model=ContentsResponse)
async def get_root_contents(
    content: int = Query(default=1, description="Include content"),
) -> ContentsResponse:
    """Get root directory contents."""
    return ContentsResponse(
        name="",
        path="",
        type="directory",
        writable=True,
        created=_get_current_timestamp(),
        last_modified=_get_current_timestamp(),
        content=[] if content else None,
        format="json" if content else None,
    )


@router.get("/{path:path}", response_model=ContentsResponse)
async def get_contents(
    path: str,
    content: int = Query(default=1, description="Include content"),
    type: str | None = Query(default=None, description="Content type filter"),
    format: str | None = Query(default=None, description="Content format"),
) -> ContentsResponse:
    """Get contents at path.

    This is a minimal implementation that returns empty directory listings
    or basic file metadata. Real file operations are not supported.
    """
    # Normalize path
    path = path.strip("/")

    # For notebook files, return a basic notebook structure
    if path.endswith(".ipynb"):
        name = path.split("/")[-1]
        return ContentsResponse(
            name=name,
            path=path,
            type="notebook",
            writable=True,
            created=_get_current_timestamp(),
            last_modified=_get_current_timestamp(),
            mimetype="application/x-ipynb+json",
            content={
                "cells": [],
                "metadata": {
                    "kernelspec": {
                        "display_name": "Python 3",
                        "language": "python",
                        "name": "python3",
                    },
                    "language_info": {
                        "name": "python",
                        "version": "3.13",
                    },
                },
                "nbformat": 4,
                "nbformat_minor": 5,
            } if content else None,
            format="json" if content else None,
        )

    # For directories, return empty listing
    name = path.split("/")[-1] if path else ""
    return ContentsResponse(
        name=name,
        path=path,
        type="directory",
        writable=True,
        created=_get_current_timestamp(),
        last_modified=_get_current_timestamp(),
        content=[] if content else None,
        format="json" if content else None,
    )


@router.put("/{path:path}", response_model=ContentsResponse)
async def save_contents(
    path: str,
    body: dict[str, Any],
) -> ContentsResponse:
    """Save/update contents at path.

    This is a no-op implementation that acknowledges the save
    but doesn't actually persist anything.
    """
    path = path.strip("/")
    name = path.split("/")[-1] if path else ""
    content_type = body.get("type", "file")

    return ContentsResponse(
        name=name,
        path=path,
        type=content_type,
        writable=True,
        created=_get_current_timestamp(),
        last_modified=_get_current_timestamp(),
        mimetype=body.get("mimetype"),
        format=body.get("format"),
    )


@router.post("/{path:path}", response_model=ContentsResponse, status_code=status.HTTP_201_CREATED)
async def create_contents(
    path: str,
    body: dict[str, Any] | None = None,
) -> ContentsResponse:
    """Create new file/directory at path."""
    path = path.strip("/")
    name = path.split("/")[-1] if path else "Untitled"

    if body is None:
        body = {}

    content_type = body.get("type", "notebook")

    if content_type == "notebook":
        return ContentsResponse(
            name=name if name.endswith(".ipynb") else f"{name}.ipynb",
            path=path if path.endswith(".ipynb") else f"{path}.ipynb",
            type="notebook",
            writable=True,
            created=_get_current_timestamp(),
            last_modified=_get_current_timestamp(),
            mimetype="application/x-ipynb+json",
            format="json",
        )

    return ContentsResponse(
        name=name,
        path=path,
        type=content_type,
        writable=True,
        created=_get_current_timestamp(),
        last_modified=_get_current_timestamp(),
    )


@router.delete("/{path:path}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_contents(path: str) -> None:
    """Delete contents at path (no-op)."""
    pass


@router.patch("/{path:path}", response_model=ContentsResponse)
async def rename_contents(
    path: str,
    body: dict[str, Any],
) -> ContentsResponse:
    """Rename/move contents."""
    new_path = body.get("path", path)
    new_path = new_path.strip("/")
    name = new_path.split("/")[-1] if new_path else ""

    return ContentsResponse(
        name=name,
        path=new_path,
        type="file",
        writable=True,
        created=_get_current_timestamp(),
        last_modified=_get_current_timestamp(),
    )
