"""API route registration."""

from fastapi import APIRouter, FastAPI

from common.models.schemas import ApiInfoResponse
from gateway.api.contents import router as contents_router
from gateway.api.kernels import kernelspecs_router, router as kernels_router
from gateway.api.sessions import router as sessions_router
from gateway.api.websocket import router as websocket_router


def register_routes(app: FastAPI) -> None:
    """Register all API routes."""
    # API info endpoint - Jupyter Server compatible format
    api_router = APIRouter(tags=["api"])

    @api_router.get("/")
    async def root() -> dict:
        """Root endpoint - required by VSCode Jupyter plugin."""
        return {"status": "ok", "version": "2.0.0"}

    @api_router.get("/api", response_model=ApiInfoResponse)
    async def api_info() -> ApiInfoResponse:
        """Get API version information (Jupyter Server compatible)."""
        return ApiInfoResponse(version="2.0.0")

    # Register all routers
    app.include_router(api_router)
    app.include_router(kernels_router)
    app.include_router(kernelspecs_router)
    app.include_router(sessions_router)
    app.include_router(contents_router)
    app.include_router(websocket_router)
