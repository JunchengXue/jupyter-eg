"""Gateway FastAPI application entry point."""

import logging
from contextlib import asynccontextmanager
from typing import AsyncGenerator

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from common.db.database import close_db, init_db
from common.redis_client import close_redis_client, get_redis_client
from gateway.api import register_routes
from gateway.config import get_gateway_settings
from gateway.services.kernel_service import shutdown_kernel_service

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """Application lifespan manager."""
    settings = get_gateway_settings()
    logger.info(f"Starting Gateway in {settings.environment} mode")

    # Initialize database
    await init_db()
    logger.info("Database initialized")

    # Initialize Redis
    await get_redis_client()
    logger.info("Redis connected")

    yield

    # Shutdown
    logger.info("Shutting down Gateway")
    await shutdown_kernel_service()
    await close_redis_client()
    await close_db()
    logger.info("Shutdown complete")


def create_app() -> FastAPI:
    """Create and configure FastAPI application."""
    settings = get_gateway_settings()

    app = FastAPI(
        title="Jupyter Execution Gateway",
        description="API Gateway for Jupyter kernel execution platform",
        version="0.1.0",
        lifespan=lifespan,
        debug=settings.server.debug,
    )

    # Note: For WebSocket, CORS middleware doesn't apply the same way
    # allow_credentials=True with allow_origins=["*"] can cause issues
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=False,  # Changed to False to allow wildcard origins
        allow_methods=["*"],
        allow_headers=["*"],
    )

    register_routes(app)

    return app


app = create_app()


def main() -> None:
    """Entry point for console script."""
    import uvicorn

    settings = get_gateway_settings()
    uvicorn.run(
        "gateway.main:app",
        host=settings.server.host,
        port=settings.server.port,
        reload=settings.environment == "development",
    )


if __name__ == "__main__":
    main()
