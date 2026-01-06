"""Database module.

To avoid circular imports, import directly from submodules:
    from common.db.database import Base, get_session, init_db, close_db
    from common.db.repositories import KernelRepository
"""

__all__: list[str] = []
