import uuid

import pytest

from huey import FileHuey
from huey import MemoryHuey
from huey import PriorityRedisHuey
from huey import RedisHuey
from huey import SqliteHuey
from huey.api import Huey
from huey.storage import PriorityRedisExpireStorage
from huey.storage import RedisExpireStorage

CORE = ["memory", "sqlite", "file", "redis"]
PERSISTENT = ["sqlite", "file", "redis"]
ALL = CORE + ["redis_priority", "redis_expire", "redis_priority_expire"]


def pytest_configure(config):
    config.addinivalue_line("markers", "req(*ids): record or reply IDs a test enforces")


@pytest.fixture
def make(tmp_path):
    """Build a Huey of the given backend. Reuse ``name`` to reopen a queue."""
    created = []

    def factory(kind="memory", name=None, **options):
        options.setdefault("dead_letter", True)
        name = name or "q" + uuid.uuid4().hex[:10]
        if kind == "memory":
            huey = MemoryHuey(name, **options)
        elif kind == "sqlite":
            options.setdefault("filename", str(tmp_path / "queue.db"))
            huey = SqliteHuey(name, **options)
        elif kind == "file":
            options.setdefault("path", str(tmp_path / "files"))
            huey = FileHuey(name, **options)
        elif kind == "redis":
            huey = RedisHuey(name, blocking=False, **options)
        elif kind == "redis_priority":
            huey = PriorityRedisHuey(name, blocking=False, **options)
        elif kind == "redis_expire":
            huey = Huey(name, storage_class=RedisExpireStorage, blocking=False, **options)
        elif kind == "redis_priority_expire":
            huey = Huey(name, storage_class=PriorityRedisExpireStorage, blocking=False, **options)
        else:
            raise ValueError(kind)
        created.append(huey)
        return huey

    yield factory
    for huey in created:
        if type(huey.storage).__name__.endswith(("RedisStorage", "ExpireStorage")):
            try:
                huey.storage.conn.flushdb()
            except Exception:
                pass
