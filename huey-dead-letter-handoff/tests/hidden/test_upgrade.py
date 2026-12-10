"""Queues written by the current release must keep working (Ines, REL-2)."""

import os
import shutil

import pytest

from huey import SqliteHuey

import legacy_tasks
from support import settle

FIXTURE = os.environ.get("LEGACY_DB", "/opt/fixtures/legacy.db")


@pytest.fixture
def upgraded(tmp_path):
    path = str(tmp_path / "legacy.db")
    shutil.copy(FIXTURE, path)

    def open_queue(failing=False, **options):
        options.setdefault("dead_letter", True)
        huey = SqliteHuey(legacy_tasks.QUEUE, filename=path, **options)
        calls = []
        legacy_tasks.register(huey, failing=failing, calls=calls)
        return huey, calls

    return open_queue


@pytest.mark.req("INES-3", "REL-2")
@pytest.mark.parametrize("enabled", [True, False])
def test_queued_and_scheduled_messages_run_after_upgrade(upgraded, enabled):
    huey, calls = upgraded(dead_letter=enabled)
    assert (huey.pending_count(), huey.scheduled_count()) == (5, 2)
    settle(huey)
    assert huey.result("L-add") == 5
    assert huey.result("L-later") == 9
    assert huey.result("L-head") == 2
    assert huey.result("L-tail") == 12
    assert huey.result("L-sum") == 10
    assert huey.result("L-once") == "once"
    assert huey.result("L-midway") == "midway"
    assert huey.dead_letter_count() == 0


@pytest.mark.req("INES-3")
@pytest.mark.parametrize("task_id", ["L-once", "L-midway"])
def test_old_message_that_dies_gets_the_declared_budget_on_requeue(upgraded, task_id):
    huey, calls = upgraded(failing=True)
    settle(huey)
    assert huey.get_dead_letter(task_id).reason == "error"
    huey.requeue_dead_letter(task_id)
    queued = huey.pending()[0]
    assert queued.id == task_id
    assert queued.retries == 2
    assert queued.retry_delay == 7


@pytest.mark.req("INES-3")
def test_existing_database_accepts_new_deaths_without_migration(upgraded):
    huey, calls = upgraded(failing=True)
    assert huey.dead_letter_count() == 0
    settle(huey)
    assert sorted(letter.id for letter in huey.dead_letters()) == ["L-midway", "L-once"]
