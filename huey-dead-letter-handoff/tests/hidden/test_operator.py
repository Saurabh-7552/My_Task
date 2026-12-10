"""Inspect, requeue and discard (Theo), plus the INC-31 poison guard."""

import datetime
import time

import pytest

from huey import exceptions

from conftest import ALL, CORE, PERSISTENT
from support import Boom, drain, ids, later, only_letter, run_due, settle, step


def failing(huey, healthy=None, calls=None, **options):
    """A task that fails until ``healthy`` is non-empty."""
    healthy = [] if healthy is None else healthy
    calls = [] if calls is None else calls

    @huey.task(**options)
    def work(value=None):
        calls.append(value)
        if not healthy:
            raise Boom("work %s" % value)
        return value

    return work, healthy, calls


@pytest.mark.req("THEO-1", "API-9")
@pytest.mark.parametrize("kind", ALL)
def test_requeue_runs_under_the_same_id(make, kind):
    huey = make(kind)
    work, healthy, calls = failing(huey)
    original = work(41)
    drain(huey)
    healthy.append(1)
    handle = huey.requeue_dead_letter(original.id)
    assert handle.id == original.id
    assert huey.dead_letter_count() == 0
    assert huey.pending_count() == 1
    drain(huey)
    assert handle.get() == 41
    assert calls == [41, 41]


@pytest.mark.req("API-9")
@pytest.mark.parametrize("kind", CORE)
def test_unknown_id(make, kind):
    huey = make(kind)
    assert huey.requeue_dead_letter("nope") is None
    assert huey.discard_dead_letter("nope") is False
    assert huey.get_dead_letter("nope") is None
    assert huey.pending_count() == 0


@pytest.mark.req("API-9")
def test_requeue_returns_true_without_result_storage(make):
    huey = make(results=False)
    work, healthy, calls = failing(huey)
    work(1)
    drain(huey)
    assert huey.requeue_dead_letter(ids(huey)[0]) is True


@pytest.mark.req("THEO-1")
def test_requeue_drops_the_eta(make):
    huey = make("sqlite")
    work, healthy, calls = failing(huey)
    work.schedule((1,), delay=100)
    drain(huey)  # not due yet: moves to the schedule
    run_due(huey, later(200))
    task_id = ids(huey)[0]
    huey.requeue_dead_letter(task_id)
    assert huey.scheduled_count() == 0
    assert huey.pending_count() == 1
    healthy.append(1)
    drain(huey)
    assert len(calls) == 2


@pytest.mark.req("THEO-1")
@pytest.mark.parametrize("kind", ["memory", "sqlite", "file", "redis_priority"])
def test_requeue_keeps_priority(make, kind):
    huey = make(kind)
    work, healthy, calls = failing(huey, priority=1)
    result = work.s("urgent", priority=50)
    huey.enqueue(result)
    drain(huey)
    healthy.append(1)
    del calls[:]
    work("routine")
    huey.requeue_dead_letter(result.id)
    drain(huey)
    assert calls == ["urgent", "routine"]


@pytest.mark.req("THEO-1")
def test_requeue_keeps_timeout_and_backoff(make):
    huey = make()
    work, healthy, calls = failing(huey)
    task = work.s(1, timeout=45, retry_backoff=3)
    huey.enqueue(task)
    drain(huey)
    huey.requeue_dead_letter(task.id)
    queued = huey.pending()[0]
    assert queued.timeout == 45
    assert queued.retry_backoff == 3


@pytest.mark.req("THEO-2")
@pytest.mark.parametrize("kind", ["memory", "sqlite", "redis"])
def test_requeue_restores_the_budget_it_was_enqueued_with(make, kind):
    huey = make(kind)
    work, healthy, calls = failing(huey, retries=1)
    task = work.s(1, retries=3)
    huey.enqueue(task)
    drain(huey)
    assert len(calls) == 4
    del calls[:]
    huey.requeue_dead_letter(task.id)
    drain(huey)
    assert len(calls) == 4
    assert only_letter(huey).deaths == 2


@pytest.mark.req("THEO-2")
def test_requeue_restores_delay_inflated_by_backoff(make):
    huey = make("sqlite")
    work, healthy, calls = failing(huey, retries=2, retry_delay=10, retry_backoff=3)
    result = work(1)
    settle(huey)
    assert len(calls) == 3
    huey.requeue_dead_letter(result.id)
    queued = huey.pending()[0]
    assert queued.retry_delay == 10
    assert queued.retries == 2


@pytest.mark.req("THEO-2")
@pytest.mark.parametrize("override", [0, 2])
def test_requeue_retries_override(make, override):
    huey = make()
    work, healthy, calls = failing(huey, retries=4)
    result = work(1)
    drain(huey)
    del calls[:]
    huey.requeue_dead_letter(result.id, retries=override)
    drain(huey)
    assert len(calls) == override + 1


@pytest.mark.req("THEO-3")
def test_relative_expiry_restarts_at_requeue(make):
    huey = make("sqlite")
    work, healthy, calls = failing(huey, expires=datetime.timedelta(seconds=1))
    result = work(5)
    drain(huey)
    time.sleep(1.2)
    healthy.append(1)
    handle = huey.requeue_dead_letter(result.id)
    drain(huey)
    assert handle.get() == 5


@pytest.mark.req("THEO-3", "API-9")
def test_passed_absolute_deadline_blocks_requeue(make):
    huey = make("sqlite")
    work, healthy, calls = failing(huey)
    deadline = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=1)
    result = work.s(1, expires=deadline)
    huey.enqueue(result)
    drain(huey)
    assert huey.dead_letter_count() == 1
    time.sleep(1.2)
    with pytest.raises(exceptions.DeadLetterExpired):
        huey.requeue_dead_letter(result.id)
    assert ids(huey) == [result.id]
    assert huey.pending_count() == 0


@pytest.mark.req("THEO-3")
def test_future_absolute_deadline_is_kept(make):
    huey = make()
    work, healthy, calls = failing(huey)
    deadline = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=1)
    task = work.s(1, expires=deadline)
    huey.enqueue(task)
    drain(huey)
    huey.requeue_dead_letter(task.id)
    queued = huey.pending()[0]
    assert queued.expires_resolved == deadline.replace(tzinfo=None)


@pytest.mark.req("THEO-4")
@pytest.mark.parametrize("kind", ["memory", "sqlite", "redis_expire"])
def test_requeue_clears_an_id_revocation(make, kind):
    huey = make(kind)
    work, healthy, calls = failing(huey)
    result = work(1)
    drain(huey)
    huey.revoke_by_id(result.id)
    healthy.append(1)
    huey.requeue_dead_letter(result.id)
    drain(huey)
    assert len(calls) == 2


@pytest.mark.req("THEO-4")
def test_task_type_revocation_still_applies(make):
    huey = make()
    work, healthy, calls = failing(huey)
    result = work(1)
    drain(huey)
    work.revoke()
    healthy.append(1)
    huey.requeue_dead_letter(result.id)
    drain(huey)
    assert len(calls) == 1
    assert work.is_revoked()


@pytest.mark.req("THEO-5", "API-9")
@pytest.mark.parametrize("kind", PERSISTENT)
def test_entries_for_removed_tasks(make, kind):
    before = make(kind, name="deploys")
    work, healthy, calls = failing(before)
    result = work(1)
    drain(before)

    after = make(kind, name="deploys")  # the task is not registered here
    letter = only_letter(after)
    assert letter.task is None
    assert letter.name.endswith(".work")
    assert letter.reason == "error"
    with pytest.raises(exceptions.DeadLetterUnknownTask):
        after.requeue_dead_letter(result.id)
    assert after.dead_letter_count() == 1
    assert after.pending_count() == 0
    assert after.requeue_dead_letters() == 0
    assert after.discard_dead_letter(result.id) is True
    assert after.dead_letter_count() == 0


@pytest.mark.req("THEO-6", "INES-4")
@pytest.mark.parametrize("kind", CORE)
def test_bulk_requeue_is_oldest_first(make, kind):
    huey = make(kind)
    work, healthy, calls = failing(huey)
    for value in ("a", "b", "c"):
        work(value)
        drain(huey)
    healthy.append(1)
    del calls[:]
    assert huey.requeue_dead_letters() == 3
    drain(huey)
    assert calls == ["a", "b", "c"]
    assert huey.dead_letter_count() == 0


@pytest.mark.req("THEO-6")
def test_bulk_requeue_filters_by_task(make):
    huey = make("sqlite")

    @huey.task()
    def alpha():
        raise Boom()

    @huey.task()
    def beta():
        raise Boom()

    alpha()
    kept = beta()
    alpha()
    drain(huey)
    assert huey.requeue_dead_letters(task=alpha) == 2
    assert ids(huey) == [kept.id]
    assert [task.name for task in huey.pending()] == ["alpha", "alpha"]


@pytest.mark.req("THEO-6")
def test_bulk_requeue_limit(make):
    huey = make()
    work, healthy, calls = failing(huey)
    results = [work(i) for i in range(4)]
    drain(huey)
    assert huey.requeue_dead_letters(limit=3) == 3
    assert ids(huey) == [results[3].id]


@pytest.mark.req("THEO-6", "THEO-3")
def test_bulk_limit_counts_only_requeued_tasks(make):
    huey = make()
    work, healthy, calls = failing(huey)
    deadline = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=1)
    stale = work.s("stale", expires=deadline)
    huey.enqueue(stale)
    drain(huey)
    second = work("fresh")
    third = work("other")
    drain(huey)
    time.sleep(1.2)
    assert huey.requeue_dead_letters(limit=1) == 1
    assert ids(huey) == [stale.id, third.id]
    assert [task.id for task in huey.pending()] == [second.id]


@pytest.mark.req("THEO-6")
def test_bulk_requeue_of_nothing(make):
    assert make().requeue_dead_letters() == 0


@pytest.mark.req("THEO-6", "THEO-7", "PRIYA-7")
def test_bulk_requeue_terminates_when_tasks_die_again_at_once(make):
    huey = make(immediate=True)
    work, healthy, calls = failing(huey)
    work(1)
    work(2)
    assert huey.requeue_dead_letters() == 2
    assert len(calls) == 4
    assert [letter.deaths for letter in huey.dead_letters()] == [2, 2]


@pytest.mark.req("THEO-7")
@pytest.mark.parametrize("kind", CORE)
def test_deaths_accumulate_across_requeues(make, kind):
    huey = make(kind)
    work, healthy, calls = failing(huey)
    result = work(1)
    drain(huey)
    for expected in (1, 2, 3):
        assert huey.get_dead_letter(result.id).deaths == expected
        if expected < 3:
            huey.requeue_dead_letter(result.id)
            drain(huey)


@pytest.mark.req("API-9")
@pytest.mark.parametrize("kind", CORE)
def test_reading_does_not_remove(make, kind):
    huey = make(kind)
    work, healthy, calls = failing(huey)
    results = [work(i) for i in range(3)]
    drain(huey)
    wanted = [r.id for r in results]
    assert ids(huey) == wanted
    assert huey.get_dead_letter(wanted[1]).id == wanted[1]
    assert [letter.id for letter in huey.dead_letters(limit=2)] == wanted[:2]
    assert huey.dead_letter_count() == 3


@pytest.mark.req("API-9", "INES-5")
@pytest.mark.parametrize("kind", CORE)
def test_discard_and_flush(make, kind):
    huey = make(kind)
    work, healthy, calls = failing(huey)
    results = [work(i) for i in range(3)]
    drain(huey)
    assert huey.discard_dead_letter(results[0].id) is True
    assert huey.discard_dead_letter(results[0].id) is False
    assert huey.dead_letter_count() == 2
    assert huey.pending_count() == 0
    huey.flush_dead_letters()
    assert huey.dead_letter_count() == 0
    assert huey.requeue_dead_letter(results[1].id) is None


def poisoned(huey, deaths=3):
    work, healthy, calls = failing(huey)
    result = work("poison")
    drain(huey)
    for _ in range(deaths - 1):
        huey.requeue_dead_letter(result.id)
        drain(huey)
    del calls[:]
    return work, healthy, calls, result.id


@pytest.mark.req("UPD-1")
@pytest.mark.parametrize("kind", ["memory", "sqlite", "redis"])
def test_poison_guard_blocks_requeue(make, kind):
    huey = make(kind)
    work, healthy, calls, task_id = poisoned(huey)
    with pytest.raises(exceptions.DeadLetterPoisoned):
        huey.requeue_dead_letter(task_id)
    assert issubclass(exceptions.DeadLetterPoisoned, exceptions.DeadLetterError)
    assert ids(huey) == [task_id]
    assert huey.pending_count() == 0


@pytest.mark.req("UPD-1")
def test_force_overrides_the_poison_guard(make):
    huey = make()
    work, healthy, calls, task_id = poisoned(huey)
    healthy.append(1)
    assert huey.requeue_dead_letter(task_id, force=True).id == task_id
    drain(huey)
    assert calls == ["poison"]


@pytest.mark.req("UPD-1")
@pytest.mark.parametrize("limit", [1, 2])
def test_poison_limit_is_configurable(make, limit):
    huey = make(dead_letter_max_deaths=limit)
    work, healthy, calls, task_id = poisoned(huey, deaths=limit)
    with pytest.raises(exceptions.DeadLetterPoisoned):
        huey.requeue_dead_letter(task_id)


@pytest.mark.req("UPD-1")
def test_poison_guard_can_be_disabled(make):
    huey = make(dead_letter_max_deaths=None)
    work, healthy, calls, task_id = poisoned(huey, deaths=6)
    assert huey.requeue_dead_letter(task_id) is not None


@pytest.mark.req("UPD-1", "THEO-6")
def test_bulk_requeue_skips_poisoned_entries(make):
    huey = make("sqlite")
    work, healthy, calls, task_id = poisoned(huey)
    fresh = work("fresh")
    drain(huey)
    assert huey.requeue_dead_letters() == 1
    assert ids(huey) == [task_id]
    assert [task.id for task in huey.pending()] == [fresh.id]
    assert huey.discard_dead_letter(task_id) is True


@pytest.mark.req("API-9")
def test_exception_hierarchy():
    assert issubclass(exceptions.DeadLetterError, exceptions.HueyException)
    assert issubclass(exceptions.DeadLetterExpired, exceptions.DeadLetterError)
    assert issubclass(exceptions.DeadLetterUnknownTask, exceptions.DeadLetterError)
