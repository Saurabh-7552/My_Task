"""Pipelines, chords, handlers and signals (Marco)."""

import pytest

from huey import chord
from huey import signals as S
from huey.exceptions import CancelExecution
from huey.exceptions import TaskException
from huey.utils import Error

from support import Boom, drain, later, only_letter, run_due, settle, step


@pytest.mark.req("MARCO-1")
def test_entry_is_readable_inside_error_handler_in_immediate_mode(make):
    huey = make(immediate=True)
    seen = []

    @huey.task()
    def on_failure(exc=None):
        seen.append(huey.dead_letter_count())

    @huey.task()
    def explode():
        raise Boom()

    task = explode.s()
    task.error(on_failure.s())
    huey.enqueue(task)
    assert seen == [1]


@pytest.mark.req("MARCO-1")
def test_entry_exists_before_error_handler_is_enqueued(make):
    huey = make("sqlite")
    seen = []

    @huey.task()
    def on_failure(exc=None):
        pass

    @huey.task()
    def explode():
        raise Boom()

    @huey.signal(S.SIGNAL_ENQUEUED)
    def watch(signal, task):
        if task.name == "on_failure":
            seen.append(huey.get_dead_letter(root.id) is not None)

    root = explode.s()
    root.error(on_failure.s())
    huey.enqueue(root)
    drain(huey)
    assert seen == [True]


@pytest.mark.req("MARCO-1", "API-9")
def test_dead_signal_fires_once_with_entry_readable(make):
    huey = make()
    events = []

    @huey.signal(S.SIGNAL_DEAD)
    def on_dead(signal, task):
        events.append((signal, task.id, huey.get_dead_letter(task.id) is not None))

    @huey.task(retries=2)
    def explode():
        raise Boom()

    result = explode()
    drain(huey)
    assert S.SIGNAL_DEAD == "dead"
    assert events == [("dead", result.id, True)]


@pytest.mark.req("MARCO-1", "PRIYA-5")
def test_dead_signal_fires_for_an_expired_retry(make):
    huey = make()
    events = []

    @huey.signal(S.SIGNAL_DEAD)
    def on_dead(signal, task):
        events.append(task.id)

    @huey.task(retries=1, retry_delay=30, expires=60)
    def explode():
        raise Boom()

    result = explode()
    step(huey)
    run_due(huey, later(600))
    assert events == [result.id]


@pytest.mark.req("MARCO-1", "PRIYA-3", "PRIYA-4", "PRIYA-7")
def test_no_dead_signal_without_an_entry(make):
    huey = make()
    events = []

    @huey.signal(S.SIGNAL_DEAD)
    def on_dead(signal, task):
        events.append(task.name)

    @huey.task()
    def cancel():
        raise CancelExecution()

    @huey.task(dead_letter=False)
    def opted_out():
        raise Boom()

    @huey.task()
    @huey.lock_task("held")
    def locked():
        pass

    @huey.task()
    def recorded():
        raise Boom()

    with huey.lock_task("held"):
        cancel()
        opted_out()
        locked()
        recorded()
        drain(huey)
    assert events == ["recorded"]


def pipeline_fixture(make, kind):
    huey = make(kind)
    calls = []
    healthy = {"second": False, "third": True}

    @huey.task()
    def first(x):
        calls.append(("first", x))
        return x + 1

    @huey.task()
    def second(x):
        calls.append(("second", x))
        if not healthy["second"]:
            raise Boom("second")
        return x * 10

    @huey.task()
    def third(x):
        calls.append(("third", x))
        if not healthy["third"]:
            raise Boom("third")
        return x + 5

    root = first.s(1).then(second).then(third)
    return huey, calls, healthy, root


@pytest.mark.req("MARCO-2")
@pytest.mark.parametrize("kind", ["memory", "sqlite", "redis"])
def test_pipeline_resumes_from_failed_step(make, kind):
    huey, calls, healthy, root = pipeline_fixture(make, kind)
    second_id = root.on_complete.id
    third_id = root.on_complete.on_complete.id
    huey.enqueue(root)
    drain(huey)
    letter = only_letter(huey)
    assert letter.id == second_id
    assert letter.task.on_complete.id == third_id
    assert tuple(letter.task.args) == (2,)

    healthy["second"] = True
    huey.requeue_dead_letter(letter.id)
    drain(huey)
    assert calls == [("first", 1), ("second", 2), ("second", 2), ("third", 20)]
    assert huey.result(third_id) == 25
    assert huey.dead_letter_count() == 0


@pytest.mark.req("MARCO-3")
@pytest.mark.parametrize("kind", ["memory", "sqlite", "file", "redis", "redis_expire"])
def test_requeue_clears_stale_errors_down_the_chain(make, kind):
    huey, calls, healthy, root = pipeline_fixture(make, kind)
    chain_ids = [root.on_complete.id, root.on_complete.on_complete.id]
    huey.enqueue(root)
    drain(huey)
    for task_id in chain_ids:
        with pytest.raises(TaskException):
            huey.result(task_id, preserve=True)

    huey.requeue_dead_letter(chain_ids[0])
    for task_id in chain_ids:
        assert huey.result(task_id, preserve=True) is None


@pytest.mark.req("MARCO-3", "THEO-1")
def test_old_handles_observe_the_new_outcome(make):
    huey, calls, healthy, root = pipeline_fixture(make, "memory")
    handles = list(huey.enqueue(root))
    drain(huey)
    healthy["second"] = True
    huey.requeue_dead_letter(handles[1].id)
    drain(huey)
    assert handles[1].get() == 20
    assert handles[2].get() == 25


@pytest.mark.req("MARCO-2")
def test_downstream_failure_records_only_that_step(make):
    huey, calls, healthy, root = pipeline_fixture(make, "memory")
    healthy.update(second=True, third=False)
    third_id = root.on_complete.on_complete.id
    huey.enqueue(root)
    drain(huey)
    letter = only_letter(huey)
    assert letter.id == third_id
    assert tuple(letter.task.args) == (20,)

    healthy["third"] = True
    del calls[:]
    huey.requeue_dead_letter(third_id)
    drain(huey)
    assert calls == [("third", 20)]


@pytest.mark.req("MARCO-2")
def test_first_step_death_keeps_the_whole_chain(make):
    huey = make()
    healthy = []
    calls = []

    @huey.task()
    def head():
        if not healthy:
            raise Boom()
        return 3

    @huey.task()
    def tail(x):
        calls.append(x)

    handles = list(huey.enqueue(head.s().then(tail)))
    drain(huey)
    assert calls == []
    healthy.append(1)
    huey.requeue_dead_letter(handles[0].id)
    drain(huey)
    assert calls == [3]


@pytest.mark.req("THEO-2", "MARCO-2")
def test_later_step_keeps_its_own_enqueued_budget(make):
    huey = make("sqlite")
    calls = []

    @huey.task()
    def head():
        return 1

    @huey.task(retries=1)
    def tail(x):
        calls.append(x)
        raise Boom()

    root = head.s().then(tail, retries=3)
    tail_id = root.on_complete.id
    huey.enqueue(root)
    drain(huey)
    assert len(calls) == 4
    huey.requeue_dead_letter(tail_id)
    drain(huey)
    assert len(calls) == 8


def chord_fixture(make, kind):
    huey = make(kind)
    callbacks = []
    healthy = set()

    @huey.task()
    def member(name):
        if name.startswith("bad") and name not in healthy:
            raise Boom(name)
        return name.upper()

    @huey.task()
    def collect(values):
        callbacks.append(list(values))

    return huey, callbacks, healthy, member, collect


@pytest.mark.req("MARCO-4")
@pytest.mark.parametrize("kind", ["memory", "sqlite", "redis_priority"])
def test_requeued_member_does_not_advance_a_pending_chord(make, kind):
    huey, callbacks, healthy, member, collect = chord_fixture(make, kind)
    huey.enqueue(chord([member.s("bad", priority=9), member.s("b"), member.s("c")], collect.s()))
    step(huey)
    letter = only_letter(huey)
    healthy.add("bad")
    huey.requeue_dead_letter(letter.id)
    step(huey)  # the requeued member, ahead of its siblings
    step(huey)
    assert callbacks == []
    drain(huey)
    assert len(callbacks) == 1
    values = callbacks[0]
    assert isinstance(values[0], Error)
    assert values[1:] == ["B", "C"]


@pytest.mark.req("MARCO-4")
@pytest.mark.parametrize("kind", ["memory", "file", "redis"])
def test_requeued_member_does_not_refire_a_finished_chord(make, kind):
    huey, callbacks, healthy, member, collect = chord_fixture(make, kind)
    huey.enqueue(chord([member.s("bad")], collect.s()))
    drain(huey)
    assert len(callbacks) == 1
    letter = only_letter(huey)
    healthy.add("bad")
    result = huey.requeue_dead_letter(letter.id)
    drain(huey)
    assert len(callbacks) == 1
    assert result.get() == "BAD"
    assert huey.pending_count() == 0


@pytest.mark.req("MARCO-4", "MARCO-2")
def test_later_steps_of_a_requeued_member_stay_detached(make):
    huey, callbacks, healthy, member, collect = chord_fixture(make, "memory")
    tail = []

    @huey.task()
    def decorate(value):
        tail.append(value)
        return value + "!"

    branch = member.s("bad", priority=9).then(decorate, priority=9)
    huey.enqueue(chord([branch, member.s("b"), member.s("c")], collect.s()))
    step(huey)
    healthy.add("bad")
    huey.requeue_dead_letter(only_letter(huey).id)
    step(huey)  # requeued member
    step(huey)  # its decorate step
    assert tail == ["BAD"]
    step(huey)
    assert callbacks == []
    drain(huey)
    assert len(callbacks) == 1
    assert isinstance(callbacks[0][0], Error)
    assert callbacks[0][1:] == ["B", "C"]


@pytest.mark.req("MARCO-4", "PRIYA-5")
def test_member_dead_by_expiry_is_requeued_detached(make):
    huey = make()
    callbacks = []
    healthy = []

    @huey.task(retries=1, retry_delay=30, expires=60)
    def member():
        if not healthy:
            raise Boom()
        return 1

    @huey.task()
    def collect(values):
        callbacks.append(values)

    huey.enqueue(chord([member.s()], collect.s()))
    step(huey)
    run_due(huey, later(600))
    drain(huey)
    assert len(callbacks) == 1
    healthy.append(1)
    huey.requeue_dead_letter(only_letter(huey).id)
    drain(huey)
    assert len(callbacks) == 1


@pytest.mark.req("MARCO-2", "MARCO-4")
def test_dead_chord_callback_is_requeued_with_its_inputs(make):
    huey = make()
    healthy = []
    seen = []

    @huey.task()
    def one(x):
        return x

    @huey.task()
    def total(values):
        if not healthy:
            raise Boom()
        seen.append(sum(values))

    huey.enqueue(chord([one.s(2), one.s(3)], total.s()))
    drain(huey)
    letter = only_letter(huey)
    healthy.append(1)
    huey.requeue_dead_letter(letter.id)
    drain(huey)
    assert seen == [5]


@pytest.mark.req("MARCO-5")
def test_error_handler_fires_again_if_the_requeued_task_dies_again(make):
    huey = make("sqlite")
    handled = []

    @huey.task()
    def on_failure(exc=None):
        handled.append(1)

    @huey.task()
    def explode():
        raise Boom()

    task = explode.s()
    task.error(on_failure.s())
    huey.enqueue(task)
    drain(huey)
    assert len(handled) == 1
    huey.requeue_dead_letter(task.id)
    drain(huey)
    assert len(handled) == 2


@pytest.mark.req("MARCO-5")
def test_failing_error_handler_gets_its_own_entry(make):
    huey = make()

    @huey.task()
    def broken_handler(exc=None):
        raise Boom("handler")

    @huey.task()
    def explode():
        raise Boom("task")

    task = explode.s()
    task.error(broken_handler.s())
    handler_id = task.on_error.id
    huey.enqueue(task)
    settle(huey)
    assert sorted(letter.id for letter in huey.dead_letters()) == sorted([task.id, handler_id])
