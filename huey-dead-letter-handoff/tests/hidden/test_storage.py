"""Backends, isolation, capacity, concurrency and failure safety (Ines)."""

import multiprocessing
import os
import threading
import time

import pytest

from huey import BlackHoleHuey
from huey import signals as S
from huey.exceptions import TaskException
from huey.serializer import Serializer
from huey.serializer import SignedSerializer

from conftest import ALL, CORE, PERSISTENT
from support import (
    BreakableSerializer, Boom, SlowSerializer, XorSerializer, drain, ids,
    only_letter, run_threads, step)


def exploding(huey, **options):
    @huey.task(**options)
    def explode(value=None):
        raise Boom("explode %s" % (value,))

    return explode


def register_each(shared, workers):
    """Register the task once on every distinct instance."""
    distinct = {id(huey): huey for huey in [shared, *workers]}
    return {key: exploding(huey) for key, huey in distinct.items()}


@pytest.mark.req("INES-1", "API-9")
@pytest.mark.parametrize("kind", ALL)
def test_every_backend_stores_and_returns_entries(make, kind):
    huey = make(kind)
    explode = exploding(huey)
    results = [explode(i) for i in range(3)]
    drain(huey)
    wanted = [r.id for r in results]
    assert ids(huey) == wanted
    letter = huey.get_dead_letter(wanted[2])
    assert tuple(letter.task.args) == (2,)
    assert huey.discard_dead_letter(wanted[0]) is True
    assert ids(huey) == wanted[1:]


@pytest.mark.req("INES-1")
def test_blackhole_drops_without_error():
    huey = BlackHoleHuey("void", dead_letter=True, immediate=True, immediate_use_memory=False)
    explode = exploding(huey)
    explode()
    assert huey.dead_letter_count() == 0
    assert huey.dead_letters() == []
    huey.flush()


@pytest.mark.req("INES-2")
@pytest.mark.parametrize("kind", ALL)
def test_entries_stay_out_of_queue_schedule_and_results(make, kind):
    huey = make(kind, results=False)
    explode = exploding(huey)
    explode()
    drain(huey)
    assert huey.dead_letter_count() == 1
    assert huey.result_count() == 0
    assert huey.all_results() == {}
    assert huey.pending_count() == 0
    assert huey.scheduled_count() == 0


@pytest.mark.req("INES-2")
@pytest.mark.parametrize("kind", ALL)
def test_flush_results_keeps_entries_and_flush_removes_them(make, kind):
    huey = make(kind)
    explode = exploding(huey)
    explode()
    drain(huey)
    huey.storage.flush_results()
    assert huey.dead_letter_count() == 1
    huey.flush()
    assert huey.dead_letter_count() == 0
    assert huey.dead_letters() == []


@pytest.mark.req("INES-2")
@pytest.mark.parametrize("kind", ["redis_expire", "redis_priority_expire"])
def test_expiring_storage_does_not_expire_entries(make, kind):
    huey = make(kind, expire_time=1)
    explode = exploding(huey)
    explode()
    drain(huey)
    time.sleep(2.2)
    assert only_letter(huey).reason == "error"


@pytest.mark.req("INES-2")
@pytest.mark.parametrize("kind", ["sqlite", "redis"])
def test_queues_sharing_a_database_are_separate(make, kind):
    left, right = make(kind, name="left"), make(kind, name="right")
    first = exploding(left)()
    exploding(right)()
    drain(left)
    drain(right)
    assert ids(left) == [first.id]
    assert right.dead_letter_count() == 1
    assert right.requeue_dead_letter(first.id) is None
    right.flush()
    assert ids(left) == [first.id]


@pytest.mark.req("INES-3")
@pytest.mark.parametrize("kind", PERSISTENT)
def test_entries_survive_a_restart(make, kind):
    before = make(kind, name="durable")
    result = exploding(before)(9)
    drain(before)
    before.storage.close()

    after = make(kind, name="durable")
    exploding(after)
    letter = only_letter(after)
    assert letter.id == result.id
    assert tuple(letter.task.args) == (9,)
    after.requeue_dead_letter(letter.id)
    assert after.pending_count() == 1


@pytest.mark.req("INES-4")
@pytest.mark.parametrize("kind", ALL)
def test_capacity_evicts_the_oldest(make, kind):
    huey = make(kind, dead_letter_max=3)
    explode = exploding(huey)
    results = [explode(i) for i in range(6)]
    drain(huey)
    assert huey.dead_letter_count() == 3
    assert ids(huey) == [r.id for r in results[3:]]


@pytest.mark.req("INES-4", "API-9")
@pytest.mark.parametrize("maximum,expected", [("default", 1000), (None, 1005)])
def test_default_and_unbounded_capacity(make, maximum, expected):
    huey = make() if maximum == "default" else make(dead_letter_max=maximum)
    explode = exploding(huey)
    for i in range(1005):
        explode(i)
    drain(huey)
    assert huey.dead_letter_count() == expected


@pytest.mark.req("INES-4")
@pytest.mark.parametrize("kind", CORE)
def test_one_entry_per_id_and_a_new_death_is_newest(make, kind):
    huey = make(kind)
    explode = exploding(huey)
    huey.enqueue(explode.s("a", id="task-a"))
    huey.enqueue(explode.s("b", id="task-b"))
    drain(huey)
    huey.enqueue(explode.s("a2", id="task-a"))
    drain(huey)
    assert ids(huey) == ["task-b", "task-a"]
    assert tuple(huey.get_dead_letter("task-a").task.args) == ("a2",)


@pytest.mark.req("INES-4")
@pytest.mark.parametrize("kind", ["sqlite", "redis"])
def test_capacity_is_per_queue(make, kind):
    left = make(kind, name="capleft", dead_letter_max=2)
    right = make(kind, name="capright", dead_letter_max=2)
    for huey in (left, right):
        explode = exploding(huey)
        for i in range(3):
            explode(i)
        drain(huey)
    assert left.dead_letter_count() == 2
    assert right.dead_letter_count() == 2


@pytest.mark.req("INES-4", "INES-5")
@pytest.mark.parametrize("kind", CORE)
def test_concurrent_deaths_respect_capacity(make, kind):
    options = {"dead_letter_max": 4, "serializer": SlowSerializer(on_write=0.01)}
    shared = make(kind, name="burst", **options)
    count = 12
    workers = [shared]
    if kind != "memory":
        workers = [make(kind, name="burst", **options) for _ in range(count)]
    registered = register_each(shared, workers)

    def die(i):
        huey = workers[i % len(workers)]
        huey.execute(registered[id(huey)].s(i))

    for _ in range(3):
        run_threads(count, die)
        assert shared.dead_letter_count() == 4
        assert len(shared.dead_letters()) == 4


@pytest.mark.req("INES-5")
@pytest.mark.parametrize("kind", ALL)
def test_concurrent_requeue_enqueues_once(make, kind):
    options = {"serializer": SlowSerializer(on_read=0.01)}
    shared = make(kind, name="race", **options)
    count = 8
    workers = [shared] * count
    if kind != "memory":
        workers = [make(kind, name="race", **options) for _ in range(count)]
    registered = register_each(shared, workers)

    for attempt in range(5):
        task = registered[id(shared)].s(attempt)
        shared.execute(task)
        outcomes = run_threads(count, lambda i: workers[i].requeue_dead_letter(task.id))
        assert sum(outcome is not None for outcome in outcomes) == 1
        assert shared.pending_count() == 1
        assert shared.dead_letter_count() == 0
        shared.dequeue()


@pytest.mark.req("INES-5")
@pytest.mark.parametrize("kind", CORE)
def test_concurrent_discard_and_requeue_have_one_winner(make, kind):
    options = {"serializer": SlowSerializer(on_read=0.01)}
    shared = make(kind, name="mixed", **options)
    count = 8
    workers = [shared] * count
    if kind != "memory":
        workers = [make(kind, name="mixed", **options) for _ in range(count)]
    registered = register_each(shared, workers)

    def act(i):
        if i % 2:
            return "requeued" if workers[i].requeue_dead_letter(task.id) is not None else None
        return "discarded" if workers[i].discard_dead_letter(task.id) else None

    for attempt in range(5):
        task = registered[id(shared)].s(attempt)
        shared.execute(task)
        winners = [outcome for outcome in run_threads(count, act) if outcome]
        assert len(winners) == 1, winners
        assert shared.pending_count() == winners.count("requeued")
        shared.storage.flush_queue()


def _requeue_in_child(args):
    kind_factory, task_id, queue = args
    time.sleep(0.05)
    queue.put(kind_factory.requeue_dead_letter(task_id) is not None)


@pytest.mark.req("INES-5")
@pytest.mark.parametrize("kind", PERSISTENT)
def test_requeue_from_several_processes_enqueues_once(make, kind):
    context = multiprocessing.get_context("fork")
    huey = make(kind, name="procs", serializer=SlowSerializer(on_read=0.05))
    explode = exploding(huey)
    for attempt in range(3):
        task = explode.s(attempt)
        huey.execute(task)
        huey.storage.close()
        queue = context.Queue()
        children = [context.Process(target=_requeue_in_child, args=((huey, task.id, queue),))
                    for _ in range(4)]
        for child in children:
            child.start()
        outcomes = [queue.get(timeout=30) for _ in children]
        for child in children:
            child.join(30)
            assert child.exitcode == 0
        assert outcomes.count(True) == 1
        assert huey.pending_count() == 1
        huey.dequeue()


@pytest.mark.req("INES-6")
@pytest.mark.parametrize("kind", CORE)
def test_failed_enqueue_never_loses_the_entry(make, kind):
    huey = make(kind)
    explode = exploding(huey)
    result = explode()
    drain(huey)

    original = huey.storage.enqueue

    def unavailable(*args, **kwargs):
        raise ConnectionError("queue unavailable")

    huey.storage.enqueue = unavailable
    try:
        huey.requeue_dead_letter(result.id)
        raised = False
    except ConnectionError:
        raised = True
    finally:
        huey.storage.enqueue = original

    if raised:
        assert ids(huey) == [result.id]
        assert huey.pending_count() == 0
        assert huey.requeue_dead_letter(result.id) is not None
    else:
        # An implementation that moves the entry atomically never calls enqueue.
        assert huey.dead_letter_count() == 0
        assert huey.pending_count() == 1


@pytest.mark.req("INES-6")
@pytest.mark.parametrize("kind", ["memory", "sqlite", "redis"])
def test_serializer_failure_during_requeue_keeps_the_entry(make, kind):
    serializer = BreakableSerializer()
    huey = make(kind, serializer=serializer)
    explode = exploding(huey)
    result = explode()
    drain(huey)
    serializer.broken = True
    try:
        huey.requeue_dead_letter(result.id)
        raised = False
    except RuntimeError:
        raised = True
    finally:
        serializer.broken = False

    if raised:
        assert ids(huey) == [result.id]
        assert huey.pending_count() == 0
    else:
        # Allowed only if the task really did reach the queue.
        assert huey.dead_letter_count() == 0
        assert huey.pending_count() == 1


@pytest.mark.req("INES-6", "MARCO-1")
def test_unrecordable_task_keeps_its_normal_outcome(make):
    huey = make(immediate=True)
    handled, dead = [], []

    @huey.task()
    def on_failure(exc=None):
        handled.append(1)

    @huey.task()
    def explode(resource):
        raise Boom("original")

    @huey.signal(S.SIGNAL_DEAD)
    def on_dead(signal, task):
        dead.append(task.id)

    task = explode.s(threading.Lock())
    task.error(on_failure.s())
    result = huey.enqueue(task)  # must not raise
    with pytest.raises(TaskException) as caught:
        result.get()
    assert "original" in caught.value.metadata["error"]
    assert handled == [1]
    assert len(dead) == huey.dead_letter_count()


@pytest.mark.req("INES-6")
def test_task_that_poisons_its_arguments_does_not_crash_the_worker(make):
    huey = make("sqlite")

    @huey.task()
    def explode(state):
        state["handle"] = threading.Lock()
        raise Boom("mutated")

    @huey.task()
    def next_job():
        return "alive"

    first = explode({})
    second = next_job()
    drain(huey)
    with pytest.raises(TaskException):
        first.get()
    assert second.get() == "alive"


@pytest.mark.req("INES-7")
@pytest.mark.parametrize("kind", CORE)
def test_lone_surrogates_in_error_text(make, kind):
    huey = make(kind)

    @huey.task()
    def vendor():
        raise Boom(b"bad \xff payload".decode("utf8", "surrogateescape"))

    result = vendor()
    drain(huey)
    letter = only_letter(huey)
    assert letter.id == result.id
    assert isinstance(letter.error, str) and isinstance(letter.traceback, str)
    assert "payload" in letter.error


@pytest.mark.req("INES-7")
@pytest.mark.parametrize("kind", ["memory", "sqlite"])
def test_unpicklable_exception_is_still_recorded(make, kind):
    huey = make(kind, results=False)

    class Holder(Exception):  # local classes cannot be pickled
        pass

    @huey.task()
    def explode():
        raise Holder(threading.Lock())

    explode()
    drain(huey)
    letter = only_letter(huey)
    assert "Holder" in letter.error


@pytest.mark.req("INES-7")
@pytest.mark.parametrize("kind", ["sqlite", "file"])
def test_payload_at_rest_goes_through_the_serializer(make, kind, tmp_path):
    huey = make(kind, serializer=XorSerializer())

    @huey.task()
    def handle(secret):
        raise Boom("rejected")

    handle("CARDNUMBER-4111111111111111")
    drain(huey)
    assert only_letter(huey).task.args[0] == "CARDNUMBER-4111111111111111"
    for root, _, names in os.walk(tmp_path):
        for name in names:
            with open(os.path.join(root, name), "rb") as fh:
                assert b"CARDNUMBER" not in fh.read(), name


@pytest.mark.req("INES-7")
@pytest.mark.parametrize("options", [
    {"serializer": SignedSerializer(secret="s3cret")},
    {"compression": True},
    {"compression": True, "use_zlib": True},
], ids=["signed", "gzip", "zlib"])
def test_signed_and_compressed_queues(make, options):
    huey = make("sqlite", **options)
    explode = exploding(huey)
    result = explode("z" * 500)
    drain(huey)
    assert only_letter(huey).task.args[0] == "z" * 500
    huey.requeue_dead_letter(result.id)
    assert huey.pending()[0].id == result.id


@pytest.mark.req("INES-1", "THEO-1")
@pytest.mark.parametrize("kind", ["memory", "sqlite", "redis"])
def test_context_task_round_trip(make, kind):
    huey = make(kind)
    seen = []
    healthy = []

    @huey.task(context=True, retries=1)
    def work(value, task=None):
        seen.append(task.id)
        if not healthy:
            raise Boom()

    result = work(1)
    drain(huey)
    healthy.append(1)
    huey.requeue_dead_letter(result.id)
    drain(huey)
    assert seen == [result.id] * 3
