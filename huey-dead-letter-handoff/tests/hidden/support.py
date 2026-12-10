"""Helpers shared by the hidden tests. Only public huey behaviour is used."""

import datetime
import threading
import time

from huey.serializer import Serializer


class Boom(Exception):
    pass


def utcnow():
    return datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)


def later(seconds=10 ** 7):
    return utcnow() + datetime.timedelta(seconds=seconds)


def step(huey, now=None):
    """Execute the next queued task and return it."""
    task = huey.dequeue()
    assert task is not None, "expected a task on the queue"
    huey.execute(task, now)
    return task


def drain(huey):
    """Execute queued tasks until the queue is empty."""
    executed = []
    while True:
        task = huey.dequeue()
        if task is None:
            return executed
        huey.execute(task)
        executed.append(task)
        assert len(executed) < 5000, "queue never emptied"


def run_due(huey, at):
    """Do what the consumer does at time ``at``: the scheduler enqueues the due
    tasks, then a worker dequeues and executes them."""
    tasks = huey.read_schedule(at)
    for task in tasks:
        huey.enqueue(task)
    for _ in tasks:
        step(huey, at)
    return len(tasks)


def settle(huey):
    """Run the queue and every scheduled retry until nothing is left."""
    for _ in range(100):
        drain(huey)
        if not run_due(huey, later()) and not huey.pending_count():
            return
    raise AssertionError("tasks never settled")


def only_letter(huey):
    letters = huey.dead_letters()
    assert len(letters) == 1, letters
    assert huey.dead_letter_count() == 1
    return letters[0]


def ids(huey):
    return [letter.id for letter in huey.dead_letters()]


class SlowSerializer(Serializer):
    """A legitimate custom serializer with latency, to widen race windows."""

    def __init__(self, on_write=0.0, on_read=0.0):
        super().__init__()
        self.on_write = on_write
        self.on_read = on_read

    def serialize(self, data):
        time.sleep(self.on_write)
        return super().serialize(data)

    def deserialize(self, data):
        time.sleep(self.on_read)
        return super().deserialize(data)


class BreakableSerializer(Serializer):
    broken = False

    def serialize(self, data):
        if self.broken:
            raise RuntimeError("serializer unavailable")
        return super().serialize(data)


class XorSerializer(Serializer):
    """Stands in for an encrypting serializer."""

    def _serialize(self, data):
        return bytes(b ^ 0x5A for b in super()._serialize(data))

    def _deserialize(self, data):
        return super()._deserialize(bytes(b ^ 0x5A for b in data))


def run_threads(count, target):
    """Start ``count`` threads together and return their results."""
    barrier = threading.Barrier(count)
    results = [None] * count
    errors = []

    def runner(i):
        try:
            barrier.wait(timeout=30)
            results[i] = target(i)
        except BaseException as exc:  # surfaced below
            errors.append(exc)

    threads = [threading.Thread(target=runner, args=(i,)) for i in range(count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(60)
    assert not errors, errors
    assert not any(thread.is_alive() for thread in threads)
    return results
