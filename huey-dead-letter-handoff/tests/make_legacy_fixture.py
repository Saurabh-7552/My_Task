"""Write a queue database with the *unmodified* upstream huey.

Run at verifier image build time with PYTHONPATH pointing at the pristine
checkout, so the upgrade tests read authentic pre-upgrade messages.
"""

import sys

import legacy_tasks

from huey import SqliteHuey
from huey import chord


def main(path):
    huey = SqliteHuey(legacy_tasks.QUEUE, filename=path, journal_mode="delete")
    legacy_add, legacy_sum, legacy_flaky = legacy_tasks.register(huey, failing=True)

    # Mid-retry: one failed attempt under the old release, retry scheduled.
    huey.enqueue(legacy_flaky.s("midway", id="L-midway"))
    huey.execute(huey.dequeue())
    assert huey.scheduled_count() == 1

    huey.enqueue(legacy_add.s(2, 3, id="L-add"))
    huey.enqueue(legacy_flaky.s("once", id="L-once", retries=0, retry_delay=0))
    pipeline = legacy_add.s(1, 1, id="L-head").then(legacy_add, 10)
    pipeline.on_complete.id = "L-tail"
    huey.enqueue(pipeline)
    callback = legacy_sum.s(id="L-sum")
    huey.enqueue(chord([legacy_add.s(1, 2), legacy_add.s(3, 4)], callback))
    # Already moved to the schedule, as an old consumer would have left it.
    huey.add_schedule(legacy_add.s(4, 5, delay=3600, id="L-later"))
    assert (huey.pending_count(), huey.scheduled_count()) == (5, 2)


if __name__ == "__main__":
    main(sys.argv[1])
