"""Tasks shared by the pre-upgrade fixture generator and the upgrade tests."""

QUEUE = "legacy"


def register(huey, failing=False, calls=None):
    calls = [] if calls is None else calls

    @huey.task()
    def legacy_add(a, b):
        calls.append(("add", a, b))
        return a + b

    @huey.task()
    def legacy_sum(values):
        calls.append(("sum", list(values)))
        return sum(values)

    @huey.task(retries=2, retry_delay=7)
    def legacy_flaky(tag):
        calls.append(("flaky", tag))
        if failing:
            raise ValueError("flaky " + tag)
        return tag

    return legacy_add, legacy_sum, legacy_flaky
