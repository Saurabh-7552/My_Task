"""What does and does not count as a dead task (Priya)."""

import datetime
import time

import pytest

from huey import crontab
from huey.exceptions import CancelExecution
from huey.exceptions import RetryTask
from huey.exceptions import TaskException

from support import Boom, drain, later, only_letter, run_due, settle, step, utcnow


@pytest.mark.req("API-9", "PRIYA-1")
def test_final_error_records_full_entry(make):
    huey = make()

    @huey.task()
    def explode(a, b=None):
        raise Boom("kaboom-%s" % a)

    before = utcnow()
    result = explode(7, b="x")
    drain(huey)
    letter = only_letter(huey)
    assert letter.id == result.id
    assert letter.reason == "error"
    assert letter.name == "%s.%s" % (explode.task_class.__module__, explode.task_class.__name__)
    assert isinstance(letter.task, explode.task_class)
    assert tuple(letter.task.args) == (7,)
    assert letter.task.kwargs == {"b": "x"}
    assert letter.deaths == 1
    assert "Boom" in letter.traceback and "kaboom-7" in letter.traceback
    assert before - datetime.timedelta(seconds=2) <= letter.died_at <= utcnow() + datetime.timedelta(seconds=2)
    with pytest.raises(TaskException) as caught:
        result.get(preserve=True)
    assert letter.error == caught.value.metadata["error"]


@pytest.mark.req("PRIYA-1")
def test_success_records_nothing(make):
    huey = make()

    @huey.task()
    def fine():
        return 1

    fine()
    drain(huey)
    assert huey.dead_letter_count() == 0
    assert huey.dead_letters() == []


@pytest.mark.req("PRIYA-1")
@pytest.mark.parametrize("intermediate", [True, False])
def test_nothing_recorded_while_retries_remain(make, intermediate):
    huey = make(store_intermediate_errors=intermediate)

    @huey.task(retries=2)
    def explode():
        raise Boom()

    explode()
    step(huey)
    assert huey.dead_letter_count() == 0
    step(huey)
    assert huey.dead_letter_count() == 0
    step(huey)
    assert huey.dead_letter_count() == 1


@pytest.mark.req("PRIYA-1")
def test_delayed_retries_record_only_after_last_attempt(make):
    huey = make("sqlite")

    @huey.task(retries=1, retry_delay=30)
    def explode():
        raise Boom()

    explode()
    step(huey)
    assert huey.scheduled_count() == 1
    assert huey.dead_letter_count() == 0
    assert run_due(huey, later(60)) == 1
    assert only_letter(huey).reason == "error"


@pytest.mark.req("PRIYA-1")
def test_recovery_on_retry_records_nothing(make):
    huey = make()
    attempts = []

    @huey.task(retries=3)
    def flaky():
        attempts.append(1)
        if len(attempts) < 3:
            raise Boom()
        return "ok"

    result = flaky()
    drain(huey)
    assert huey.dead_letter_count() == 0
    assert result.get() == "ok"


@pytest.mark.req("PRIYA-1")
@pytest.mark.parametrize("retries", [0, 1])
def test_timeout_is_recorded_when_final(make, retries):
    huey = make()

    @huey.task(context=True, timeout=0.01, retries=retries)
    def slow(task=None):
        time.sleep(0.03)
        task.check_timeout()

    slow()
    for _ in range(retries):
        step(huey)
        assert huey.dead_letter_count() == 0
    step(huey)
    assert only_letter(huey).reason == "timeout"


@pytest.mark.req("PRIYA-2")
def test_dropped_by_rate_limit_is_recorded(make):
    huey = make()

    @huey.task()
    @huey.rate_limit("api-a", limit=1, per=3600, retry=False)
    def call():
        return 1

    call()
    second = call()
    drain(huey)
    letter = only_letter(huey)
    assert letter.id == second.id
    assert letter.reason == "rate-limited"


@pytest.mark.req("PRIYA-2")
def test_rate_limit_with_pending_retry_is_not_recorded(make):
    huey = make()

    @huey.task()
    @huey.rate_limit("api-b", limit=1, per=3600, retry=True)
    def call():
        return 1

    call()
    call()
    drain(huey)
    assert huey.scheduled_count() == 1
    assert huey.dead_letter_count() == 0


@pytest.mark.req("PRIYA-2", "PRIYA-1")
def test_rate_limit_recorded_once_retries_run_out(make):
    huey = make()

    @huey.task(retries=1)
    @huey.rate_limit("api-c", limit=1, per=3600, retry=False)
    def call():
        return 1

    call()
    call()
    drain(huey)
    assert huey.dead_letter_count() == 0
    assert run_due(huey, later(7200)) == 1
    assert only_letter(huey).reason == "rate-limited"


@pytest.mark.req("PRIYA-3")
@pytest.mark.parametrize("retries", [0, 2])
def test_locked_task_is_never_recorded(make, retries):
    huey = make()

    @huey.task(retries=retries)
    @huey.lock_task("busy")
    def guarded():
        return 1

    with huey.lock_task("busy"):
        guarded()
        settle(huey)
    assert huey.dead_letter_count() == 0


@pytest.mark.req("PRIYA-4")
@pytest.mark.parametrize("retries,retry", [(0, None), (2, False), (0, False)])
def test_cancel_in_task_is_never_recorded(make, retries, retry):
    huey = make()

    @huey.task(retries=retries)
    def cancel():
        raise CancelExecution(retry=retry)

    cancel()
    settle(huey)
    assert huey.dead_letter_count() == 0


@pytest.mark.req("PRIYA-4")
def test_cancel_on_last_attempt_after_errors_is_not_recorded(make):
    huey = make()
    attempts = []

    @huey.task(retries=2)
    def explode_then_cancel():
        attempts.append(1)
        if len(attempts) < 3:
            raise Boom()
        raise CancelExecution()

    explode_then_cancel()
    drain(huey)
    assert len(attempts) == 3
    assert huey.dead_letter_count() == 0


@pytest.mark.req("PRIYA-4")
def test_cancel_from_pre_execute_hook_is_not_recorded(make):
    huey = make()

    @huey.pre_execute()
    def veto(task):
        raise CancelExecution()

    @huey.task()
    def explode():
        raise Boom()

    explode()
    drain(huey)
    assert huey.dead_letter_count() == 0


@pytest.mark.req("PRIYA-4")
def test_revoked_before_running_is_not_recorded(make):
    huey = make()

    @huey.task()
    def explode():
        raise Boom()

    explode().revoke()
    drain(huey)
    assert huey.dead_letter_count() == 0


@pytest.mark.req("PRIYA-4")
def test_revoked_while_waiting_for_retry_is_not_recorded(make):
    huey = make()

    @huey.task(retries=1, retry_delay=30)
    def explode():
        raise Boom()

    result = explode()
    step(huey)
    result.revoke()
    assert run_due(huey, later(60)) == 1
    assert huey.dead_letter_count() == 0


@pytest.mark.req("PRIYA-1", "PRIYA-4")
def test_retry_task_exception_is_not_a_death(make):
    huey = make()
    attempts = []

    @huey.task()
    def again():
        attempts.append(1)
        if len(attempts) < 4:
            raise RetryTask()
        return 1

    again()
    drain(huey)
    assert len(attempts) == 4
    assert huey.dead_letter_count() == 0


@pytest.mark.req("PRIYA-5")
def test_expired_before_first_run_is_not_recorded(make):
    huey = make()

    @huey.task(expires=10)
    def explode():
        raise Boom()

    explode()
    step(huey, later(60))
    assert huey.dead_letter_count() == 0


@pytest.mark.req("PRIYA-5")
@pytest.mark.parametrize("kind", ["memory", "sqlite", "redis"])
def test_expired_retry_after_error_is_recorded_with_that_error(make, kind):
    huey = make(kind)

    @huey.task(retries=3, retry_delay=30, expires=60)
    def explode():
        raise Boom("first-attempt")

    result = explode()
    step(huey)
    assert huey.dead_letter_count() == 0
    assert run_due(huey, later(600)) == 1
    letter = only_letter(huey)
    assert letter.id == result.id
    assert letter.reason == "expired"
    assert "first-attempt" in letter.error
    assert "Boom" in letter.traceback


@pytest.mark.req("PRIYA-5")
def test_expired_retry_after_timeout_is_recorded(make):
    huey = make()

    @huey.task(context=True, timeout=0.01, retries=1, retry_delay=30, expires=60)
    def slow(task=None):
        time.sleep(0.03)
        task.check_timeout()

    slow()
    step(huey)
    run_due(huey, later(600))
    assert only_letter(huey).reason == "expired"


@pytest.mark.req("PRIYA-5", "PRIYA-2")
def test_expired_retry_after_rate_limit_is_recorded(make):
    huey = make()

    @huey.task(expires=60)
    @huey.rate_limit("api-d", limit=1, per=3600, retry=True)
    def call():
        return 1

    call()
    call()
    drain(huey)
    assert huey.dead_letter_count() == 0
    run_due(huey, later(7200))
    assert only_letter(huey).reason == "expired"


@pytest.mark.req("PRIYA-5")
@pytest.mark.parametrize("failure", [RetryTask(delay=30), CancelExecution(retry=True)])
def test_expiry_after_a_non_failure_is_not_recorded(make, failure):
    huey = make()

    @huey.task(retry_delay=30, expires=60)
    def postpone():
        raise failure

    postpone()
    step(huey)
    assert run_due(huey, later(600)) == 1
    assert huey.dead_letter_count() == 0


@pytest.mark.req("PRIYA-5")
def test_expiry_after_lock_retry_is_not_recorded(make):
    huey = make()

    @huey.task(retries=1, retry_delay=30, expires=60)
    @huey.lock_task("held")
    def guarded():
        return 1

    with huey.lock_task("held"):
        guarded()
        step(huey)
    run_due(huey, later(600))
    assert huey.dead_letter_count() == 0


@pytest.mark.req("PRIYA-5")
def test_only_the_latest_attempt_decides_expiry(make):
    huey = make()
    attempts = []

    @huey.task(retries=2, retry_delay=30, expires=600)
    def explode_then_postpone():
        attempts.append(1)
        if len(attempts) == 1:
            raise Boom()
        raise RetryTask(delay=30)

    explode_then_postpone()
    step(huey)
    run_due(huey, later(60))
    assert len(attempts) == 2
    run_due(huey, later(3600))
    assert len(attempts) == 2
    assert huey.dead_letter_count() == 0


@pytest.mark.req("PRIYA-6")
@pytest.mark.parametrize("flag", [None, True])
def test_periodic_tasks_are_never_recorded(make, flag):
    huey = make()

    @huey.periodic_task(crontab(), dead_letter=flag)
    def tick():
        raise Boom()

    for task in huey.read_periodic(utcnow()):
        huey.enqueue(task)
    assert drain(huey)
    assert huey.dead_letter_count() == 0


@pytest.mark.req("PRIYA-7", "API-9", "INES-1")
@pytest.mark.parametrize("kind", ["memory", "sqlite", "file", "redis"])
def test_disabled_by_default(make, kind, tmp_path):
    huey = make(kind, dead_letter=False)

    @huey.task()
    def explode():
        raise Boom()

    explode()
    drain(huey)
    assert huey.dead_letter_count() == 0


@pytest.mark.req("PRIYA-7")
def test_task_flag_enables_capture_on_a_disabled_queue(make):
    huey = make(dead_letter=False)

    @huey.task(dead_letter=True)
    def important():
        raise Boom()

    @huey.task()
    def casual():
        raise Boom()

    kept = important()
    casual()
    drain(huey)
    assert only_letter(huey).id == kept.id


@pytest.mark.req("PRIYA-7")
def test_task_flag_disables_capture_on_an_enabled_queue(make):
    huey = make()

    @huey.task(dead_letter=False)
    def noisy():
        raise Boom()

    @huey.task()
    def normal():
        raise Boom()

    noisy()
    kept = normal()
    drain(huey)
    assert only_letter(huey).id == kept.id


@pytest.mark.req("PRIYA-7")
def test_capture_without_result_storage(make):
    huey = make("sqlite", results=False)

    @huey.task()
    def explode():
        raise Boom("no-results")

    explode()
    drain(huey)
    assert "no-results" in only_letter(huey).error


@pytest.mark.req("PRIYA-7")
def test_immediate_mode_records_deaths(make):
    huey = make(immediate=True)

    @huey.task()
    def explode():
        raise Boom()

    result = explode()
    assert only_letter(huey).id == result.id
