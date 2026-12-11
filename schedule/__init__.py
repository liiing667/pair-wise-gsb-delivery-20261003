"""
Python job scheduling for humans.

github.com/dbader/schedule

An in-process scheduler for periodic jobs that uses the builder pattern
for configuration. Schedule lets you run Python functions (or any other
callable) periodically at pre-determined intervals using a simple,
human-friendly syntax.

Inspired by Addam Wiggins' article "Rethinking Cron" [1] and the
"clockwork" Ruby module [2][3].

Features:
    - A simple to use API for scheduling jobs.
    - Very lightweight and no external dependencies.
    - Excellent test coverage.
    - Tested on Python 3.7, 3.8, 3.9, 3.10, 3.11 and 3.12

Usage:
    >>> import schedule
    >>> import time

    >>> def job(message='stuff'):
    >>>     print("I'm working on:", message)

    >>> schedule.every(10).minutes.do(job)
    >>> schedule.every(5).to(10).days.do(job)
    >>> schedule.every().hour.do(job, message='things')
    >>> schedule.every().day.at("10:30").do(job)

    >>> while True:
    >>>     schedule.run_pending()
    >>>     time.sleep(1)

[1] https://adam.herokuapp.com/past/2010/4/13/rethinking_cron/
[2] https://github.com/Rykian/clockwork
[3] https://adam.herokuapp.com/past/2010/6/30/replace_cron_with_clockwork/
"""

from collections.abc import Hashable
import datetime
import functools
import logging
import random
import re
import time
import weakref
from typing import Set, List, Optional, Callable, Union

logger = logging.getLogger("schedule")


class ScheduleError(Exception):
    """Base schedule exception"""

    pass


class ScheduleValueError(ScheduleError):
    """Base schedule value error"""

    pass


class IntervalError(ScheduleValueError):
    """An improper interval was used"""

    pass


class _WeakBoundCall:
    """
    Callable wrapper that invokes a bound method through a
    :class:`weakref.WeakMethod`.

    A plain ``functools.partial(obj.method)`` keeps a strong reference to
    ``obj``, so a retired instance could never leave the scheduler. This
    wrapper holds only a weak reference; once the instance is gone the call
    resolves to ``None`` and the job is pruned instead of executed.
    """

    def __init__(self, bound_method, name: str):
        self._method_ref = weakref.WeakMethod(bound_method)
        self.__name__ = name
        self._instance_id = id(bound_method.__self__)

    def __call__(self, *args, **kwargs):
        method = self._method_ref()
        if method is None:
            return None
        return method(*args, **kwargs)

    @property
    def _instance(self):
        method = self._method_ref()
        return None if method is None else method.__self__


class CancelJob:
    """
    Can be returned from a job to unschedule itself.
    """

    pass


class SchedulerClosedError(ScheduleError):
    """Raised when a closed (shut down) scheduler is asked to register jobs."""

    pass


def _make_owner_ref(owner: object):
    """
    Build a zero-argument callable that resolves to *owner* while it is alive
    and to ``None`` once it has been garbage collected.

    The owner is referenced through a :class:`weakref.ref` (resolving a
    bound method down to its instance first) so the scheduler never keeps
    the owning object alive merely because a job was registered. Objects
    that cannot be weakly referenced (e.g. some built-in types) fall back
    to a strong reference, in which case ``weak`` is False.

    :return: A ``(ref, weak, label)`` tuple.
    """
    if owner is None:
        return (lambda: None), False, None

    label = owner_repr(owner)

    # When the registered callable itself is a bound method, callers can
    # simply pass it as `owner`; track the underlying instance instead of
    # the short-lived method wrapper. A freshly created bound method only
    # lives for the duration of the call, so resolving to the instance also
    # gives repeated reads of ``obj.method`` a stable identity.
    if hasattr(owner, "__self__") and hasattr(owner, "__func__"):
        owner = owner.__self__

    try:
        return weakref.ref(owner), True, label
    except TypeError:
        # Not weak-referenceable: keep a strong reference as a last resort.
        return (lambda owner=owner: owner), False, label


def owner_repr(owner: object) -> str:
    """
    Stable, human-readable label for an owner object.

    Two bound methods created from the same instance produce the same label
    even though they are distinct wrapper objects. The method name remains
    visible through :attr:`Job.name` and the registration key's callable
    identity.
    """
    if owner is None:
        return ""

    if hasattr(owner, "__self__") and hasattr(owner, "__func__"):
        owner = owner.__self__

    return "{}#{}".format(type(owner).__name__, id(owner))


class Scheduler:
    """
    Objects instantiated by the :class:`Scheduler <Scheduler>` are
    factories to create jobs, keep record of scheduled jobs and
    handle their execution.
    """

    def __init__(self, name: Optional[str] = None) -> None:
        #: Optional label used when several schedulers run side by side,
        #: e.g. one scheduler per warehouse object.
        self.name: Optional[str] = name
        self.jobs: List[Job] = []
        #: Monotonic counter bumped whenever all current registrations are
        #: invalidated (``clear`` or ``close``). Jobs carrying an older
        #: generation are stale and can never be picked up again.
        self.generation: int = 0
        #: Once closed the scheduler rejects new registrations and stops
        #: running any remaining jobs.
        self.closed: bool = False

    def _ensure_open(self) -> None:
        if self.closed:
            raise SchedulerClosedError(
                "Scheduler {} is closed and does not accept new jobs".format(
                    repr(self.name)
                )
            )

    def _prune_stale_jobs(self) -> None:
        """
        Remove jobs that can never run again: jobs from an older generation,
        jobs registered with a scheduler that was closed, or jobs whose
        owner object has gone away (rolling restart / garbage collection).
        """
        self.jobs[:] = (job for job in self.jobs if job.active)

    def registration_key(self, job: "Job", owner: object) -> tuple:
        """
        Identity of a registration.

        Two registrations belong to the same plan when they share the same
        owner, callable, arguments and schedule configuration. Reading a
        bound method twice returns a fresh wrapper object each time, but its
        underlying instance and function are identical, so the key remains
        stable across reads. Different methods of the same owner, different
        arguments or a different interval/unit are different plans and
        coexist.
        """
        return job.compute_registration_key(owner_repr(owner))

    def run_pending(self) -> None:
        """
        Run all jobs that are scheduled to run.

        Please note that it is *intended behavior that run_pending()
        does not run missed jobs*. For example, if you've registered a job
        that should run every minute and you only call run_pending()
        in one hour increments then your job won't be run 60 times in
        between but only once.
        """
        # Drop dead/stale entries first so retired instances never consume
        # any of the scheduling scan budget.
        self._prune_stale_jobs()
        runnable_jobs = (job for job in self.jobs if job.should_run)
        for job in sorted(runnable_jobs):
            self._run_job(job)

    def run_all(self, delay_seconds: int = 0) -> None:
        """
        Run all jobs regardless if they are scheduled to run or not.

        A delay of `delay` seconds is added between each job. This helps
        distribute system load generated by the jobs more evenly
        over time.

        :param delay_seconds: A delay added between every executed job
        """
        logger.debug(
            "Running *all* %i jobs with %is delay in between",
            len(self.jobs),
            delay_seconds,
        )
        self._prune_stale_jobs()
        for job in self.jobs[:]:
            if not job.active:
                continue
            self._run_job(job)
            time.sleep(delay_seconds)

    def get_jobs(self, tag: Optional[Hashable] = None) -> List["Job"]:
        """
        Gets scheduled jobs marked with the given tag, or all jobs
        if tag is omitted.

        :param tag: An identifier used to identify a subset of
                    jobs to retrieve
        """
        if tag is None:
            return self.jobs[:]
        else:
            return [job for job in self.jobs if tag in job.tags]

    def get_active_jobs(self, tag: Optional[Hashable] = None) -> List["Job"]:
        """
        Like :meth:`get_jobs`, but only returns jobs that are still eligible
        to run (current generation, live owner, scheduler not closed).
        Stale entries are pruned as a side effect.
        """
        self._prune_stale_jobs()
        return [job for job in self.get_jobs(tag) if job.active]

    def clear(self, tag: Optional[Hashable] = None) -> None:
        """
        Deletes scheduled jobs marked with the given tag, or all jobs
        if tag is omitted.

        :param tag: An identifier used to identify a subset of
                    jobs to delete
        """
        if tag is None:
            logger.debug("Deleting *all* jobs")
            del self.jobs[:]
            # Invalidate any job object that was ever handed out so an old
            # reference cannot be rescheduled or executed after the reset.
            self.generation += 1
        else:
            logger.debug('Deleting all jobs tagged "%s"', tag)
            for job in self.jobs:
                if tag in job.tags:
                    # Detach and invalidate the removed registrations.
                    job.generation = -1
            self.jobs[:] = (job for job in self.jobs if tag not in job.tags)

    def close(self) -> None:
        """
        Shut the scheduler down.

        All currently registered jobs are removed and invalidated, and any
        further attempt to register a job on this scheduler raises
        :class:`SchedulerClosedError`. Use this when the owning object exits
        during a rolling restart so its old plans neither run nor occupy scan
        budget on subsequent :meth:`run_pending` calls.
        """
        logger.debug('Closing scheduler "%s"', self.name)
        del self.jobs[:]
        self.generation += 1
        self.closed = True

    def cancel_job(self, job: "Job") -> None:
        """
        Delete a scheduled job.

        :param job: The job to be unscheduled
        """
        try:
            logger.debug('Cancelling job "%s"', str(job))
            self.jobs.remove(job)
            # Mark the detached job stale so the same object can never run again.
            job.generation = -1
        except ValueError:
            logger.debug('Cancelling not-scheduled job "%s"', str(job))

    def every(self, interval: int = 1) -> "Job":
        """
        Schedule a new periodic job.

        :param interval: A quantity of a certain time unit
        :return: An unconfigured :class:`Job <Job>`
        """
        self._ensure_open()
        job = Job(interval, self)
        return job

    def register_job(
        self,
        job: "Job",
        owner: object = None,
        replace: bool = False,
    ) -> "Job":
        """
        Register a fully configured job with this scheduler.

        :param job: The configured :class:`Job` to register.
        :param owner: Object (or bound method) that owns this plan. It is
            referenced weakly whenever possible so a retired instance does
            not linger in the scheduler.
        :param replace: When ``True`` an existing plan with the same
            :meth:`registration_key` is cancelled and replaced. When
            ``False`` (the default) a repeated registration is idempotent:
            the already registered job is returned and no extra active plan
            is created.
        :return: The job that holds the active registration.
        """
        self._ensure_open()

        owner_ref, weak, owner_label = _make_owner_ref(owner)
        job.owner_ref = owner_ref
        job.owner_is_weak = weak
        job.owner_label = owner_label
        job.generation = self.generation

        if owner is not None:
            owner_for_key = owner_ref()
            key = self.registration_key(job, owner_for_key)
            for existing in self.jobs:
                if existing.registration_key == key:
                    if replace:
                        logger.debug('Replacing registered job "%s"', existing)
                        self.cancel_job(existing)
                        break
                    logger.debug(
                        'Registration for "%s" already exists, '
                        "keeping the existing active plan",
                        key,
                    )
                    return existing

        self.jobs.append(job)
        return job

    def _run_job(self, job: "Job") -> None:
        if not job.active:
            # Last line of defence: never execute a plan from a retired
            # generation or one whose owner has disappeared.
            self._prune_stale_jobs()
            return
        ret = job.run()
        if isinstance(ret, CancelJob) or ret is CancelJob:
            self.cancel_job(job)

    def get_next_run(
        self, tag: Optional[Hashable] = None
    ) -> Optional[datetime.datetime]:
        """
        Datetime when the next job should run.

        :param tag: Filter the next run for the given tag parameter

        :return: A :class:`~datetime.datetime` object
                 or None if no jobs scheduled
        """
        self._prune_stale_jobs()
        if not self.jobs:
            return None
        jobs_filtered = self.get_jobs(tag)
        if not jobs_filtered:
            return None
        return min(jobs_filtered).next_run

    next_run = property(get_next_run)

    @property
    def idle_seconds(self) -> Optional[float]:
        """
        :return: Number of seconds until
                 :meth:`next_run <Scheduler.next_run>`
                 or None if no jobs are scheduled
        """
        if not self.next_run:
            return None
        return (self.next_run - datetime.datetime.now()).total_seconds()

    def get_registrations(self, tag: Optional[Hashable] = None) -> List[dict]:
        """
        Snapshot of every plan currently held by this scheduler.

        Each entry records the owning object, the registration identity, the
        job name and its current status, so an operational request can match
        monitoring output (which only sees method names) to the concrete
        plans that already ran, are still queued or belong to an instance
        that is shutting down.
        """
        self._prune_stale_jobs()
        return [job.registration_info() for job in self.get_jobs(tag)]

    @property
    def metrics(self) -> dict:
        """
        Counters suitable for terminal/monitoring output.

        ``active`` counts plans that can still be picked up; ``stale`` counts
        retired plans still referenced somewhere; ``owners`` groups the
        active counts per owner label so two same-named objects (and their
        separate schedules) can be told apart.
        """
        self._prune_stale_jobs()
        active = [job for job in self.jobs if job.active]
        owners: dict = {}
        for job in active:
            owners[job.owner_label or "<none>"] = (
                owners.get(job.owner_label or "<none>", 0) + 1
            )
        return {
            "scheduler": self.name,
            "generation": self.generation,
            "closed": self.closed,
            "total": len(self.jobs),
            "active": len(active),
            "stale": len(self.jobs) - len(active),
            "owners": owners,
        }


class Job:
    """
    A periodic job as used by :class:`Scheduler`.

    :param interval: A quantity of a certain time unit
    :param scheduler: The :class:`Scheduler <Scheduler>` instance that
                      this job will register itself with once it has
                      been fully configured in :meth:`Job.do()`.

    Every job runs at a given fixed time interval that is defined by:

    * a :meth:`time unit <Job.second>`
    * a quantity of `time units` defined by `interval`

    A job is usually created and returned by :meth:`Scheduler.every`
    method, which also defines its `interval`.
    """

    def __init__(self, interval: int, scheduler: Optional[Scheduler] = None):
        self.interval: int = interval  # pause interval * unit between runs
        self.latest: Optional[int] = None  # upper limit to the interval
        self.job_func: Optional[functools.partial] = None  # the job job_func to run

        # time units, e.g. 'minutes', 'hours', ...
        self.unit: Optional[str] = None

        # optional time at which this job runs
        self.at_time: Optional[datetime.time] = None

        # optional time zone of the self.at_time field. Only relevant when at_time is not None
        self.at_time_zone = None

        # datetime of the last run
        self.last_run: Optional[datetime.datetime] = None

        # datetime of the next run
        self.next_run: Optional[datetime.datetime] = None

        # Weekday to run the job at. Only relevant when unit is 'weeks'.
        # For example, when asking 'every week on tuesday' the start_day is 'tuesday'.
        self.start_day: Optional[str] = None

        # optional time of final run
        self.cancel_after: Optional[datetime.datetime] = None

        self.tags: Set[Hashable] = set()  # unique set of tags for the job
        self.scheduler: Optional[Scheduler] = scheduler  # scheduler to register with

        # Scheduler generation at the moment of registration. A job whose
        # generation differs from its scheduler's belongs to a stopped round
        # and must never be picked up again. -1 marks an explicitly cancelled
        # job.
        self.generation: int = -1

        # Zero-argument callable resolving to the owning object while alive.
        self.owner_ref: Optional[Callable[[], object]] = None
        self.owner_is_weak: bool = False
        self.owner_label: Optional[str] = None

    def __lt__(self, other) -> bool:
        """
        PeriodicJobs are sortable based on the scheduled time they
        run next.
        """
        return self.next_run < other.next_run

    @property
    def name(self) -> str:
        """
        Name of the wrapped callable. For a bound method this includes the
        owning class so monitoring output can distinguish the same method
        name on two different objects.
        """
        if self.job_func is None:
            return "[None]"
        func = self.job_func.func
        if hasattr(func, "__self__") and hasattr(func, "__func__"):
            return "{}.{}".format(
                type(func.__self__).__name__,
                func.__func__.__name__,
            )
        return getattr(func, "__name__", repr(func))

    @property
    def owner(self):
        """The owning object, or ``None`` if it was never set or has died."""
        if self.owner_ref is None:
            return None
        return self.owner_ref()

    @property
    def registration_key(self) -> Optional[tuple]:
        """
        Stable identity of this registration, or ``None`` for a job that is
        not fully configured / registered.
        """
        if self.scheduler is None or self.job_func is None:
            return None
        return self.compute_registration_key(self.owner_label)

    def compute_registration_key(self, owner_label: Optional[str]) -> tuple:
        """
        Build the stable identity tuple for this plan.

        The callable identity tolerates bound-method wrapper churn (each
        attribute access creates a new wrapper) by using the underlying
        instance and function. The schedule configuration is part of the
        key so the same method registered at two intervals yields two plans.
        """
        job_func = self.job_func.func
        if isinstance(job_func, _WeakBoundCall):
            method = job_func._method_ref()
            if method is None:
                callable_id = ("dead", job_func._instance_id, job_func.__name__)
            else:
                callable_id = (
                    "bound",
                    id(method.__self__),
                    id(method.__func__),
                )
        elif hasattr(job_func, "__self__") and hasattr(job_func, "__func__"):
            callable_id = (
                "bound",
                id(job_func.__self__),
                id(job_func.__func__),
            )
        else:
            callable_id = ("func", id(job_func))
        return (
            self.scheduler,
            owner_label,
            callable_id,
            self.job_func.args,
            tuple(sorted(self.job_func.keywords.items())),
            self.interval,
            self.unit,
            self.latest,
            None if self.at_time is None else self.at_time.isoformat(),
            self.start_day,
        )

    @property
    def is_stale(self) -> bool:
        """
        ``True`` once the job belongs to a stopped round (older generation,
        explicit cancellation or a closed scheduler) or its owner object
        has gone away. A stale job can never be picked up again.
        """
        if self.scheduler is None:
            return True
        if self.scheduler.closed:
            return True
        if self.generation != self.scheduler.generation:
            return True
        if self.owner_is_weak and self.owner is None:
            return True
        return False

    @property
    def active(self) -> bool:
        """Inverse of :attr:`is_stale`."""
        return not self.is_stale

    @property
    def status(self) -> str:
        """
        Current registration state:

        * ``stale``     - retired round / dead owner, will never run again
        * ``due``       - active and its next run time has been reached
        * ``scheduled`` - active, already ran at least once and is queued
        * ``pending``   - active, registered but has never run yet
        """
        if self.is_stale:
            return "stale"
        if self.should_run:
            return "due"
        if self.last_run is not None:
            return "scheduled"
        return "pending"

    def registration_info(self) -> dict:
        """
        Serializable snapshot used by operational requests to match every
        registered plan to its owner and current state.
        """
        return {
            "name": self.name,
            "owner": self.owner_label,
            "owner_alive": self.owner is not None,
            "registration_key": self.registration_key,
            "status": self.status,
            "generation": self.generation,
            "interval": self.interval,
            "unit": self.unit,
            "last_run": self.last_run,
            "next_run": self.next_run,
            "tags": set(self.tags),
        }

    def __str__(self) -> str:
        if hasattr(self.job_func, "__name__"):
            job_func_name = self.job_func.__name__  # type: ignore
        else:
            job_func_name = repr(self.job_func)

        return ("Job(interval={}, unit={}, do={}, args={}, kwargs={})").format(
            self.interval,
            self.unit,
            job_func_name,
            "()" if self.job_func is None else self.job_func.args,
            "{}" if self.job_func is None else self.job_func.keywords,
        )

    def __repr__(self):
        def format_time(t):
            return t.strftime("%Y-%m-%d %H:%M:%S") if t else "[never]"

        def is_repr(j):
            return not isinstance(j, Job)

        timestats = "(last run: %s, next run: %s)" % (
            format_time(self.last_run),
            format_time(self.next_run),
        )

        if hasattr(self.job_func, "__name__"):
            job_func_name = self.job_func.__name__
        else:
            job_func_name = repr(self.job_func)

        if self.job_func is not None:
            args = [repr(x) if is_repr(x) else str(x) for x in self.job_func.args]
            kwargs = ["%s=%s" % (k, repr(v)) for k, v in self.job_func.keywords.items()]
            call_repr = job_func_name + "(" + ", ".join(args + kwargs) + ")"
        else:
            call_repr = "[None]"

        if self.at_time is not None:
            return "Every %s %s at %s do %s %s" % (
                self.interval,
                self.unit[:-1] if self.interval == 1 else self.unit,
                self.at_time,
                call_repr,
                timestats,
            )
        else:
            fmt = (
                "Every %(interval)s "
                + ("to %(latest)s " if self.latest is not None else "")
                + "%(unit)s do %(call_repr)s %(timestats)s"
            )

            return fmt % dict(
                interval=self.interval,
                latest=self.latest,
                unit=(self.unit[:-1] if self.interval == 1 else self.unit),
                call_repr=call_repr,
                timestats=timestats,
            )

    @property
    def second(self):
        if self.interval != 1:
            raise IntervalError("Use seconds instead of second")
        return self.seconds

    @property
    def seconds(self):
        self.unit = "seconds"
        return self

    @property
    def minute(self):
        if self.interval != 1:
            raise IntervalError("Use minutes instead of minute")
        return self.minutes

    @property
    def minutes(self):
        self.unit = "minutes"
        return self

    @property
    def hour(self):
        if self.interval != 1:
            raise IntervalError("Use hours instead of hour")
        return self.hours

    @property
    def hours(self):
        self.unit = "hours"
        return self

    @property
    def day(self):
        if self.interval != 1:
            raise IntervalError("Use days instead of day")
        return self.days

    @property
    def days(self):
        self.unit = "days"
        return self

    @property
    def week(self):
        if self.interval != 1:
            raise IntervalError("Use weeks instead of week")
        return self.weeks

    @property
    def weeks(self):
        self.unit = "weeks"
        return self

    @property
    def monday(self):
        if self.interval != 1:
            raise IntervalError(
                "Scheduling .monday() jobs is only allowed for weekly jobs. "
                "Using .monday() on a job scheduled to run every 2 or more weeks "
                "is not supported."
            )
        self.start_day = "monday"
        return self.weeks

    @property
    def tuesday(self):
        if self.interval != 1:
            raise IntervalError(
                "Scheduling .tuesday() jobs is only allowed for weekly jobs. "
                "Using .tuesday() on a job scheduled to run every 2 or more weeks "
                "is not supported."
            )
        self.start_day = "tuesday"
        return self.weeks

    @property
    def wednesday(self):
        if self.interval != 1:
            raise IntervalError(
                "Scheduling .wednesday() jobs is only allowed for weekly jobs. "
                "Using .wednesday() on a job scheduled to run every 2 or more weeks "
                "is not supported."
            )
        self.start_day = "wednesday"
        return self.weeks

    @property
    def thursday(self):
        if self.interval != 1:
            raise IntervalError(
                "Scheduling .thursday() jobs is only allowed for weekly jobs. "
                "Using .thursday() on a job scheduled to run every 2 or more weeks "
                "is not supported."
            )
        self.start_day = "thursday"
        return self.weeks

    @property
    def friday(self):
        if self.interval != 1:
            raise IntervalError(
                "Scheduling .friday() jobs is only allowed for weekly jobs. "
                "Using .friday() on a job scheduled to run every 2 or more weeks "
                "is not supported."
            )
        self.start_day = "friday"
        return self.weeks

    @property
    def saturday(self):
        if self.interval != 1:
            raise IntervalError(
                "Scheduling .saturday() jobs is only allowed for weekly jobs. "
                "Using .saturday() on a job scheduled to run every 2 or more weeks "
                "is not supported."
            )
        self.start_day = "saturday"
        return self.weeks

    @property
    def sunday(self):
        if self.interval != 1:
            raise IntervalError(
                "Scheduling .sunday() jobs is only allowed for weekly jobs. "
                "Using .sunday() on a job scheduled to run every 2 or more weeks "
                "is not supported."
            )
        self.start_day = "sunday"
        return self.weeks

    def tag(self, *tags: Hashable):
        """
        Tags the job with one or more unique identifiers.

        Tags must be hashable. Duplicate tags are discarded.

        :param tags: A unique list of ``Hashable`` tags.
        :return: The invoked job instance
        """
        if not all(isinstance(tag, Hashable) for tag in tags):
            raise TypeError("Tags must be hashable")
        self.tags.update(tags)
        return self

    def at(self, time_str: str, tz: Optional[str] = None):
        """
        Specify a particular time that the job should be run at.

        :param time_str: A string in one of the following formats:

            - For daily jobs -> `HH:MM:SS` or `HH:MM`
            - For hourly jobs -> `MM:SS` or `:MM`
            - For minute jobs -> `:SS`

            The format must make sense given how often the job is
            repeating; for example, a job that repeats every minute
            should not be given a string in the form `HH:MM:SS`. The
            difference between `:MM` and `:SS` is inferred from the
            selected time-unit (e.g. `every().hour.at(':30')` vs.
            `every().minute.at(':30')`).

        :param tz: The timezone that this timestamp refers to. Can be
            a string that can be parsed by pytz.timezone(), or a pytz.BaseTzInfo object

        :return: The invoked job instance
        """
        if self.unit not in ("days", "hours", "minutes") and not self.start_day:
            raise ScheduleValueError(
                "Invalid unit (valid units are `days`, `hours`, and `minutes`)"
            )

        if tz is not None:
            import pytz

            if isinstance(tz, str):
                self.at_time_zone = pytz.timezone(tz)  # type: ignore
            elif isinstance(tz, pytz.BaseTzInfo):
                self.at_time_zone = tz
            else:
                raise ScheduleValueError(
                    "Timezone must be string or pytz.timezone object"
                )

        if not isinstance(time_str, str):
            raise TypeError("at() should be passed a string")
        if self.unit == "days" or self.start_day:
            if not re.match(r"^[0-2]\d:[0-5]\d(:[0-5]\d)?$", time_str):
                raise ScheduleValueError(
                    "Invalid time format for a daily job (valid format is HH:MM(:SS)?)"
                )
        if self.unit == "hours":
            if not re.match(r"^([0-5]\d)?:[0-5]\d$", time_str):
                raise ScheduleValueError(
                    "Invalid time format for an hourly job (valid format is (MM)?:SS)"
                )

        if self.unit == "minutes":
            if not re.match(r"^:[0-5]\d$", time_str):
                raise ScheduleValueError(
                    "Invalid time format for a minutely job (valid format is :SS)"
                )
        time_values = time_str.split(":")
        hour: Union[str, int]
        minute: Union[str, int]
        second: Union[str, int]
        if len(time_values) == 3:
            hour, minute, second = time_values
        elif len(time_values) == 2 and self.unit == "minutes":
            hour = 0
            minute = 0
            _, second = time_values
        elif len(time_values) == 2 and self.unit == "hours" and len(time_values[0]):
            hour = 0
            minute, second = time_values
        else:
            hour, minute = time_values
            second = 0
        if self.unit == "days" or self.start_day:
            hour = int(hour)
            if not (0 <= hour <= 23):
                raise ScheduleValueError(
                    "Invalid number of hours ({} is not between 0 and 23)"
                )
        elif self.unit == "hours":
            hour = 0
        elif self.unit == "minutes":
            hour = 0
            minute = 0
        hour = int(hour)
        minute = int(minute)
        second = int(second)
        self.at_time = datetime.time(hour, minute, second)
        return self

    def to(self, latest: int):
        """
        Schedule the job to run at an irregular (randomized) interval.

        The job's interval will randomly vary from the value given
        to  `every` to `latest`. The range defined is inclusive on
        both ends. For example, `every(A).to(B).seconds` executes
        the job function every N seconds such that A <= N <= B.

        :param latest: Maximum interval between randomized job runs
        :return: The invoked job instance
        """
        self.latest = latest
        return self

    def until(
        self,
        until_time: Union[datetime.datetime, datetime.timedelta, datetime.time, str],
    ):
        """
        Schedule job to run until the specified moment.

        The job is canceled whenever the next run is calculated and it turns out the
        next run is after the until_time. The job is also canceled right before it runs,
        if the current time is after until_time. This latter case can happen when the
        the job was scheduled to run before until_time, but runs after until_time.

        If until_time is a moment in the past, ScheduleValueError is thrown.

        :param until_time: A moment in the future representing the latest time a job can
           be run. If only a time is supplied, the date is set to today.
           The following formats are accepted:

           - datetime.datetime
           - datetime.timedelta
           - datetime.time
           - String in one of the following formats: "%Y-%m-%d %H:%M:%S",
             "%Y-%m-%d %H:%M", "%Y-%m-%d", "%H:%M:%S", "%H:%M"
             as defined by strptime() behaviour. If an invalid string format is passed,
             ScheduleValueError is thrown.

        :return: The invoked job instance
        """

        if isinstance(until_time, datetime.datetime):
            self.cancel_after = until_time
        elif isinstance(until_time, datetime.timedelta):
            self.cancel_after = datetime.datetime.now() + until_time
        elif isinstance(until_time, datetime.time):
            self.cancel_after = datetime.datetime.combine(
                datetime.datetime.now(), until_time
            )
        elif isinstance(until_time, str):
            cancel_after = self._decode_datetimestr(
                until_time,
                [
                    "%Y-%m-%d %H:%M:%S",
                    "%Y-%m-%d %H:%M",
                    "%Y-%m-%d",
                    "%H:%M:%S",
                    "%H:%M",
                ],
            )
            if cancel_after is None:
                raise ScheduleValueError("Invalid string format for until()")
            if "-" not in until_time:
                # the until_time is a time-only format. Set the date to today
                now = datetime.datetime.now()
                cancel_after = cancel_after.replace(
                    year=now.year, month=now.month, day=now.day
                )
            self.cancel_after = cancel_after
        else:
            raise TypeError(
                "until() takes a string, datetime.datetime, datetime.timedelta, "
                "datetime.time parameter"
            )
        if self.cancel_after < datetime.datetime.now():
            raise ScheduleValueError(
                "Cannot schedule a job to run until a time in the past"
            )
        return self

    def do(
        self,
        job_func: Callable,
        *args,
        owner: object = None,
        replace: bool = False,
        **kwargs,
    ):
        """
        Specifies the job_func that should be called every time the
        job runs.

        Any additional arguments are passed on to job_func when
        the job runs.

        :param job_func: The function to be scheduled
        :param owner: Optional owning object (or the bound method itself).
            When provided, repeated registrations of the same owner /
            callable / arguments combination do not create extra active
            plans: the existing job is returned. The owner is referenced
            weakly so retired instances drop out of the scheduler by
            themselves.
        :param replace: When ``True`` and an owner-based plan with the same
            identity already exists, cancel it and register this job in its
            place. Use this for the "reset after failure" case so the count
            of active plans never grows.
        :return: The invoked job instance
        """
        if owner is not None and hasattr(
            job_func, "__self__"
        ) and hasattr(job_func, "__func__"):
            # Avoid the strong reference a partial would keep on the owner.
            job_func = _WeakBoundCall(
                job_func,
                "{}.{}".format(
                    type(job_func.__self__).__name__,
                    job_func.__func__.__name__,
                ),
            )
        self.job_func = functools.partial(job_func, *args, **kwargs)
        functools.update_wrapper(self.job_func, job_func)
        self._schedule_next_run()
        if self.scheduler is None:
            raise ScheduleError(
                "Unable to a add job to schedule. "
                "Job is not associated with an scheduler"
            )
        return self.scheduler.register_job(self, owner=owner, replace=replace)

    @property
    def should_run(self) -> bool:
        """
        :return: ``True`` if the job should be run now.
        """
        if self.is_stale:
            # A plan from a stopped round or a dead owner must never be
            # picked up again, regardless of its next_run timestamp.
            return False
        assert self.next_run is not None, "must run _schedule_next_run before"
        return datetime.datetime.now() >= self.next_run

    def run(self):
        """
        Run the job and immediately reschedule it.
        If the job's deadline is reached (configured using .until()), the job is not
        run and CancelJob is returned immediately. If the next scheduled run exceeds
        the job's deadline, CancelJob is returned after the execution. In this latter
        case CancelJob takes priority over any other returned value.

        :return: The return value returned by the `job_func`, or CancelJob if the job's
                 deadline is reached.

        """
        if self.is_stale:
            logger.debug("Skipping stale job %s", self)
            return CancelJob

        if self._is_overdue(datetime.datetime.now()):
            logger.debug("Cancelling job %s", self)
            return CancelJob

        logger.debug("Running job %s", self)
        ret = self.job_func()
        self.last_run = datetime.datetime.now()
        self._schedule_next_run()

        if self._is_overdue(self.next_run):
            logger.debug("Cancelling job %s", self)
            return CancelJob
        return ret

    def _schedule_next_run(self) -> None:
        """
        Compute the instant when this job should run next.
        """
        if self.unit not in ("seconds", "minutes", "hours", "days", "weeks"):
            raise ScheduleValueError(
                "Invalid unit (valid units are `seconds`, `minutes`, `hours`, "
                "`days`, and `weeks`)"
            )
        if self.latest is not None:
            if not (self.latest >= self.interval):
                raise ScheduleError("`latest` is greater than `interval`")
            interval = random.randint(self.interval, self.latest)
        else:
            interval = self.interval

        # Do all computation in the context of the requested timezone
        now = datetime.datetime.now(self.at_time_zone)

        next_run = now

        if self.start_day is not None:
            if self.unit != "weeks":
                raise ScheduleValueError("`unit` should be 'weeks'")
            next_run = _move_to_next_weekday(next_run, self.start_day)

        if self.at_time is not None:
            next_run = self._move_to_at_time(next_run)

        period = datetime.timedelta(**{self.unit: interval})
        if interval != 1:
            next_run += period

        while next_run <= now:
            next_run += period

        next_run = self._correct_utc_offset(
            next_run, fixate_time=(self.at_time is not None)
        )

        # To keep the api consistent with older versions, we have to set the 'next_run' to a naive timestamp in the local timezone.
        # Because we want to stay backwards compatible with older versions.
        if self.at_time_zone is not None:
            # Convert back to the local timezone
            next_run = next_run.astimezone()

            next_run = next_run.replace(tzinfo=None)

        self.next_run = next_run

    def _move_to_at_time(self, moment: datetime.datetime) -> datetime.datetime:
        """
        Takes a datetime and moves the time-component to the job's at_time.
        """
        if self.at_time is None:
            return moment

        kwargs = {"second": self.at_time.second, "microsecond": 0}

        if self.unit == "days" or self.start_day is not None:
            kwargs["hour"] = self.at_time.hour

        if self.unit in ["days", "hours"] or self.start_day is not None:
            kwargs["minute"] = self.at_time.minute

        moment = moment.replace(**kwargs)  # type: ignore

        # When we set the time elements, we might end up in a different UTC-offset than the current offset.
        # This happens when we cross into or out of daylight saving time.
        moment = self._correct_utc_offset(moment, fixate_time=True)

        return moment

    def _correct_utc_offset(
        self, moment: datetime.datetime, fixate_time: bool
    ) -> datetime.datetime:
        """
        Given a datetime, corrects any mistakes in the utc offset.
        This is similar to pytz' normalize, but adds the ability to attempt
        keeping the time-component at the same hour/minute/second.
        """
        if self.at_time_zone is None:
            return moment
        # Normalize corrects the utc-offset to match the timezone
        # For example: When a date&time&offset does not exist within a timezone,
        # the normalization will change the utc-offset to where it is valid.
        # It does this while keeping the moment in time the same, by moving the
        # time component opposite of the utc-change.
        offset_before_normalize = moment.utcoffset()
        moment = self.at_time_zone.normalize(moment)
        offset_after_normalize = moment.utcoffset()

        if offset_before_normalize == offset_after_normalize:
            # There was no change in the utc-offset, datetime didn't change.
            return moment

        # The utc-offset and time-component has changed

        if not fixate_time:
            # No need to fixate the time.
            return moment

        offset_diff = offset_after_normalize - offset_before_normalize

        # Adjust the time to reset the date-time to have the same HH:mm components
        moment -= offset_diff

        # Check if moving the timestamp back by the utc-offset-difference made it end up
        # in a moment that does not exist within the current timezone/utc-offset
        re_normalized_offset = self.at_time_zone.normalize(moment).utcoffset()
        if re_normalized_offset != offset_after_normalize:
            # We ended up in a DST Gap. The requested 'at' time does not exist
            # within the current timezone/utc-offset. As a best effort, we will
            # schedule the job 1 offset later than possible.
            # For example, if 02:23 does not exist (because DST moves from 02:00
            # to 03:00), this will schedule the job at 03:23.
            moment += offset_diff
        return moment

    def _is_overdue(self, when: datetime.datetime):
        return self.cancel_after is not None and when > self.cancel_after

    def _decode_datetimestr(
        self, datetime_str: str, formats: List[str]
    ) -> Optional[datetime.datetime]:
        for f in formats:
            try:
                return datetime.datetime.strptime(datetime_str, f)
            except ValueError:
                pass
        return None


# The following methods are shortcuts for not having to
# create a Scheduler instance:

#: Default :class:`Scheduler <Scheduler>` object
default_scheduler = Scheduler()

#: Default :class:`Jobs <Job>` list
jobs = default_scheduler.jobs  # todo: should this be a copy, e.g. jobs()?


def every(interval: int = 1) -> Job:
    """Calls :meth:`every <Scheduler.every>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    return default_scheduler.every(interval)


def run_pending() -> None:
    """Calls :meth:`run_pending <Scheduler.run_pending>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    default_scheduler.run_pending()


def run_all(delay_seconds: int = 0) -> None:
    """Calls :meth:`run_all <Scheduler.run_all>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    default_scheduler.run_all(delay_seconds=delay_seconds)


def get_jobs(tag: Optional[Hashable] = None) -> List[Job]:
    """Calls :meth:`get_jobs <Scheduler.get_jobs>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    return default_scheduler.get_jobs(tag)


def clear(tag: Optional[Hashable] = None) -> None:
    """Calls :meth:`clear <Scheduler.clear>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    default_scheduler.clear(tag)


def cancel_job(job: Job) -> None:
    """Calls :meth:`cancel_job <Scheduler.cancel_job>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    default_scheduler.cancel_job(job)


def next_run(tag: Optional[Hashable] = None) -> Optional[datetime.datetime]:
    """Calls :meth:`next_run <Scheduler.next_run>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    return default_scheduler.get_next_run(tag)


def idle_seconds() -> Optional[float]:
    """Calls :meth:`idle_seconds <Scheduler.idle_seconds>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    return default_scheduler.idle_seconds


def get_registrations(tag: Optional[Hashable] = None) -> List[dict]:
    """Calls :meth:`get_registrations <Scheduler.get_registrations>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    return default_scheduler.get_registrations(tag)


def scheduler_metrics() -> dict:
    """Calls :attr:`metrics <Scheduler.metrics>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    return default_scheduler.metrics


def repeat(job, *args, **kwargs):
    """
    Decorator to schedule a new periodic job.

    Any additional arguments are passed on to the decorated function
    when the job runs.

    :param job: a :class:`Jobs <Job>`
    """

    def _schedule_decorator(decorated_function):
        job.do(decorated_function, *args, **kwargs)
        return decorated_function

    return _schedule_decorator


def _move_to_next_weekday(moment: datetime.datetime, weekday: str):
    """
    Move the given timestamp to the nearest given weekday. May be this week
    or next week. If the timestamp is already at the given weekday, it is not
    moved.
    """
    weekday_index = _weekday_index(weekday)

    days_ahead = weekday_index - moment.weekday()
    if days_ahead < 0:
        # Target day already happened this week, move to next week
        days_ahead += 7
    return moment + datetime.timedelta(days=days_ahead)


def _weekday_index(day: str) -> int:
    weekdays = (
        "monday",
        "tuesday",
        "wednesday",
        "thursday",
        "friday",
        "saturday",
        "sunday",
    )
    if day not in weekdays:
        raise ScheduleValueError(
            "Invalid start day (valid start days are {})".format(weekdays)
        )
    return weekdays.index(day)
