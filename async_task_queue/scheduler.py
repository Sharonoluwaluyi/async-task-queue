from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from .broker import AbstractBroker
from .exceptions import SchedulerError
from .task import Priority, Task

logger = logging.getLogger(__name__)

TaskFactory = Callable[[], Task]


@dataclass
class PeriodicJob:
    name: str
    interval: float
    factory: TaskFactory
    priority: Priority = Priority.NORMAL
    _next_run: float = field(default=0.0, init=False)

    def is_due(self, now: float) -> bool:
        return now >= self._next_run

    def schedule_next(self, now: float) -> None:
        self._next_run = now + self.interval


@dataclass
class DelayedTask:
    task: Task
    run_at: float


class TaskScheduler:
    def __init__(self, broker: AbstractBroker, tick_interval: float = 0.5) -> None:
        self._broker = broker
        self._tick_interval = tick_interval
        self._periodic_jobs: list[PeriodicJob] = []
        self._delayed_queue: list[DelayedTask] = []
        self._shutdown_event: asyncio.Event = asyncio.Event()
        self._loop_task: asyncio.Task | None = None

    def register_periodic(
        self,
        name: str,
        interval: float,
        factory: TaskFactory,
        priority: Priority = Priority.NORMAL,
    ) -> None:
        job = PeriodicJob(name=name, interval=interval, factory=factory, priority=priority)
        job._next_run = asyncio.get_event_loop().time()
        self._periodic_jobs.append(job)
        logger.info("Registered periodic job '%s' every %.1fs", name, interval)

    async def schedule_delayed(self, task: Task, delay: float) -> None:
        if delay < 0:
            raise SchedulerError(f"delay must be non-negative, got {delay}")
        run_at = asyncio.get_event_loop().time() + delay
        task.scheduled_at = datetime.now(timezone.utc) + timedelta(seconds=delay)
        self._delayed_queue.append(DelayedTask(task=task, run_at=run_at))
        self._delayed_queue.sort(key=lambda d: d.run_at)
        logger.info(
            "Scheduled delayed task '%s' (id=%s) in %.2fs",
            task.name,
            task.id,
            delay,
        )

    async def start(self) -> None:
        self._shutdown_event.clear()
        self._loop_task = asyncio.create_task(self._run())
        logger.info("TaskScheduler started")

    async def stop(self) -> None:
        self._shutdown_event.set()
        if self._loop_task:
            try:
                await asyncio.wait_for(self._loop_task, timeout=5.0)
            except asyncio.TimeoutError:
                self._loop_task.cancel()
                await asyncio.gather(self._loop_task, return_exceptions=True)
        logger.info("TaskScheduler stopped")

    async def _run(self) -> None:
        while not self._shutdown_event.is_set():
            now = asyncio.get_event_loop().time()
            await self._dispatch_delayed(now)
            await self._dispatch_periodic(now)
            await asyncio.sleep(self._tick_interval)

    async def _dispatch_delayed(self, now: float) -> None:
        while self._delayed_queue and self._delayed_queue[0].run_at <= now:
            entry = self._delayed_queue.pop(0)
            try:
                await self._broker.enqueue(entry.task)
                logger.info(
                    "Dispatched delayed task '%s' (id=%s)",
                    entry.task.name,
                    entry.task.id,
                )
            except Exception as exc:
                logger.error(
                    "Failed to dispatch delayed task '%s': %s",
                    entry.task.name,
                    exc,
                )

    async def _dispatch_periodic(self, now: float) -> None:
        for job in self._periodic_jobs:
            if job.is_due(now):
                job.schedule_next(now)
                try:
                    task = job.factory()
                    await self._broker.enqueue(task)
                    logger.info(
                        "Dispatched periodic task '%s' (id=%s)",
                        task.name,
                        task.id,
                    )
                except Exception as exc:
                    logger.error(
                        "Failed to dispatch periodic job '%s': %s",
                        job.name,
                        exc,
                    )

    def pending_delayed_count(self) -> int:
        return len(self._delayed_queue)

    def periodic_job_count(self) -> int:
        return len(self._periodic_jobs)


class CronScheduler(TaskScheduler):
    def __init__(self, broker: AbstractBroker, tick_interval: float = 1.0) -> None:
        super().__init__(broker, tick_interval)
        self._cron_jobs: list[tuple[Any, TaskFactory]] = []

    def register_cron(self, expression: str, factory: TaskFactory) -> None:
        try:
            from croniter import croniter

            cron = croniter(expression, datetime.now(timezone.utc))
            self._cron_jobs.append((cron, factory))
            logger.info("Registered cron job '%s'", expression)
        except ImportError as exc:
            raise SchedulerError(
                "croniter is required for cron scheduling — pip install croniter"
            ) from exc

    async def _dispatch_periodic(self, now: float) -> None:
        await super()._dispatch_periodic(now)
        wall_now = datetime.now(timezone.utc)
        for cron, factory in self._cron_jobs:
            prev = cron.get_prev(datetime)
            delta = (wall_now - prev.replace(tzinfo=timezone.utc)).total_seconds()
            if 0 <= delta < self._tick_interval * 2:
                try:
                    task = factory()
                    await self._broker.enqueue(task)
                    logger.info("Dispatched cron task '%s' (id=%s)", task.name, task.id)
                except Exception as exc:
                    logger.error("Failed to dispatch cron task: %s", exc)
