from __future__ import annotations

import asyncio
import logging
from typing import Awaitable, Callable, Protocol, TypeVar

from .broker import AbstractBroker
from .exceptions import TaskMaxRetriesExceeded, WorkerShutdownError
from .task import Task, TaskStatus

logger = logging.getLogger(__name__)

TaskHandler = Callable[[Task], Awaitable[None]]
HookFn = Callable[[Task], Awaitable[None]]

T = TypeVar("T")


class TaskHandlerProtocol(Protocol):
    async def __call__(self, task: Task) -> None: ...


async def _noop_hook(task: Task) -> None:
    return


class Worker:
    def __init__(
        self,
        worker_id: str,
        broker: AbstractBroker,
        handler: TaskHandlerProtocol,
        on_start: HookFn = _noop_hook,
        on_success: HookFn = _noop_hook,
        on_failure: HookFn = _noop_hook,
        poll_interval: float = 0.1,
    ) -> None:
        self.worker_id = worker_id
        self._broker = broker
        self._handler = handler
        self._on_start = on_start
        self._on_success = on_success
        self._on_failure = on_failure
        self._poll_interval = poll_interval
        self._running = False
        self._current_task: Task | None = None

    async def start(self, shutdown_event: asyncio.Event) -> None:
        self._running = True
        logger.info("Worker %s started", self.worker_id)
        while not shutdown_event.is_set():
            task = await self._broker.dequeue(timeout=self._poll_interval)
            if task is None:
                await asyncio.sleep(self._poll_interval)
                continue
            await self._process(task)
        self._running = False
        logger.info("Worker %s stopped", self.worker_id)

    async def _process(self, task: Task) -> None:
        self._current_task = task
        task.mark_running()
        try:
            await self._on_start(task)
            await self._handler(task)
            task.mark_completed()
            await self._broker.acknowledge(task)
            await self._on_success(task)
            logger.info(
                "Worker %s completed task %s (%s)",
                self.worker_id,
                task.id,
                task.name,
            )
        except Exception as exc:
            error_msg = str(exc)
            task.mark_failed(error_msg)
            logger.warning(
                "Worker %s failed task %s (%s): %s",
                self.worker_id,
                task.id,
                task.name,
                error_msg,
            )
            if task.status == TaskStatus.DEAD:
                try:
                    await self._broker.move_to_dlq(task)
                except Exception:
                    pass
                raise TaskMaxRetriesExceeded(task.id, task.max_retries) from exc
            else:
                delay = task.next_retry_delay()
                logger.info(
                    "Worker %s retrying task %s in %.2fs (attempt %d/%d)",
                    self.worker_id,
                    task.id,
                    delay,
                    task.retry_count,
                    task.max_retries,
                )
                await asyncio.sleep(delay)
                await self._broker.reject(task)
            await self._on_failure(task)
        finally:
            self._current_task = None

    @property
    def is_running(self) -> bool:
        return self._running

    @property
    def current_task(self) -> Task | None:
        return self._current_task


class WorkerPool:
    def __init__(
        self,
        broker: AbstractBroker,
        handler: TaskHandlerProtocol,
        concurrency: int = 4,
        on_start: HookFn = _noop_hook,
        on_success: HookFn = _noop_hook,
        on_failure: HookFn = _noop_hook,
        poll_interval: float = 0.1,
    ) -> None:
        if concurrency < 1:
            raise ValueError("concurrency must be >= 1")
        self._broker = broker
        self._handler = handler
        self._concurrency = concurrency
        self._on_start = on_start
        self._on_success = on_success
        self._on_failure = on_failure
        self._poll_interval = poll_interval
        self._shutdown_event: asyncio.Event = asyncio.Event()
        self._workers: list[Worker] = []
        self._tasks: list[asyncio.Task] = []

    def _build_workers(self) -> list[Worker]:
        return [
            Worker(
                worker_id=f"worker-{i}",
                broker=self._broker,
                handler=self._handler,
                on_start=self._on_start,
                on_success=self._on_success,
                on_failure=self._on_failure,
                poll_interval=self._poll_interval,
            )
            for i in range(self._concurrency)
        ]

    async def start(self) -> None:
        self._shutdown_event.clear()
        self._workers = self._build_workers()
        self._tasks = [
            asyncio.create_task(worker.start(self._shutdown_event))
            for worker in self._workers
        ]
        logger.info("WorkerPool started with %d workers", self._concurrency)

    async def shutdown(self, grace_period: float = 5.0) -> None:
        logger.info("WorkerPool shutting down (grace=%.1fs)…", grace_period)
        self._shutdown_event.set()
        try:
            await asyncio.wait_for(
                asyncio.gather(*self._tasks, return_exceptions=True),
                timeout=grace_period,
            )
        except asyncio.TimeoutError:
            logger.warning("WorkerPool grace period expired — cancelling workers")
            for t in self._tasks:
                t.cancel()
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        self._workers.clear()
        logger.info("WorkerPool stopped")

    async def run_until_complete(
        self,
        drain_timeout: float = 30.0,
        grace_period: float = 5.0,
    ) -> None:
        await self.start()
        try:
            deadline = asyncio.get_event_loop().time() + drain_timeout
            while asyncio.get_event_loop().time() < deadline:
                length = await self._broker.get_queue_length()
                if length == 0 and not any(w.current_task for w in self._workers):
                    break
                await asyncio.sleep(0.2)
        finally:
            await self.shutdown(grace_period=grace_period)

    @property
    def worker_count(self) -> int:
        return len(self._workers)

    @property
    def active_tasks(self) -> list[Task]:
        return [w.current_task for w in self._workers if w.current_task is not None]
