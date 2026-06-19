from __future__ import annotations

import asyncio
import logging
import random
import sys

from async_task_queue import (
    Priority,
    RedisBroker,
    Task,
    TaskScheduler,
    TaskStatus,
    WorkerPool,
    broker_context,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%H:%M:%S",
    stream=sys.stdout,
)

logger = logging.getLogger("main")

REDIS_URL = "redis://localhost:6379"

TASK_REGISTRY: dict[str, object] = {}


def make_task(
    name: str,
    payload: dict,
    priority: Priority = Priority.NORMAL,
    max_retries: int = 3,
) -> Task:
    return Task(name=name, payload=payload, priority=priority, max_retries=max_retries)


async def handle_task(task: Task) -> None:
    handlers = {
        "send_email": _handle_send_email,
        "process_payment": _handle_process_payment,
        "resize_image": _handle_resize_image,
        "send_push_notification": _handle_push_notification,
        "generate_report": _handle_generate_report,
        "flaky_task": _handle_flaky_task,
    }
    handler = handlers.get(task.name)
    if handler is None:
        raise ValueError(f"Unknown task: {task.name!r}")
    await handler(task)


async def _handle_send_email(task: Task) -> None:
    await asyncio.sleep(random.uniform(0.05, 0.15))
    logger.info(
        "  ✉  Sent email to %s — subject: %s",
        task.payload.get("to"),
        task.payload.get("subject"),
    )


async def _handle_process_payment(task: Task) -> None:
    await asyncio.sleep(random.uniform(0.1, 0.3))
    amount = task.payload.get("amount", 0)
    currency = task.payload.get("currency", "USD")
    logger.info("  💳  Processed payment %.2f %s", amount, currency)


async def _handle_resize_image(task: Task) -> None:
    await asyncio.sleep(random.uniform(0.2, 0.5))
    logger.info(
        "  🖼  Resized image '%s' to %sx%s",
        task.payload.get("src"),
        task.payload.get("width"),
        task.payload.get("height"),
    )


async def _handle_push_notification(task: Task) -> None:
    await asyncio.sleep(random.uniform(0.02, 0.1))
    logger.info(
        "  🔔  Push notification to device %s: %s",
        task.payload.get("device_id"),
        task.payload.get("message"),
    )


async def _handle_generate_report(task: Task) -> None:
    await asyncio.sleep(random.uniform(0.3, 0.8))
    logger.info(
        "  📊  Generated report '%s' for period %s",
        task.payload.get("report_type"),
        task.payload.get("period"),
    )


async def _handle_flaky_task(task: Task) -> None:
    if task.retry_count < 2:
        raise RuntimeError(f"Simulated transient failure (attempt {task.retry_count + 1})")
    await asyncio.sleep(0.05)
    logger.info("  ✅  Flaky task succeeded on attempt %d", task.retry_count + 1)


async def on_start_hook(task: Task) -> None:
    logger.debug("→ Starting task %s (%s) [%s]", task.id[:8], task.name, task.priority.name)


async def on_success_hook(task: Task) -> None:
    logger.debug("✓ Task %s (%s) completed", task.id[:8], task.name)


async def on_failure_hook(task: Task) -> None:
    if task.status == TaskStatus.DEAD:
        logger.error("✗ Task %s (%s) permanently failed: %s", task.id[:8], task.name, task.error)
    else:
        logger.warning(
            "↻ Task %s (%s) will retry (%d/%d)",
            task.id[:8],
            task.name,
            task.retry_count,
            task.max_retries,
        )


def build_demo_tasks() -> list[Task]:
    return [
        make_task(
            "process_payment",
            {"amount": 299.99, "currency": "USD", "order_id": "ord-001"},
            priority=Priority.CRITICAL,
        ),
        make_task(
            "process_payment",
            {"amount": 14.99, "currency": "EUR", "order_id": "ord-002"},
            priority=Priority.CRITICAL,
        ),
        make_task(
            "send_push_notification",
            {"device_id": "dev-abc123", "message": "Your order has shipped!"},
            priority=Priority.HIGH,
        ),
        make_task(
            "send_push_notification",
            {"device_id": "dev-xyz789", "message": "Flash sale: 50% off today!"},
            priority=Priority.HIGH,
        ),
        make_task(
            "send_email",
            {"to": "alice@example.com", "subject": "Welcome to the platform"},
            priority=Priority.NORMAL,
        ),
        make_task(
            "send_email",
            {"to": "bob@example.com", "subject": "Your weekly digest"},
            priority=Priority.NORMAL,
        ),
        make_task(
            "send_email",
            {"to": "carol@example.com", "subject": "Password reset request"},
            priority=Priority.NORMAL,
        ),
        make_task(
            "resize_image",
            {"src": "uploads/photo_001.jpg", "width": 800, "height": 600},
            priority=Priority.LOW,
        ),
        make_task(
            "resize_image",
            {"src": "uploads/avatar_023.png", "width": 128, "height": 128},
            priority=Priority.LOW,
        ),
        make_task(
            "generate_report",
            {"report_type": "monthly_revenue", "period": "2024-04"},
            priority=Priority.LOW,
        ),
        make_task(
            "flaky_task",
            {"purpose": "demonstrate retry + exponential backoff"},
            priority=Priority.NORMAL,
            max_retries=3,
        ),
    ]


async def demo_delayed_tasks(broker: RedisBroker, scheduler: TaskScheduler) -> None:
    delayed = make_task(
        "send_email",
        {"to": "delayed@example.com", "subject": "This arrived 2 seconds late"},
        priority=Priority.NORMAL,
    )
    await scheduler.schedule_delayed(delayed, delay=2.0)
    logger.info("Scheduled a delayed email task (fires in 2s)")


def register_periodic_tasks(broker: RedisBroker, scheduler: TaskScheduler) -> None:
    def heartbeat_factory() -> Task:
        return make_task(
            "send_push_notification",
            {"device_id": "monitor-001", "message": "Heartbeat ping"},
            priority=Priority.LOW,
        )

    scheduler.register_periodic(
        name="heartbeat",
        interval=5.0,
        factory=heartbeat_factory,
        priority=Priority.LOW,
    )


async def print_stats(broker: RedisBroker) -> None:
    queue_len = await broker.get_queue_length()
    dlq_len = await broker.get_dlq_length()
    logger.info("Queue length: %d | DLQ length: %d", queue_len, dlq_len)


async def main() -> None:
    logger.info("=== async-task-queue demo ===")

    async with broker_context(url=REDIS_URL) as broker:
        scheduler = TaskScheduler(broker=broker, tick_interval=0.5)

        register_periodic_tasks(broker, scheduler)
        await scheduler.start()

        tasks = build_demo_tasks()
        logger.info("Enqueuing %d tasks…", len(tasks))
        for task in tasks:
            await broker.enqueue(task)
        logger.info("All tasks enqueued")

        await demo_delayed_tasks(broker, scheduler)

        await print_stats(broker)

        pool = WorkerPool(
            broker=broker,
            handler=handle_task,
            concurrency=4,
            on_start=on_start_hook,
            on_success=on_success_hook,
            on_failure=on_failure_hook,
            poll_interval=0.1,
        )

        logger.info("Starting worker pool (concurrency=4)…")
        await pool.run_until_complete(drain_timeout=30.0, grace_period=5.0)

        await scheduler.stop()

        await print_stats(broker)

    logger.info("=== demo complete ===")


if __name__ == "__main__":
    try:
        import uvloop

        uvloop.run(main())
    except ImportError:
        asyncio.run(main())
