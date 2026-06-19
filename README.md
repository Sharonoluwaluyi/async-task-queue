# async-task-queue

A production-grade distributed async task queue backed by Redis, built with Python's `asyncio`. Features priority scheduling, configurable worker pools, exponential backoff retries with jitter, and delayed/periodic task execution.

## Features

- **Priority Scheduling**: Four priority levels (CRITICAL, HIGH, NORMAL, LOW) with `heapq`-based in-memory ordering before Redis push
- **Redis Backend**: Reliable broker using `redis.asyncio` with sorted sets for priority queues
- **Worker Pool**: Configurable concurrency with graceful shutdown and lifecycle hooks (`on_start`, `on_success`, `on_failure`)
- **Retry Logic**: Exponential backoff with jitter, configurable `max_retries` per task
- **Scheduler**: Delayed task execution and cron-like periodic tasks via `asyncio`
- **Dead Letter Queue**: Failed tasks that exhaust retries are moved to a DLQ

## Installation

```bash
pip install -r requirements.txt
```

Requires a running Redis instance at `redis://localhost:6379`.

## Quick Start

```bash
python main.py
```

## Architecture

```
main.py
  └── TaskScheduler        # Delayed / periodic task dispatch
  └── WorkerPool           # Async concurrency manager
        └── Worker         # Lifecycle: on_start → execute → on_success/on_failure
              └── RedisBroker  # enqueue / dequeue / acknowledge / reject
                    └── PriorityQueue  # heapq ordering → Redis sorted set
```

## Project Structure

```
async-task-queue/
├── async_task_queue/
│   ├── __init__.py
│   ├── broker.py
│   ├── exceptions.py
│   ├── queue.py
│   ├── scheduler.py
│   ├── task.py
│   └── worker.py
├── main.py
├── requirements.txt
└── README.md
```
