from __future__ import annotations

import time
from abc import ABC, abstractmethod
from contextlib import asynccontextmanager
from typing import AsyncIterator

import redis.asyncio as aioredis

from .exceptions import BrokerConnectionError, BrokerOperationError
from .queue import PriorityQueue
from .task import Task

QUEUE_KEY = "atq:queue"
PROCESSING_KEY = "atq:processing"
DLQ_KEY = "atq:dlq"
TASK_HASH_KEY = "atq:tasks"


class AbstractBroker(ABC):
    @abstractmethod
    async def enqueue(self, task: Task) -> None: ...

    @abstractmethod
    async def dequeue(self, timeout: float = 0) -> Task | None: ...

    @abstractmethod
    async def acknowledge(self, task: Task) -> None: ...

    @abstractmethod
    async def reject(self, task: Task) -> None: ...

    @abstractmethod
    async def get_queue_length(self) -> int: ...

    @abstractmethod
    async def move_to_dlq(self, task: Task) -> None: ...

    @abstractmethod
    async def close(self) -> None: ...


class RedisBroker(AbstractBroker):
    def __init__(
        self,
        url: str = "redis://localhost:6379",
        queue_key: str = QUEUE_KEY,
        processing_key: str = PROCESSING_KEY,
        dlq_key: str = DLQ_KEY,
        task_hash_key: str = TASK_HASH_KEY,
        buffer_size: int = 100,
    ) -> None:
        self._url = url
        self._queue_key = queue_key
        self._processing_key = processing_key
        self._dlq_key = dlq_key
        self._task_hash_key = task_hash_key
        self._buffer_size = buffer_size
        self._redis: aioredis.Redis | None = None
        self._local_buffer: PriorityQueue[Task] = PriorityQueue()

    async def connect(self) -> None:
        try:
            self._redis = aioredis.from_url(
                self._url,
                encoding="utf-8",
                decode_responses=True,
            )
            await self._redis.ping()
        except Exception as exc:
            raise BrokerConnectionError(self._url, str(exc)) from exc

    async def close(self) -> None:
        if self._redis:
            await self._redis.aclose()
            self._redis = None

    def _score_for(self, task: Task) -> float:
        return float(task.priority) * 1e12 + task.created_at.timestamp()

    async def enqueue(self, task: Task) -> None:
        self._assert_connected()
        self._local_buffer.push(task)
        if len(self._local_buffer) >= self._buffer_size:
            await self._flush_buffer()
        else:
            await self._push_single(task)
            self._local_buffer.pop()

    async def _push_single(self, task: Task) -> None:
        try:
            score = self._score_for(task)
            serialized = task.serialize()
            async with self._redis.pipeline(transaction=True) as pipe:
                pipe.zadd(self._queue_key, {task.id: score})
                pipe.hset(self._task_hash_key, task.id, serialized)
                await pipe.execute()
        except Exception as exc:
            raise BrokerOperationError(f"enqueue failed: {exc}") from exc

    async def _flush_buffer(self) -> None:
        tasks = self._local_buffer.drain()
        try:
            async with self._redis.pipeline(transaction=True) as pipe:
                score_map: dict[str, float] = {}
                for task in tasks:
                    score_map[task.id] = self._score_for(task)
                    pipe.hset(self._task_hash_key, task.id, task.serialize())
                pipe.zadd(self._queue_key, score_map)
                await pipe.execute()
        except Exception as exc:
            for task in tasks:
                self._local_buffer.push(task)
            raise BrokerOperationError(f"flush failed: {exc}") from exc

    async def dequeue(self, timeout: float = 0) -> Task | None:
        self._assert_connected()
        deadline = time.monotonic() + timeout if timeout > 0 else None
        while True:
            try:
                result = await self._redis.zpopmin(self._queue_key, count=1)
                if result:
                    task_id, _ = result[0]
                    raw = await self._redis.hget(self._task_hash_key, task_id)
                    if raw:
                        task = Task.deserialize(raw)
                        await self._redis.hset(
                            self._processing_key, task.id, task.serialize()
                        )
                        return task
                if deadline is None or time.monotonic() >= deadline:
                    return None
                await self._sleep_briefly()
            except Exception as exc:
                raise BrokerOperationError(f"dequeue failed: {exc}") from exc

    async def _sleep_briefly(self) -> None:
        import asyncio

        await asyncio.sleep(0.05)

    async def acknowledge(self, task: Task) -> None:
        self._assert_connected()
        try:
            async with self._redis.pipeline(transaction=True) as pipe:
                pipe.hdel(self._processing_key, task.id)
                pipe.hdel(self._task_hash_key, task.id)
                await pipe.execute()
        except Exception as exc:
            raise BrokerOperationError(f"acknowledge failed: {exc}") from exc

    async def reject(self, task: Task) -> None:
        self._assert_connected()
        try:
            async with self._redis.pipeline(transaction=True) as pipe:
                pipe.hdel(self._processing_key, task.id)
                if task.is_retriable():
                    score = self._score_for(task)
                    pipe.zadd(self._queue_key, {task.id: score})
                    pipe.hset(self._task_hash_key, task.id, task.serialize())
                else:
                    await self.move_to_dlq(task)
                await pipe.execute()
        except Exception as exc:
            raise BrokerOperationError(f"reject failed: {exc}") from exc

    async def move_to_dlq(self, task: Task) -> None:
        self._assert_connected()
        try:
            async with self._redis.pipeline(transaction=True) as pipe:
                pipe.hdel(self._processing_key, task.id)
                pipe.hdel(self._task_hash_key, task.id)
                pipe.hset(self._dlq_key, task.id, task.serialize())
                await pipe.execute()
        except Exception as exc:
            raise BrokerOperationError(f"move_to_dlq failed: {exc}") from exc

    async def get_queue_length(self) -> int:
        self._assert_connected()
        try:
            return await self._redis.zcard(self._queue_key)
        except Exception as exc:
            raise BrokerOperationError(f"get_queue_length failed: {exc}") from exc

    async def get_dlq_length(self) -> int:
        self._assert_connected()
        try:
            return await self._redis.hlen(self._dlq_key)
        except Exception as exc:
            raise BrokerOperationError(f"get_dlq_length failed: {exc}") from exc

    def _assert_connected(self) -> None:
        if self._redis is None:
            raise BrokerConnectionError(self._url, "not connected — call connect() first")


@asynccontextmanager
async def broker_context(url: str = "redis://localhost:6379") -> AsyncIterator[RedisBroker]:
    broker = RedisBroker(url=url)
    await broker.connect()
    try:
        yield broker
    finally:
        await broker.close()
