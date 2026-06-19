from __future__ import annotations

import heapq
from typing import Generic, Iterator, TypeVar

from .task import Task

T = TypeVar("T", bound=Task)


class PriorityQueue(Generic[T]):
    def __init__(self) -> None:
        self._heap: list[T] = []

    def push(self, task: T) -> None:
        heapq.heappush(self._heap, task)

    def pop(self) -> T:
        return heapq.heappop(self._heap)

    def peek(self) -> T | None:
        return self._heap[0] if self._heap else None

    def push_all(self, tasks: list[T]) -> None:
        for task in tasks:
            self.push(task)

    def drain(self) -> list[T]:
        result: list[T] = []
        while self._heap:
            result.append(self.pop())
        return result

    def __len__(self) -> int:
        return len(self._heap)

    def __bool__(self) -> bool:
        return bool(self._heap)

    def __iter__(self) -> Iterator[T]:
        return iter(sorted(self._heap))

    def __repr__(self) -> str:
        return f"PriorityQueue(size={len(self._heap)})"
