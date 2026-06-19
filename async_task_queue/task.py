from __future__ import annotations

import json
import random
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import IntEnum, auto
from typing import Any

from .exceptions import InvalidPriorityError


class Priority(IntEnum):
    CRITICAL = 0
    HIGH = 1
    NORMAL = 2
    LOW = 3

    @classmethod
    def from_value(cls, value: int) -> "Priority":
        try:
            return cls(value)
        except ValueError:
            raise InvalidPriorityError(value)


class TaskStatus(IntEnum):
    PENDING = auto()
    RUNNING = auto()
    COMPLETED = auto()
    FAILED = auto()
    RETRYING = auto()
    DEAD = auto()


@dataclass
class Task:
    name: str
    payload: dict[str, Any]
    priority: Priority = Priority.NORMAL
    max_retries: int = 3
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    retry_count: int = 0
    status: TaskStatus = TaskStatus.PENDING
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    scheduled_at: datetime | None = None
    error: str | None = None

    def __lt__(self, other: "Task") -> bool:
        if self.priority != other.priority:
            return self.priority < other.priority
        return self.created_at < other.created_at

    def __le__(self, other: "Task") -> bool:
        return self == other or self < other

    def is_retriable(self) -> bool:
        return self.retry_count < self.max_retries

    def next_retry_delay(self) -> float:
        base = 2 ** self.retry_count
        jitter = random.uniform(0, base * 0.3)
        return base + jitter

    def mark_running(self) -> None:
        self.status = TaskStatus.RUNNING

    def mark_completed(self) -> None:
        self.status = TaskStatus.COMPLETED
        self.error = None

    def mark_failed(self, error: str) -> None:
        self.error = error
        if self.is_retriable():
            self.status = TaskStatus.RETRYING
            self.retry_count += 1
        else:
            self.status = TaskStatus.DEAD

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "payload": self.payload,
            "priority": int(self.priority),
            "max_retries": self.max_retries,
            "retry_count": self.retry_count,
            "status": int(self.status),
            "created_at": self.created_at.isoformat(),
            "scheduled_at": self.scheduled_at.isoformat() if self.scheduled_at else None,
            "error": self.error,
        }

    def serialize(self) -> str:
        return json.dumps(self.to_dict())

    @classmethod
    def deserialize(cls, data: str) -> "Task":
        from .exceptions import TaskDeserializationError

        try:
            obj = json.loads(data)
            scheduled_at = (
                datetime.fromisoformat(obj["scheduled_at"])
                if obj.get("scheduled_at")
                else None
            )
            return cls(
                id=obj["id"],
                name=obj["name"],
                payload=obj["payload"],
                priority=Priority(obj["priority"]),
                max_retries=obj["max_retries"],
                retry_count=obj["retry_count"],
                status=TaskStatus(obj["status"]),
                created_at=datetime.fromisoformat(obj["created_at"]),
                scheduled_at=scheduled_at,
                error=obj.get("error"),
            )
        except (KeyError, ValueError, TypeError) as exc:
            raise TaskDeserializationError(data, str(exc)) from exc
