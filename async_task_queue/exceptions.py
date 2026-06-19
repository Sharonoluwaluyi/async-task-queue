class TaskQueueError(Exception):
    pass


class TaskNotFoundError(TaskQueueError):
    def __init__(self, task_id: str) -> None:
        super().__init__(f"Task '{task_id}' not found")
        self.task_id = task_id


class TaskDeserializationError(TaskQueueError):
    def __init__(self, raw: str, reason: str) -> None:
        super().__init__(f"Failed to deserialize task data: {reason}. Raw: {raw!r}")
        self.raw = raw
        self.reason = reason


class BrokerConnectionError(TaskQueueError):
    def __init__(self, url: str, reason: str) -> None:
        super().__init__(f"Cannot connect to broker at '{url}': {reason}")
        self.url = url
        self.reason = reason


class BrokerOperationError(TaskQueueError):
    pass


class TaskMaxRetriesExceeded(TaskQueueError):
    def __init__(self, task_id: str, max_retries: int) -> None:
        super().__init__(
            f"Task '{task_id}' exceeded max retries ({max_retries}). Moved to DLQ."
        )
        self.task_id = task_id
        self.max_retries = max_retries


class WorkerShutdownError(TaskQueueError):
    pass


class SchedulerError(TaskQueueError):
    pass


class InvalidPriorityError(TaskQueueError):
    def __init__(self, value: object) -> None:
        super().__init__(f"Invalid priority value: {value!r}")
        self.value = value
