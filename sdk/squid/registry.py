from collections.abc import Callable
from typing import Any

# Task handlers receive (payload) or (payload, ctx) and may return any JSON value or None.
TaskHandler = (
    Callable[[dict[str, Any]], Any] | Callable[[dict[str, Any], Any], Any]
)


class TaskNotRegisteredError(KeyError):
    """Raised when a worker receives a job for a task it does not have."""


class TaskRegistry:
    """Local mapping from task names (strings) to Python handler functions."""

    def __init__(self) -> None:
        self._handlers: dict[str, TaskHandler] = {}

    def register(self, name: str, handler: TaskHandler) -> None:
        if not name or not name.strip():
            raise ValueError("Task name must not be blank")
        if name in self._handlers:
            raise ValueError(f"Task '{name}' is already registered")
        self._handlers[name] = handler

    def get(self, name: str) -> TaskHandler:
        if name not in self._handlers:
            raise TaskNotRegisteredError(f"Task '{name}' is not registered")
        return self._handlers[name]

    def list_tasks(self) -> list[str]:
        return sorted(self._handlers.keys())
