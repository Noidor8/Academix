"""Environment settings for the persistent summary runtime."""

import dataclasses
import os


def _integer(name: str, default: int) -> int:
    value = int(os.getenv(f"ACADEMIX_SUMMARY_{name}", str(default)))
    if value <= 0:
        raise ValueError(f"ACADEMIX_SUMMARY_{name} must be positive")
    return value


@dataclasses.dataclass(frozen=True)
class GenerationConfig:
    """Queue and provider limits used by the bot's summary workers."""

    workers: int = 2
    capacity: int = 50
    queue_seconds: int = 600
    attempt_seconds: int = 100
    max_attempts: int = 3
    calls_per_minute: int = 10
    failure_threshold: int = 3
    cooldown: int = 30

    @classmethod
    def from_env(cls) -> "GenerationConfig":
        """Reads positive integer settings, leaving unset values at defaults."""
        return cls(
            workers=_integer("WORKERS", cls.workers),
            capacity=_integer("CAPACITY", cls.capacity),
            queue_seconds=_integer("QUEUE_SECONDS", cls.queue_seconds),
            attempt_seconds=_integer("ATTEMPT_SECONDS", cls.attempt_seconds),
            max_attempts=_integer("MAX_ATTEMPTS", cls.max_attempts),
            calls_per_minute=_integer("RPM", cls.calls_per_minute),
            failure_threshold=_integer(
                "FAILURE_THRESHOLD", cls.failure_threshold
            ),
            cooldown=_integer("COOLDOWN_SECONDS", cls.cooldown),
        )

    @property
    def lifetime(self) -> int:
        """Returns the total queue and generation deadline in seconds."""
        return self.queue_seconds + self.max_attempts * self.attempt_seconds
