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
    backup_delay: int = 4
    max_concurrent_calls: int = 8

    @classmethod
    def from_env(cls) -> "GenerationConfig":
        """Reads positive integer settings, leaving unset values at defaults."""
        additional_keys = os.getenv("OPENROUTER_ADDITIONAL_API_KEYS", "")
        parallel = bool(additional_keys.strip())
        rpm = _integer("RPM", 20 if parallel else cls.calls_per_minute)
        if parallel and rpm < 2:
            raise ValueError("Parallel generation requires at least 2 RPM")
        return cls(
            workers=_integer("WORKERS", cls.workers),
            capacity=_integer("CAPACITY", cls.capacity),
            queue_seconds=_integer(
                "QUEUE_SECONDS", 10 if parallel else cls.queue_seconds,
            ),
            attempt_seconds=_integer(
                "ATTEMPT_SECONDS", 80 if parallel else cls.attempt_seconds,
            ),
            max_attempts=_integer(
                "MAX_ATTEMPTS", 1 if parallel else cls.max_attempts,
            ),
            calls_per_minute=rpm,
            failure_threshold=_integer(
                "FAILURE_THRESHOLD", cls.failure_threshold
            ),
            cooldown=_integer("COOLDOWN_SECONDS", cls.cooldown),
            backup_delay=_integer("BACKUP_DELAY_SECONDS", cls.backup_delay),
            max_concurrent_calls=_integer(
                "MAX_CONCURRENT_CALLS", cls.max_concurrent_calls,
            ),
        )

    @property
    def lifetime(self) -> int:
        """Returns the total queue and generation deadline in seconds."""
        return self.queue_seconds + self.max_attempts * self.attempt_seconds
