class ExchangeError(Exception):
    """Base class for anything the exchange client raises."""


class RateLimitExceeded(ExchangeError):
    """HTTP 429 (or 418 on Binance). ``retry_after`` in seconds if the venue told us."""

    def __init__(self, message: str = "rate limited", retry_after: float | None = None):
        super().__init__(message)
        self.retry_after = retry_after


class TransientError(ExchangeError):
    """Timeouts, 5xx, connection resets. Safe to retry with the same client id."""


class OrderRejected(ExchangeError):
    """The exchange looked at the order and said no. Never retried."""


class OrderExpired(Exception):
    """Order sat in our queue longer than ``max_queue_delay`` and was not sent."""


class RetriesExhausted(Exception):
    pass


class ExecutorClosed(Exception):
    pass
