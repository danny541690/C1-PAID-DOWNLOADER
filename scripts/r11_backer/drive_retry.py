"""Bounded Drive read retries. Callers reconcile write outcomes separately."""

from contextlib import contextmanager
from contextvars import ContextVar, copy_context
from http.client import IncompleteRead
from random import uniform
import re
from socket import EAI_AGAIN, gaierror
from ssl import SSLEOFError
from time import sleep, time
from urllib.error import HTTPError, URLError

from .quota import retry_deadline


ATTEMPTS = 4
MAX_DELAY = 30
RC_ATTEMPTS = 6
RC_DELAY_SECONDS = 60
_context = ContextVar("drive_retry_context", default=("drive", "none"))
_policy = ContextVar("drive_recovery_policy", default=None)
_write_ids = ContextVar("drive_reserved_write_ids", default=None)


class RetryDue(OSError):
    def __init__(self, operation, error, now):
        self.operation = operation
        self.category = error_class(error)
        self.message = error_message(error)
        self.next_retry_at = deadline(error, now)
        super().__init__(self.category)


@contextmanager
def recovery_policy(*, deferred=False):
    token = _policy.set("deferred" if deferred else "shared")
    try:
        yield
    finally:
        _policy.reset(token)


def rc_policy():
    return _policy.get()


def submit(executor, function, /, *args, **kwargs):
    return executor.submit(copy_context().run, function, *args, **kwargs)


def map_context(executor, function, values):
    return (future.result() for future in [submit(executor, function, value) for value in values])


@contextmanager
def reserved_writes(ids):
    token = _write_ids.set(ids)
    try:
        yield
    finally:
        _write_ids.reset(token)


def reserved_id(parent, name):
    return (_write_ids.get() or {}).get(parent, {}).get(name)


def error_message(error):
    if isinstance(error, RetryDue):
        return error.message
    value = str(getattr(error, "reason", error))
    value = re.sub(r"https?://\S+", "[endpoint]", value)
    value = re.sub(r"(?:Bearer\s+\S+|[A-Za-z0-9_-]{28,})", "[redacted]", value, flags=re.I)
    return " ".join(value.split())[:240]


def deadline(error, now):
    now = int(now)
    header = error.headers.get("Retry-After") if isinstance(error, HTTPError) and error.headers else None
    return max(now + RC_DELAY_SECONDS, retry_deadline(header, now, fallback_seconds=RC_DELAY_SECONDS))


@contextmanager
def operation_scope(phase, task_key=None):
    key = task_key[:12] if task_key and all(c in "0123456789abcdef" for c in task_key) else "none"
    token = _context.set((phase, key))
    try:
        yield
    finally:
        _context.reset(token)


def transient(error):
    if isinstance(error, RetryDue):
        return True
    if isinstance(error, HTTPError):
        if error.code == 403:
            # Google uses 403 for both an account/access denial and quota throttling.
            # Leave the response readable by the caller after inspecting its bounded body.
            header = error.headers.get("Retry-After") if error.headers else None
            if not hasattr(error, "r12_rate_limit"):
                from io import BytesIO

                body = error.read(16384) if error.fp else b""
                error.fp = BytesIO(body)
                error.r12_rate_limit = bool(header and not body) or any(marker in body for marker in
                    (b"userRateLimitExceeded", b"rateLimitExceeded", b"RATE_LIMIT_EXCEEDED"))
            return error.r12_rate_limit
        return error.code in (408, 429) or 500 <= error.code < 600
    if isinstance(error, URLError):
        reason = error.reason
        if isinstance(reason, str):
            return any(token in reason.lower() for token in ("timed out", "reset", "temporary failure"))
        return transient(reason)
    if isinstance(error, gaierror):
        return error.errno == EAI_AGAIN
    return isinstance(error, (TimeoutError, ConnectionError, IncompleteRead, SSLEOFError))


def error_class(error):
    if isinstance(error, RetryDue):
        return error.category
    return f"HTTP_{error.code}" if isinstance(error, HTTPError) else type(error).__name__


def log_attempt(operation, error, attempt, delay=0, retry=False):
    phase, key = _context.get()
    print(f"drive_operation phase={phase} operation={operation} category={error_class(error)} "
          f"task={key} attempt={attempt} delay_seconds={delay:.2f} retry={str(retry).lower()}")


def retry_read(read, operation):
    """Retry a shared operation or return a deadline to the task coordinator."""
    policy = rc_policy()
    limit = RC_ATTEMPTS if policy == "shared" else 1 if policy == "deferred" else ATTEMPTS
    for attempt in range(1, limit + 1):
        try:
            return read()
        except (OSError, IncompleteRead) as error:
            if isinstance(error, RetryDue):
                delay = max(error.next_retry_at - time(), 0)
                log_attempt(error.operation, error, attempt, delay, policy == "shared" and attempt < limit)
                if policy != "shared" or attempt == limit:
                    raise
                sleep(delay)
                continue
            again = transient(error)
            if policy == "deferred" and again:
                raise RetryDue(operation, error, time()) from error
            retry = again and attempt < limit
            delay = 0
            if retry:
                base = 2 ** (attempt - 1)
                delay = RC_DELAY_SECONDS if policy else base + uniform(0, base / 2)
                if isinstance(error, HTTPError) and error.headers and error.headers.get("Retry-After"):
                    now = time()
                    delay = max(delay, retry_deadline(error.headers["Retry-After"], now) - now)
                if not policy and delay > MAX_DELAY:
                    retry = False
            if not isinstance(error, HTTPError) or error.code != 404:
                log_attempt(operation, error, attempt, delay, retry)
            if not retry:
                raise
            sleep(delay)
