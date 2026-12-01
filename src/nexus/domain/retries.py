MAX_ATTEMPTS = 3


class RetryableTaskError(Exception):
    """A computational failure eligible for retry."""


def retry_delay_seconds(attempt: int) -> int:
    return 2**attempt
