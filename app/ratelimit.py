import time

from . import db
from .errors import ApiError


async def limit(key: str, max_calls: int, window_s: int) -> None:
    """Fixed-window limiter, shared by all instances through Redis."""
    bucket = f"rl:{key}:{int(time.time() // window_s)}"
    pipe = db.r.pipeline()
    pipe.incr(bucket)
    pipe.expire(bucket, window_s)
    count, _ = await pipe.execute()
    if count > max_calls:
        raise ApiError(429, "RATE_LIMITED", f"Too many requests, limit is {max_calls} per {window_s}s")
