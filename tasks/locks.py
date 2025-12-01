"""
Distributed locking implementation for preventing task overlap.
"""
import functools
import hashlib
from contextlib import contextmanager
from typing import Optional, Callable
import redis
import structlog

logger = structlog.get_logger(__name__)


class DistributedLock:
    """
    Redis-based distributed lock to prevent concurrent task execution.
    """
    
    def __init__(self, redis_client: redis.Redis, lock_timeout: int = 1800):
        self.redis = redis_client
        self.lock_timeout = lock_timeout
    
    @contextmanager
    def acquire(self, lock_name: str, timeout: Optional[int] = None):
        """
        Context manager for acquiring and releasing locks.
        
        Usage:
            with lock.acquire('my_task_lock'):
                # Execute task
        """
        timeout = timeout or self.lock_timeout
        lock_key = f"celery:lock:{lock_name}"
        lock = self.redis.lock(lock_key, timeout=timeout, blocking=False)
        
        acquired = lock.acquire(blocking=False)
        
        if not acquired:
            logger.warning(
                "lock_not_acquired",
                lock_name=lock_name,
                message="Another instance is running"
            )
            raise LockNotAcquiredError(f"Could not acquire lock: {lock_name}")
        
        try:
            logger.debug("lock_acquired", lock_name=lock_name)
            yield lock
        finally:
            try:
                lock.release()
                logger.debug("lock_released", lock_name=lock_name)
            except redis.exceptions.LockError:
                logger.warning(
                    "lock_release_failed",
                    lock_name=lock_name,
                    message="Lock was already released or expired"
                )


class LockNotAcquiredError(Exception):
    """Raised when a distributed lock cannot be acquired."""
    pass


def single_instance_task(lock_name: Optional[str] = None, 
                         timeout: int = 1800,
                         blocking: bool = False):
    """
    Decorator to ensure only one instance of a task runs at a time.
    
    Args:
        lock_name: Custom lock name (defaults to task name)
        timeout: Lock timeout in seconds
        blocking: If True, wait for lock; if False, skip execution
    
    Usage:
        @app.task
        @single_instance_task(timeout=3600)
        def my_exclusive_task():
            ...
    """
    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            from celeryconfig.app import app
            
            # Get Redis client from broker connection
            redis_client = redis.from_url(app.conf.broker_url)
            
            # Generate lock name
            name = lock_name or f"task:{func.__name__}"
            
            # Create lock
            lock_key = f"celery:single_instance:{name}"
            lock = redis_client.lock(lock_key, timeout=timeout, blocking=blocking)
            
            acquired = lock.acquire(blocking=blocking)
            
            if not acquired:
                logger.info(
                    "task_skipped_already_running",
                    task_name=func.__name__,
                    lock_name=name
                )
                return {
                    'status': 'skipped',
                    'reason': 'Another instance is already running'
                }
            
            try:
                logger.info("task_lock_acquired", task_name=func.__name__)
                return func(*args, **kwargs)
            finally:
                try:
                    lock.release()
                except redis.exceptions.LockError:
                    pass  # Lock already released or expired
        
        return wrapper
    return decorator


def idempotency_key_task(key_generator: Callable):
    """
    Decorator for idempotent task execution.
    Prevents duplicate execution based on a generated key.
    
    Args:
        key_generator: Function that generates unique key from task args
    
    Usage:
        def order_key(order_id):
            return f"process_order:{order_id}"
        
        @app.task
        @idempotency_key_task(order_key)
        def process_order(order_id):
            ...
    """
    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            from celeryconfig.app import app
            
            redis_client = redis.from_url(app.conf.broker_url)
            
            # Generate idempotency key
            key = key_generator(*args, **kwargs)
            idempotency_key = f"celery:idempotent:{key}"
            
            # Check if already processed (TTL: 24 hours)
            if redis_client.exists(idempotency_key):
                logger.info(
                    "task_already_processed",
                    task_name=func.__name__,
                    idempotency_key=key
                )
                return {
                    'status': 'skipped',
                    'reason': 'Already processed'
                }
            
            try:
                result = func(*args, **kwargs)
                # Mark as processed
                redis_client.setex(idempotency_key, 86400, '1')
                return result
            except Exception as e:
                # Don't mark as processed if it failed
                raise
        
        return wrapper
    return decorator