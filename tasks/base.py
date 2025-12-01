"""
Base task classes with built-in reliability features.
"""
from celery import Task
from celery.exceptions import MaxRetriesExceededError
import structlog
from datetime import datetime, timezone
from typing import Optional, Dict, Any

logger = structlog.get_logger(__name__)


class BaseScheduledTask(Task):
    """
    Base class for scheduled tasks with enhanced error handling,
    logging, and execution tracking.
    """
    
    abstract = True
    
    # Default retry settings
    autoretry_for = (Exception,)
    retry_backoff = True
    retry_backoff_max = 600
    retry_jitter = True
    max_retries = 3
    
    # Timing settings
    soft_time_limit = 3300  # 55 minutes
    time_limit = 3600  # 1 hour
    
    # Acknowledgment settings
    acks_late = True
    reject_on_worker_lost = True
    
    def before_start(self, task_id: str, args: tuple, kwargs: dict):
        """Called before task execution starts."""
        self._start_time = datetime.now(timezone.utc)
        logger.info(
            "scheduled_task_starting",
            task_id=task_id,
            task_name=self.name,
            scheduled_time=kwargs.get('scheduled_time'),
            start_time=self._start_time.isoformat()
        )
    
    def after_return(self, status: str, retval: Any, task_id: str, 
                     args: tuple, kwargs: dict, einfo: Optional[str]):
        """Called after task returns (success or failure)."""
        end_time = datetime.now(timezone.utc)
        duration = (end_time - self._start_time).total_seconds()
        
        logger.info(
            "scheduled_task_completed",
            task_id=task_id,
            task_name=self.name,
            status=status,
            duration_seconds=duration
        )
        
        # Record metrics
        self._record_execution_metrics(status, duration)
    
    def on_failure(self, exc: Exception, task_id: str, args: tuple, 
                   kwargs: dict, einfo):
        """Called when task fails after all retries."""
        logger.error(
            "scheduled_task_failed_final",
            task_id=task_id,
            task_name=self.name,
            exception=str(exc),
            exc_type=type(exc).__name__
        )
        
        # Send alert
        self._send_failure_alert(task_id, exc)
    
    def on_retry(self, exc: Exception, task_id: str, args: tuple, 
                 kwargs: dict, einfo):
        """Called when task is being retried."""
        logger.warning(
            "scheduled_task_retrying",
            task_id=task_id,
            task_name=self.name,
            retry_count=self.request.retries,
            max_retries=self.max_retries,
            exception=str(exc)
        )
    
    def _record_execution_metrics(self, status: str, duration: float):
        """Record task execution metrics for monitoring."""
        from monitoring.metrics import TASK_EXECUTION_DURATION, TASK_EXECUTION_COUNTER
        
        TASK_EXECUTION_COUNTER.labels(
            task_name=self.name,
            status=status
        ).inc()
        
        TASK_EXECUTION_DURATION.labels(
            task_name=self.name
        ).observe(duration)
    
    def _send_failure_alert(self, task_id: str, exception: Exception):
        """Send alert on task failure."""
        # Implement based on your alerting system
        pass


class SingletonScheduledTask(BaseScheduledTask):
    """
    Scheduled task that ensures only one instance runs at a time.
    If a previous instance is still running, the new invocation is skipped.
    """
    
    abstract = True
    
    # Lock timeout (should be > expected task duration)
    lock_timeout = 1800  # 30 minutes
    
    def __call__(self, *args, **kwargs):
        import redis
        from celeryconfig.app import app
        
        redis_client = redis.from_url(app.conf.broker_url)
        lock_key = f"celery:singleton:{self.name}"
        
        lock = redis_client.lock(lock_key, timeout=self.lock_timeout)
        
        if not lock.acquire(blocking=False):
            logger.info(
                "singleton_task_skipped",
                task_name=self.name,
                reason="Previous instance still running"
            )
            return {
                'status': 'skipped',
                'reason': 'Previous instance still running'
            }
        
        try:
            return super().__call__(*args, **kwargs)
        finally:
            try:
                lock.release()
            except Exception:
                pass  # Lock may have expired