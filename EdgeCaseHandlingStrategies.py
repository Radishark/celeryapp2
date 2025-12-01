"""
Comprehensive edge case handling for Celery scheduling.
"""
from celery import Task
from celery.exceptions import Reject, Retry
from datetime import datetime, timezone, timedelta
import structlog

logger = structlog.get_logger(__name__)


# =============================================================================
# 1. SCHEDULER DOWNTIME HANDLING
# =============================================================================

class SchedulerDowntimeHandler:
    """
    Handles scenarios where the beat scheduler was down and missed executions.
    """
    
    def __init__(self, redis_client):
        self.redis = redis_client
    
    def check_missed_executions(self, task_name: str, 
                                expected_interval_seconds: int) -> list:
        """
        Check if any scheduled executions were missed during downtime.
        
        Returns list of missed execution timestamps.
        """
        key = f"celery:last_execution:{task_name}"
        last_execution = self.redis.get(key)
        
        if not last_execution:
            return []
        
        last_time = datetime.fromisoformat(last_execution.decode())
        now = datetime.now(timezone.utc)
        
        elapsed = (now - last_time).total_seconds()
        missed_count = int(elapsed / expected_interval_seconds) - 1
        
        if missed_count > 0:
            logger.warning(
                "missed_executions_detected",
                task_name=task_name,
                missed_count=missed_count,
                last_execution=last_time.isoformat(),
                elapsed_seconds=elapsed
            )
        
        return [
            last_time + timedelta(seconds=expected_interval_seconds * (i + 1))
            for i in range(missed_count)
        ]
    
    def record_execution(self, task_name: str):
        """Record successful task execution timestamp."""
        key = f"celery:last_execution:{task_name}"
        self.redis.set(key, datetime.now(timezone.utc).isoformat())
    
    def recover_missed_executions(self, task_name: str, task_func, 
                                  expected_interval: int,
                                  max_recovery: int = 5):
        """
        Recover missed executions by running them immediately.
        Limits recovery to prevent overwhelming the system.
        """
        missed = self.check_missed_executions(task_name, expected_interval)
        
        if len(missed) > max_recovery:
            logger.warning(
                "limiting_recovery",
                task_name=task_name,
                total_missed=len(missed),
                recovering=max_recovery
            )
            missed = missed[-max_recovery:]  # Recover only recent ones
        
        for missed_time in missed:
            logger.info(
                "recovering_missed_execution",
                task_name=task_name,
                missed_time=missed_time.isoformat()
            )
            task_func.apply_async(
                kwargs={'recovery_mode': True, 'original_time': missed_time.isoformat()},
                queue='scheduled'
            )


# =============================================================================
# 2. TASK OVERLAP PREVENTION
# =============================================================================

class TaskOverlapPrevention:
    """
    Prevents multiple instances of the same scheduled task from running.
    """
    
    def __init__(self, redis_client, default_timeout: int = 1800):
        self.redis = redis_client
        self.default_timeout = default_timeout
    
    def can_execute(self, task_name: str, execution_id: str,
                    timeout: int = None) -> bool:
        """
        Check if task can execute (no other instance running).
        Uses Redis SETNX for atomic lock acquisition.
        """
        timeout = timeout or self.default_timeout
        lock_key = f"celery:executing:{task_name}"
        
        # Try to acquire lock
        acquired = self.redis.set(
            lock_key,
            execution_id,
            nx=True,  # Only set if not exists
            ex=timeout  # Expiration
        )
        
        if not acquired:
            # Check if it's a stale lock
            existing = self.redis.get(lock_key)
            logger.info(
                "task_overlap_detected",
                task_name=task_name,
                blocked_execution=execution_id,
                blocking_execution=existing.decode() if existing else 'unknown'
            )
            return False
        
        return True
    
    def release(self, task_name: str, execution_id: str):
        """Release the execution lock."""
        lock_key = f"celery:executing:{task_name}"
        
        # Only release if we own the lock
        current = self.redis.get(lock_key)
        if current and current.decode() == execution_id:
            self.redis.delete(lock_key)
    
    def extend_lock(self, task_name: str, execution_id: str, 
                    additional_seconds: int):
        """Extend lock timeout for long-running tasks."""
        lock_key = f"celery:executing:{task_name}"
        
        current = self.redis.get(lock_key)
        if current and current.decode() == execution_id:
            self.redis.expire(lock_key, additional_seconds)
            return True
        return False


# =============================================================================
# 3. TIMING DRIFT PREVENTION
# =============================================================================

class TimingDriftHandler:
    """
    Handles timing drift in scheduled task execution.
    """
    
    def __init__(self, redis_client, max_drift_seconds: int = 60):
        self.redis = redis_client
        self.max_drift = max_drift_seconds
    
    def check_execution_drift(self, task_name: str, 
                              expected_interval: int) -> dict:
        """
        Analyze execution timing drift over time.
        """
        key = f"celery:execution_times:{task_name}"
        
        # Get last N execution times
        times = self.redis.lrange(key, 0, 99)
        
        if len(times) < 2:
            return {'drift': 0, 'status': 'insufficient_data'}
        
        times = [datetime.fromisoformat(t.decode()) for t in times]
        
        # Calculate intervals
        intervals = [
            (times[i] - times[i+1]).total_seconds()
            for i in range(len(times) - 1)
        ]
        
        avg_interval = sum(intervals) / len(intervals)
        drift = avg_interval - expected_interval
        
        status = 'ok' if abs(drift) <= self.max_drift else 'drifting'
        
        if status == 'drifting':
            logger.warning(
                "execution_drift_detected",
                task_name=task_name,
                expected_interval=expected_interval,
                actual_avg_interval=avg_interval,
                drift_seconds=drift
            )
        
        return {
            'drift': drift,
            'status': status,
            'avg_interval': avg_interval,
            'sample_size': len(intervals)
        }
    
    def record_execution_time(self, task_name: str):
        """Record execution timestamp for drift analysis."""
        key = f"celery:execution_times:{task_name}"
        
        self.redis.lpush(key, datetime.now(timezone.utc).isoformat())
        self.redis.ltrim(key, 0, 99)  # Keep last 100


# =============================================================================
# 4. GRACEFUL DEGRADATION TASK
# =============================================================================

class ResilientScheduledTask(Task):
    """
    Task base class with built-in resilience features.
    """
    
    abstract = True
    
    # Overlap prevention
    allow_overlap = False
    lock_timeout = 1800
    
    # Drift monitoring
    expected_interval = 1800  # 30 minutes
    max_drift = 60
    
    # Recovery settings
    enable_recovery = True
    max_recovery_count = 5
    
    def __call__(self, *args, **kwargs):
        import redis
        from celeryconfig.app import app
        
        redis_client = redis.from_url(app.conf.broker_url)
        execution_id = self.request.id
        
        # Initialize handlers
        overlap_handler = TaskOverlapPrevention(redis_client, self.lock_timeout)
        drift_handler = TimingDriftHandler(redis_client, self.max_drift)
        downtime_handler = SchedulerDowntimeHandler(redis_client)
        
        # Check for overlap
        if not self.allow_overlap:
            if not overlap_handler.can_execute(self.name, execution_id):
                return {
                    'status': 'skipped',
                    'reason': 'overlap_prevention'
                }
        
        try:
            # Execute task
            result = self.run(*args, **kwargs)
            
            # Record successful execution
            downtime_handler.record_execution(self.name)
            drift_handler.record_execution_time(self.name)
            
            return result
            
        finally:
            if not self.allow_overlap:
                overlap_handler.release(self.name, execution_id)