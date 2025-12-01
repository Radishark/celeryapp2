"""
Prometheus metrics for Celery task monitoring.
"""
from prometheus_client import Counter, Histogram, Gauge, Info
import functools
from typing import Callable

# =============================================================================
# TASK EXECUTION METRICS
# =============================================================================

TASK_EXECUTION_COUNTER = Counter(
    'celery_task_executions_total',
    'Total number of task executions',
    ['task_name', 'status']
)

TASK_EXECUTION_DURATION = Histogram(
    'celery_task_duration_seconds',
    'Task execution duration in seconds',
    ['task_name'],
    buckets=(1, 5, 10, 30, 60, 120, 300, 600, 1800, 3600)
)

TASK_RETRY_COUNTER = Counter(
    'celery_task_retries_total',
    'Total number of task retries',
    ['task_name', 'exception_type']
)

# =============================================================================
# SCHEDULER METRICS
# =============================================================================

BEAT_SCHEDULE_ENTRIES = Gauge(
    'celery_beat_schedule_entries',
    'Number of entries in beat schedule'
)

BEAT_LAST_TICK = Gauge(
    'celery_beat_last_tick_timestamp',
    'Timestamp of last beat tick'
)

TASK_SCHEDULED_COUNTER = Counter(
    'celery_tasks_scheduled_total',
    'Total number of tasks scheduled by beat',
    ['task_name']
)

# =============================================================================
# QUEUE METRICS
# =============================================================================

QUEUE_LENGTH = Gauge(
    'celery_queue_length',
    'Number of messages in queue',
    ['queue_name']
)

WORKER_COUNT = Gauge(
    'celery_workers_active',
    'Number of active workers'
)

# =============================================================================
# LOCK METRICS
# =============================================================================

LOCK_ACQUIRED_COUNTER = Counter(
    'celery_lock_acquired_total',
    'Total number of locks acquired',
    ['lock_name']
)

LOCK_FAILED_COUNTER = Counter(
    'celery_lock_failed_total',
    'Total number of failed lock acquisitions',
    ['lock_name']
)

# =============================================================================
# METRIC DECORATORS
# =============================================================================

def track_task_metrics(func: Callable) -> Callable:
    """
    Decorator to automatically track task execution metrics.
    """
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        import time
        
        task_name = func.__name__
        start_time = time.time()
        
        try:
            result = func(*args, **kwargs)
            TASK_EXECUTION_COUNTER.labels(
                task_name=task_name,
                status='success'
            ).inc()
            return result
        except Exception as e:
            TASK_EXECUTION_COUNTER.labels(
                task_name=task_name,
                status='failure'
            ).inc()
            raise
        finally:
            duration = time.time() - start_time
            TASK_EXECUTION_DURATION.labels(
                task_name=task_name
            ).observe(duration)
    
    return wrapper