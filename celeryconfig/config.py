"""
Comprehensive Celery configuration for production-grade scheduling.
"""
import os
from datetime import timedelta
from kombu import Queue, Exchange

# =============================================================================
# BROKER AND BACKEND CONFIGURATION
# =============================================================================

CELERY_BROKER_URL = os.environ.get(
    'CELERY_BROKER_URL',
    'redis://localhost:6379/0'
)

CELERY_RESULT_BACKEND = os.environ.get(
    'CELERY_RESULT_BACKEND',
    'redis://localhost:6379/1'
)

# =============================================================================
# SERIALIZATION SETTINGS
# =============================================================================

CELERY_TASK_SERIALIZER = 'json'
CELERY_RESULT_SERIALIZER = 'json'
CELERY_ACCEPT_CONTENT = ['json']
CELERY_RESULT_EXPIRES = timedelta(hours=24)

# =============================================================================
# TIMEZONE CONFIGURATION (Critical for accurate scheduling)
# =============================================================================

CELERY_TIMEZONE = 'America/New_York'  # Adjust to your timezone
CELERY_ENABLE_UTC = True  # Store in UTC, display in local

# =============================================================================
# TASK EXECUTION SETTINGS
# =============================================================================

CELERY_TASK_ACKS_LATE = True  # Acknowledge after task completion
CELERY_TASK_REJECT_ON_WORKER_LOST = True  # Requeue if worker dies
CELERY_TASK_TIME_LIMIT = 3600  # Hard limit: 1 hour
CELERY_TASK_SOFT_TIME_LIMIT = 3300  # Soft limit: 55 minutes

# =============================================================================
# WORKER CONFIGURATION
# =============================================================================

CELERY_WORKER_PREFETCH_MULTIPLIER = 1  # Important for long-running tasks
CELERY_WORKER_MAX_TASKS_PER_CHILD = 1000  # Prevent memory leaks
CELERY_WORKER_CONCURRENCY = os.cpu_count() or 4

# =============================================================================
# QUEUE CONFIGURATION
# =============================================================================

default_exchange = Exchange('default', type='direct')
scheduled_exchange = Exchange('scheduled', type='direct')
priority_exchange = Exchange('priority', type='direct')

CELERY_TASK_QUEUES = (
    Queue('default', default_exchange, routing_key='default'),
    Queue('scheduled', scheduled_exchange, routing_key='scheduled'),
    Queue('priority', priority_exchange, routing_key='priority'),
)

CELERY_TASK_DEFAULT_QUEUE = 'default'
CELERY_TASK_DEFAULT_EXCHANGE = 'default'
CELERY_TASK_DEFAULT_ROUTING_KEY = 'default'

# =============================================================================
# BEAT SCHEDULER CONFIGURATION
# =============================================================================

CELERY_BEAT_SCHEDULER = 'celery.beat:PersistentScheduler'
CELERYBEAT_SCHEDULE_FILENAME = '/var/lib/celery/celerybeat-schedule'

# For database-backed scheduler (django-celery-beat)
# CELERY_BEAT_SCHEDULER = 'django_celery_beat.schedulers:DatabaseScheduler'

# =============================================================================
# RETRY CONFIGURATION
# =============================================================================

CELERY_TASK_DEFAULT_RETRY_DELAY = 60  # 1 minute
CELERY_TASK_MAX_RETRIES = 3
CELERY_TASK_RETRY_BACKOFF = True
CELERY_TASK_RETRY_BACKOFF_MAX = 600  # 10 minutes max
CELERY_TASK_RETRY_JITTER = True  # Add randomness to prevent thundering herd