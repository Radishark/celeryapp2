"""
Main Celery application configuration with comprehensive scheduling setup.
"""
from celery import Celery
from celery.signals import (
    beat_init,
    task_prerun,
    task_postrun,
    task_failure,
    worker_ready,
    worker_shutdown
)
import logging
import structlog

from .config import *
from .schedules import CELERY_BEAT_SCHEDULE

# Configure structured logging
logger = structlog.get_logger(__name__)

# =============================================================================
# CELERY APPLICATION INITIALIZATION
# =============================================================================

app = Celery('celery_scheduling_project')

# Load configuration
app.config_from_object('celeryconfig.config')

# Set beat schedule
app.conf.beat_schedule = CELERY_BEAT_SCHEDULE

# Auto-discover tasks in the tasks package
app.autodiscover_tasks(['tasks'])


# =============================================================================
# SIGNAL HANDLERS FOR MONITORING AND RELIABILITY
# =============================================================================

@beat_init.connect
def on_beat_init(sender, **kwargs):
    """Initialize beat scheduler with proper logging and validation."""
    logger.info(
        "celery_beat_initialized",
        scheduler=sender.__class__.__name__,
        schedule_count=len(app.conf.beat_schedule)
    )
    
    # Validate all scheduled tasks exist
    for name, schedule in app.conf.beat_schedule.items():
        task_name = schedule.get('task')
        try:
            app.tasks[task_name]
            logger.info("schedule_validated", schedule_name=name, task=task_name)
        except KeyError:
            logger.error(
                "schedule_validation_failed",
                schedule_name=name,
                task=task_name,
                error="Task not found"
            )


@task_prerun.connect
def on_task_prerun(sender, task_id, task, args, kwargs, **kw):
    """Log task start for monitoring."""
    logger.info(
        "task_started",
        task_id=task_id,
        task_name=task.name,
        args=args,
        kwargs=kwargs
    )


@task_postrun.connect
def on_task_postrun(sender, task_id, task, args, kwargs, retval, state, **kw):
    """Log task completion with timing metrics."""
    logger.info(
        "task_completed",
        task_id=task_id,
        task_name=task.name,
        state=state
    )


@task_failure.connect
def on_task_failure(sender, task_id, exception, args, kwargs, traceback, einfo, **kw):
    """Handle task failures with alerting."""
    logger.error(
        "task_failed",
        task_id=task_id,
        task_name=sender.name,
        exception=str(exception),
        args=args,
        kwargs=kwargs
    )
    
    # Send alert (integrate with your alerting system)
    send_task_failure_alert(sender.name, task_id, exception)


@worker_ready.connect
def on_worker_ready(sender, **kwargs):
    """Log worker startup."""
    logger.info(
        "worker_ready",
        hostname=sender.hostname,
        concurrency=sender.concurrency
    )


@worker_shutdown.connect
def on_worker_shutdown(sender, **kwargs):
    """Handle graceful worker shutdown."""
    logger.info("worker_shutdown", hostname=sender.hostname)


def send_task_failure_alert(task_name: str, task_id: str, exception: Exception):
    """
    Send alerts on task failures.
    Integrate with Slack, PagerDuty, or your preferred alerting system.
    """
    # Implementation depends on your alerting infrastructure
    pass