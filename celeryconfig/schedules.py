"""
Schedule definitions for Celery Beat.
Supports multiple scheduling patterns with precise timing control.
"""
from celery.schedules import crontab, schedule
from datetime import timedelta


# =============================================================================
# CUSTOM SCHEDULE CLASS FOR ADVANCED TIMING
# =============================================================================

class OffsetSchedule(schedule):
    """
    Custom schedule that supports initial offset and interval.
    Useful for starting at a specific time with regular intervals.
    """
    
    def __init__(self, run_every, initial_offset_minutes=0, **kwargs):
        self.run_every = run_every
        self.initial_offset = timedelta(minutes=initial_offset_minutes)
        super().__init__(run_every, **kwargs)


# =============================================================================
# SCHEDULE CONFIGURATIONS
# =============================================================================

"""
SCHEDULING STRATEGY:

For requirement: "Start at 10:00 AM, then every 30 minutes"

Option 1: Using crontab (Recommended for most cases)
- Runs at exact clock times: 10:00, 10:30, 11:00, 11:30, etc.
- Immune to drift
- Survives scheduler restarts

Option 2: Using timedelta
- Runs exactly N seconds after last execution
- Subject to drift over time
- Relative to scheduler start time

We'll use crontab for reliability.
"""

CELERY_BEAT_SCHEDULE = {
    
    # =========================================================================
    # PRIMARY SCHEDULED TASK - Every 30 minutes starting at 10:00 AM
    # =========================================================================
    
    'primary-scheduled-task-every-30-min': {
        'task': 'tasks.scheduled_tasks.primary_scheduled_task',
        # Runs at minute 0 and 30 of every hour from 10:00 onwards
        'schedule': crontab(minute='0,30', hour='10-23,0-9'),
        'args': (),
        'kwargs': {'source': 'beat_scheduler'},
        'options': {
            'queue': 'scheduled',
            'priority': 5,
            'expires': 1800,  # Task expires after 30 minutes
        },
    },
    
    # =========================================================================
    # ALTERNATIVE: Business hours only (10:00 AM - 6:00 PM)
    # =========================================================================
    
    'business-hours-task': {
        'task': 'tasks.scheduled_tasks.business_hours_task',
        'schedule': crontab(minute='0,30', hour='10-17'),  # 10 AM to 5:30 PM
        'options': {
            'queue': 'scheduled',
        },
    },
    
    # =========================================================================
    # SYSTEM MAINTENANCE TASKS
    # =========================================================================
    
    'cleanup-expired-data': {
        'task': 'tasks.scheduled_tasks.cleanup_expired_data',
        'schedule': crontab(minute=0, hour=2),  # Daily at 2:00 AM
        'options': {
            'queue': 'default',
        },
    },
    
    'health-check-task': {
        'task': 'tasks.scheduled_tasks.health_check_task',
        'schedule': timedelta(minutes=5),  # Every 5 minutes
        'options': {
            'queue': 'priority',
            'expires': 300,
        },
    },
    
    # =========================================================================
    # COMPLEX SCHEDULE EXAMPLE: Every 15 minutes on weekdays only
    # =========================================================================
    
    'weekday-only-task': {
        'task': 'tasks.scheduled_tasks.weekday_processing',
        'schedule': crontab(
            minute='0,15,30,45',
            hour='9-17',
            day_of_week='mon-fri'
        ),
        'options': {
            'queue': 'scheduled',
        },
    },
}


# =============================================================================
# DYNAMIC SCHEDULE REGISTRATION (For runtime modifications)
# =============================================================================

def register_dynamic_schedule(app, schedule_name: str, task_name: str, 
                              cron_expression: dict, **options):
    """
    Register a schedule dynamically at runtime.
    
    Example usage:
        register_dynamic_schedule(
            app,
            'my-dynamic-task',
            'tasks.my_task',
            {'minute': '0', 'hour': '*/2'}
        )
    """
    app.conf.beat_schedule[schedule_name] = {
        'task': task_name,
        'schedule': crontab(**cron_expression),
        'options': options.get('options', {}),
        'args': options.get('args', ()),
        'kwargs': options.get('kwargs', {}),
    }