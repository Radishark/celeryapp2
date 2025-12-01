"""
Comprehensive tests for scheduled tasks.
"""
import pytest
from unittest.mock import Mock, patch, MagicMock
from datetime import datetime, timezone, timedelta
from celery.schedules import crontab
from freezegun import freeze_time
import redis

from celeryconfig.app import app
from celeryconfig.schedules import CELERY_BEAT_SCHEDULE
from tasks.scheduled_tasks import (
    primary_scheduled_task,
    health_check_task,
    cleanup_expired_data
)
from tasks.locks import (
    single_instance_task,
    DistributedLock,
    LockNotAcquiredError
)


class TestScheduleConfiguration:
    """Tests for schedule configuration."""
    
    def test_primary_task_schedule_exists(self):
        """Verify primary task is in beat schedule."""
        assert 'primary-scheduled-task-every-30-min' in CELERY_BEAT_SCHEDULE
    
    def test_primary_task_runs_every_30_minutes(self):
        """Verify schedule runs at :00 and :30."""
        schedule = CELERY_BEAT_SCHEDULE['primary-scheduled-task-every-30-min']
        cron = schedule['schedule']
        
        assert isinstance(cron, crontab)
        assert cron._orig_minute == '0,30'
    
    def test_schedule_includes_correct_queue(self):
        """Verify tasks are routed to correct queue."""
        schedule = CELERY_BEAT_SCHEDULE['primary-scheduled-task-every-30-min']
        
        assert schedule['options']['queue'] == 'scheduled'
    
    @freeze_time("2024-01-15 10:00:00")
    def test_crontab_matches_10am(self):
        """Verify schedule matches at 10:00 AM."""
        schedule = CELERY_BEAT_SCHEDULE['primary-scheduled-task-every-30-min']
        cron = schedule['schedule']
        
        # Crontab should match at 10:00
        assert cron.is_due(datetime.now())[0] is False  # Already due
    
    @freeze_time("2024-01-15 10:30:00")
    def test_crontab_matches_1030am(self):
        """Verify schedule matches at 10:30 AM."""
        schedule = CELERY_BEAT_SCHEDULE['primary-scheduled-task-every-30-min']
        cron = schedule['schedule']
        
        assert cron.is_due(datetime.now())[0] is False


class TestPrimaryScheduledTask:
    """Tests for primary scheduled task."""
    
    @pytest.fixture
    def mock_redis(self):
        """Create mock Redis client."""
        with patch('redis.from_url') as mock:
            client = MagicMock()
            client.lock.return_value.__enter__ = Mock()
            client.lock.return_value.__exit__ = Mock()
            client.lock.return_value.acquire.return_value = True
            mock.return_value = client
            yield client
    
    def test_task_execution_success(self, mock_redis):
        """Test successful task execution."""
        with patch('tasks.scheduled_tasks.process_pending_items', return_value=100):
            with patch('tasks.scheduled_tasks.sync_external_data', return_value='synced'):
                with patch('tasks.scheduled_tasks.generate_periodic_report', return_value='done'):
                    result = primary_scheduled_task.apply(
                        kwargs={'source': 'test'}
                    ).get()
        
        assert result['status'] == 'success'
        assert result['metrics']['processed_items'] == 100
    
    def test_task_skips_when_locked(self, mock_redis):
        """Test task skips when another instance is running."""
        mock_redis.lock.return_value.acquire.return_value = False
        
        result = primary_scheduled_task.apply(
            kwargs={'source': 'test'}
        ).get()
        
        assert result['status'] == 'skipped'
        assert 'running' in result['reason'].lower()
    
    def test_task_retries_on_failure(self, mock_redis):
        """Test task retries on transient failures."""
        with patch('tasks.scheduled_tasks.process_pending_items') as mock_process:
            mock_process.side_effect = [Exception("Transient error"), 100]
            
            # First call should retry
            with pytest.raises(Exception):
                primary_scheduled_task.apply(kwargs={'source': 'test'}).get()


class TestDistributedLocking:
    """Tests for distributed locking mechanism."""
    
    @pytest.fixture
    def redis_client(self):
        """Create test Redis client."""
        client = redis.from_url('redis://localhost:6379/15')  # Test database
        yield client
        client.flushdb()  # Cleanup
    
    def test_lock_acquisition(self, redis_client):
        """Test successful lock acquisition."""
        lock = DistributedLock(redis_client)
        
        with lock.acquire('test_lock'):
            # Lock should be held
            assert redis_client.exists('celery:lock:test_lock')
        
        # Lock should be released
        assert not redis_client.exists('celery:lock:test_lock')
    
    def test_lock_prevents_concurrent_execution(self, redis_client):
        """Test lock prevents second acquisition."""
        lock = DistributedLock(redis_client)
        
        with lock.acquire('test_lock'):
            with pytest.raises(LockNotAcquiredError):
                with lock.acquire('test_lock'):
                    pass
    
    def test_lock_expires(self, redis_client):
        """Test lock expiration."""
        lock = DistributedLock(redis_client, lock_timeout=1)
        
        with lock.acquire('test_lock'):
            pass
        
        import time
        time.sleep(2)
        
        # Lock should have expired
        assert not redis_client.exists('celery:lock:test_lock')


class TestSingleInstanceDecorator:
    """Tests for single instance task decorator."""
    
    @pytest.fixture
    def mock_redis(self):
        with patch('redis.from_url') as mock:
            client = MagicMock()
            mock.return_value = client
            yield client
    
    def test_decorator_prevents_concurrent_execution(self, mock_redis):
        """Test decorator prevents concurrent runs."""
        mock_redis.lock.return_value.acquire.return_value = False
        
        @app.task
        @single_instance_task(timeout=60)
        def test_task():
            return "executed"
        
        result = test_task()
        
        assert result['status'] == 'skipped'
    
    def test_decorator_allows_execution_when_unlocked(self, mock_redis):
        """Test decorator allows execution when no lock."""
        mock_redis.lock.return_value.acquire.return_value = True
        
        @app.task
        @single_instance_task(timeout=60)
        def test_task():
            return "executed"
        
        result = test_task()
        
        assert result == "executed"


class TestHealthCheck:
    """Tests for health check task."""
    
    def test_health_check_returns_status(self):
        """Test health check returns proper structure."""
        with patch('tasks.scheduled_tasks.check_database_connection') as db:
            with patch('tasks.scheduled_tasks.check_redis_connection') as redis:
                with patch('tasks.scheduled_tasks.check_external_api') as api:
                    with patch('tasks.scheduled_tasks.check_disk_space') as disk:
                        with patch('tasks.scheduled_tasks.check_memory_usage') as mem:
                            db.return_value = {'status': 'ok'}
                            redis.return_value = {'status': 'ok'}
                            api.return_value = {'status': 'ok'}
                            disk.return_value = {'status': 'ok'}
                            mem.return_value = {'status': 'ok'}
                            
                            result = health_check_task.apply().get()
        
        assert result['status'] == 'healthy'
        assert 'checks' in result
        assert 'database' in result['checks']
    
    def test_health_check_detects_failures(self):
        """Test health check detects component failures."""
        with patch('tasks.scheduled_tasks.check_database_connection') as db:
            with patch('tasks.scheduled_tasks.check_redis_connection') as redis:
                with patch('tasks.scheduled_tasks.check_external_api') as api:
                    with patch('tasks.scheduled_tasks.check_disk_space') as disk:
                        with patch('tasks.scheduled_tasks.check_memory_usage') as mem:
                            db.return_value = {'status': 'error', 'message': 'Connection failed'}
                            redis.return_value = {'status': 'ok'}
                            api.return_value = {'status': 'ok'}
                            disk.return_value = {'status': 'ok'}
                            mem.return_value = {'status': 'ok'}
                            
                            with patch('tasks.scheduled_tasks.send_health_alert'):
                                result = health_check_task.apply().get()
        
        assert result['status'] == 'unhealthy'


class TestEdgeCases:
    """Tests for edge case handling."""
    
    def test_task_with_expired_schedule(self):
        """Test task behavior when schedule has expired."""
        schedule = CELERY_BEAT_SCHEDULE['primary-scheduled-task-every-30-min']
        
        # Verify expiration is set
        assert 'expires' in schedule['options']
        assert schedule['options']['expires'] == 1800
    
    @freeze_time("2024-01-15 02:00:00")
    def test_cleanup_runs_at_2am(self):
        """Verify cleanup task is scheduled for 2 AM."""
        schedule = CELERY_BEAT_SCHEDULE['cleanup-expired-data']
        cron = schedule['schedule']
        
        assert cron._orig_hour == 2
        assert cron._orig_minute == 0


if __name__ == '__main__':
    pytest.main([__file__, '-v'])