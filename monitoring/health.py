"""
Health check endpoints for Celery workers and beat scheduler.
"""
from flask import Flask, jsonify
from celeryconfig.app import app as celery_app
import redis
from datetime import datetime, timezone, timedelta

health_app = Flask(__name__)


@health_app.route('/health')
def health():
    """Basic health check endpoint."""
    return jsonify({'status': 'healthy'})


@health_app.route('/health/detailed')
def detailed_health():
    """
    Detailed health check including:
    - Celery worker status
    - Beat scheduler status
    - Queue lengths
    - Redis connectivity
    """
    checks = {}
    overall_healthy = True
    
    # Check Redis connection
    try:
        redis_client = redis.from_url(celery_app.conf.broker_url)
        redis_client.ping()
        checks['redis'] = {'status': 'ok'}
    except Exception as e:
        checks['redis'] = {'status': 'error', 'message': str(e)}
        overall_healthy = False
    
    # Check Celery workers
    try:
        inspector = celery_app.control.inspect()
        active_workers = inspector.active()
        
        if active_workers:
            checks['workers'] = {
                'status': 'ok',
                'count': len(active_workers),
                'details': {
                    name: len(tasks) for name, tasks in active_workers.items()
                }
            }
        else:
            checks['workers'] = {
                'status': 'warning',
                'message': 'No active workers found'
            }
    except Exception as e:
        checks['workers'] = {'status': 'error', 'message': str(e)}
        overall_healthy = False
    
    # Check beat scheduler (via heartbeat key in Redis)
    try:
        redis_client = redis.from_url(celery_app.conf.broker_url)
        beat_heartbeat = redis_client.get('celery:beat:heartbeat')
        
        if beat_heartbeat:
            last_beat = datetime.fromisoformat(beat_heartbeat.decode())
            age = (datetime.now(timezone.utc) - last_beat).total_seconds()
            
            if age < 120:  # Beat should tick every minute
                checks['beat'] = {
                    'status': 'ok',
                    'last_tick_seconds_ago': age
                }
            else:
                checks['beat'] = {
                    'status': 'warning',
                    'message': f'Last tick was {age} seconds ago'
                }
        else:
            checks['beat'] = {
                'status': 'warning',
                'message': 'No heartbeat found'
            }
    except Exception as e:
        checks['beat'] = {'status': 'error', 'message': str(e)}
    
    # Check queue lengths
    try:
        redis_client = redis.from_url(celery_app.conf.broker_url)
        queues = ['default', 'scheduled', 'priority']
        queue_lengths = {}
        
        for queue in queues:
            length = redis_client.llen(queue)
            queue_lengths[queue] = length
        
        checks['queues'] = {
            'status': 'ok',
            'lengths': queue_lengths
        }
    except Exception as e:
        checks['queues'] = {'status': 'error', 'message': str(e)}
    
    return jsonify({
        'status': 'healthy' if overall_healthy else 'unhealthy',
        'timestamp': datetime.now(timezone.utc).isoformat(),
        'checks': checks
    })


@health_app.route('/metrics')
def metrics():
    """Prometheus metrics endpoint."""
    from prometheus_client import generate_latest, CONTENT_TYPE_LATEST
    from flask import Response
    
    return Response(
        generate_latest(),
        mimetype=CONTENT_TYPE_LATEST
    )


if __name__ == '__main__':
    health_app.run(host='0.0.0.0', port=8080)