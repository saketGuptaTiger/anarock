"""Celery app — nudge scheduling and feature recomputation."""

from __future__ import annotations

from celery import Celery
from celery.schedules import crontab

from config.settings import settings

celery_app = Celery(
    "anarock",
    broker=settings.celery_broker_url,
    backend=settings.celery_result_backend,
)

celery_app.conf.update(
    task_serializer="json",
    accept_content=["json"],
    result_serializer="json",
    timezone="Asia/Kolkata",
    enable_utc=True,
    task_routes={
        "src.scheduling.tasks.recompute_user_features": {"queue": "features"},
        "src.scheduling.tasks.schedule_nudge": {"queue": "delivery"},
        "src.scheduling.tasks.run_daily_nudge_pipeline": {"queue": "delivery"},
    },
    beat_schedule={
        "recompute-features-hourly": {
            "task": "src.scheduling.tasks.recompute_user_features",
            "schedule": crontab(minute=0),  # every hour
        },
        "daily-nudge-pipeline": {
            "task": "src.scheduling.tasks.run_daily_nudge_pipeline",
            "schedule": crontab(hour=6, minute=0),  # 6 AM IST daily
        },
    },
)

celery_app.autodiscover_tasks(["src.scheduling"])
