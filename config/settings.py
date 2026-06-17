from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    # PostgreSQL
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "anarock"
    postgres_user: str = "anarock"
    postgres_password: str = "anarock"

    # Redis
    redis_host: str = "localhost"
    redis_port: int = 6379
    redis_db: int = 0

    # Kafka
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_user_batch_topic: str = "nudge.user_batches"
    kafka_nudge_decisions_topic: str = "nudge.decisions"
    kafka_nudge_log_topic: str = "nudge.log"
    kafka_partitions: int = 8

    # Celery
    celery_broker_url: str = "redis://localhost:6379/1"
    celery_result_backend: str = "redis://localhost:6379/2"

    # Decision engine thresholds
    propensity_threshold: float = 0.35
    frequency_cap_hours: int = 48
    max_nudges_per_cap_window: int = 1
    content_rank_top_k: int = 3

    # Send-time model
    send_time_buckets: int = 48  # 30-min buckets over 24h
    send_time_default_hour: int = 8
    send_time_epsilon: float = 0.10  # ε-greedy exploration for new users

    # Model paths (ONNX)
    propensity_model_path: str = "models/artifacts/propensity.onnx"
    content_ranker_model_path: str = "models/artifacts/content_ranker.pkl"

    @property
    def postgres_dsn(self) -> str:
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def redis_url(self) -> str:
        return f"redis://{self.redis_host}:{self.redis_port}/{self.redis_db}"

    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"


settings = Settings()
