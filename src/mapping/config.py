from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration. Environment variables use the MAP_ prefix."""

    model_config = SettingsConfigDict(env_prefix="MAP_", extra="ignore")

    database_url: str = "postgresql://mapping:mapping@localhost:5432/mapping"
    redis_url: str = "redis://localhost:6380/0"
    kafka_brokers: str = "localhost:19092"
    store: str = "postgres"
    broker: str = "kafka"
    http_host: str = "0.0.0.0"
    http_port: int = 8090
    public_url: str = "http://127.0.0.1:8090"
    enable_demo: bool = True
    operator_token: str = "dev-operator"
    h3_resolution: int = 9
    clock_skew_seconds: int = 120
    max_age_seconds: int = 7 * 24 * 3600
    max_speed_kph: float = 200
    max_accuracy_m: float = 40
    dedup_ttl_seconds: int = 24 * 3600
    sweeper_interval_seconds: float = 15
    rule_version: str = "rules-v1"
    instance_id: str = ""
    rate_per_second: float = 20
    rate_burst: int = 40
    topic_partitions: int = Field(default=4)


def get_settings() -> Settings:
    return Settings()
