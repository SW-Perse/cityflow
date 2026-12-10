"""Processor settings: infrastructure from the repo .env files, tuning from PROCESSOR_* vars."""

from pathlib import Path

from psycopg.conninfo import make_conninfo
from pydantic_settings import BaseSettings, SettingsConfigDict

from .rules import Thresholds

_ROOT = Path(__file__).resolve().parent.parent


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=(_ROOT / ".env.example", _ROOT / ".env"),
        extra="ignore",
    )

    # Infrastructure (names match .env.example; the processor runs on the host, see plan D16).
    kafka_bootstrap_servers: str | None = None
    kafka_host_port: int = 9092
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str
    postgres_user: str
    postgres_password: str
    clickhouse_host: str = "localhost"
    clickhouse_http_port: int = 8123
    clickhouse_db: str
    clickhouse_user: str
    clickhouse_password: str

    # Kafka
    processor_group_id: str = "cityflow-processor"
    processor_topic: str = "parking-events"
    processor_dlq_topic: str = "parking-events.dlq"

    # Batch loop (plan D4): up to N messages or T seconds, whichever comes first.
    processor_batch_size: int = 500
    processor_batch_timeout_s: float = 1.0
    processor_reference_ttl_s: float = 30.0
    processor_retry_budget_s: float = 120.0  # must stay well below max.poll.interval.ms (5 min)
    processor_max_isolated_failures: int = 10
    processor_log_level: str = "INFO"

    # Event time sanity (relative to the processor clock, plan section 5.1).
    processor_future_skew_s: int = 300

    # Quality thresholds (plan section 6.3).
    processor_stale_after_s: int = 86_400
    processor_drift_min_vehicles: int = 20
    processor_drift_pct: float = 0.05
    processor_drop_pct: float = 0.30
    processor_drop_window_s: int = 60
    processor_contradiction_window_s: int = 30

    @property
    def bootstrap_servers(self) -> str:
        return self.kafka_bootstrap_servers or f"localhost:{self.kafka_host_port}"

    @property
    def postgres_dsn(self) -> str:
        return make_conninfo(
            host=self.postgres_host,
            port=self.postgres_port,
            dbname=self.postgres_db,
            user=self.postgres_user,
            password=self.postgres_password,
            connect_timeout=5,
        )

    @property
    def thresholds(self) -> Thresholds:
        return Thresholds(
            drift_min_vehicles=self.processor_drift_min_vehicles,
            drift_pct=self.processor_drift_pct,
            drop_pct=self.processor_drop_pct,
            drop_window_s=self.processor_drop_window_s,
            contradiction_window_s=self.processor_contradiction_window_s,
            stale_after_s=self.processor_stale_after_s,
        )
