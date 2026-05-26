from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="DEVICE_")

    queue_max_size: int = 10_000
    worker_batch_size: int = 250
    worker_flush_interval_ms: int = 50
    event_loop_lag_interval_ms: int = 250
    max_payload_bytes: int = 32_000


settings = Settings()
