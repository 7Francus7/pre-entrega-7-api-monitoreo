from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")
    redis_url: str = "redis://localhost:6379"
    # Por cliente, y la API usa dos: uno para los jobs y otro para los checkpoints.
    redis_max_connections: int = 10
    worker_concurrency: int = 5
    # Vacío = sin trazas.
    phoenix_collector_endpoint: str = ""
    phoenix_project_name: str = "pre-entrega-7"
    enable_llm: bool = False
    google_api_key: str = ""
    gemini_model: str = "gemini-3.5-flash-lite"


@lru_cache
def settings() -> Settings:
    return Settings()
