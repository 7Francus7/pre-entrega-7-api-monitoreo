from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")
    redis_url: str = "redis://localhost:6379"
    langsmith_tracing: bool = False
    langsmith_project: str = "pre-entrega-7"
    langsmith_api_key: str = ""
    enable_llm: bool = False
    openai_api_key: str = ""
    openai_model: str = "gpt-4o-mini"


@lru_cache
def settings() -> Settings:
    return Settings()
