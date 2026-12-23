from contextlib import contextmanager
from functools import lru_cache

from langsmith import Client, tracing_context

from app.config import Settings


@lru_cache
def tracing_client(api_key: str):
    return Client(api_key=api_key)


@contextmanager
def trace_job(config: Settings, job_id: str):
    enabled = config.langsmith_tracing and bool(config.langsmith_api_key)
    with tracing_context(
        enabled=enabled,
        client=tracing_client(config.langsmith_api_key) if enabled else None,
        project_name=config.langsmith_project,
        metadata={"thread_id": job_id, "job_id": job_id},
    ):
        yield
