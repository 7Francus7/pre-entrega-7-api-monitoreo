from openinference.instrumentation import using_attributes
from openinference.instrumentation.langchain import LangChainInstrumentor
from phoenix.otel import register

from app.config import Settings


def init_tracing(config: Settings):
    """Instrumenta LangChain y LangGraph: cada nodo y cada llamada al LLM sale como span."""
    if not config.phoenix_collector_endpoint:
        return None
    provider = register(
        endpoint=config.phoenix_collector_endpoint,
        project_name=config.phoenix_project_name,
        batch=True,
        set_global_tracer_provider=False,
        verbose=False,
    )
    LangChainInstrumentor().instrument(tracer_provider=provider)
    return provider


def close_tracing(provider):
    """Envía los spans que quedaron en memoria antes de apagar la API."""
    if provider is not None:
        LangChainInstrumentor().uninstrument()
        provider.shutdown()


def trace_job(job_id: str):
    # La sesión agrupa las dos trazas de un trabajo con aprobación: antes y después de la pausa.
    return using_attributes(session_id=job_id, metadata={"job_id": job_id})
