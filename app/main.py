import asyncio
import json
from contextlib import asynccontextmanager, suppress
from typing import Literal
from uuid import UUID, uuid4

from fastapi import FastAPI, HTTPException, Request, status
from langgraph.checkpoint.redis.aio import AsyncRedisSaver
from pydantic import BaseModel, Field
from redis.asyncio import BlockingConnectionPool, Redis

from app.config import Settings, settings
from app.observability import close_tracing, init_tracing
from app.store import approve, enqueue, get_job, initialize_queue
from app.worker import worker
from app.workflow import build_workflow


def redis_client(config: Settings, **options) -> Redis:
    """Cliente con conexiones acotadas: si están todas en uso espera, en vez de abrir más."""
    return Redis.from_pool(BlockingConnectionPool.from_url(
        config.redis_url, max_connections=config.redis_max_connections, timeout=30, **options
    ))


@asynccontextmanager
async def lifespan(app: FastAPI):
    config = settings()
    redis = redis_client(config, decode_responses=True)
    checkpoint_redis = redis_client(config)
    await redis.ping()
    await initialize_queue(redis)
    tracing = init_tracing(config)
    async with AsyncRedisSaver.from_conn_string(redis_client=checkpoint_redis) as saver:
        await saver.asetup()
        app.state.redis = redis
        workflow = build_workflow(saver, config)
        consumer = asyncio.create_task(worker(redis, workflow, config))
        try:
            yield
        finally:
            consumer.cancel()
            with suppress(asyncio.CancelledError):
                await consumer
            await redis.aclose()
            await checkpoint_redis.aclose()
            await asyncio.to_thread(close_tracing, tracing)


app = FastAPI(title="API de análisis multiagente", lifespan=lifespan)


class TaskRequest(BaseModel):
    query: str = Field(min_length=1, max_length=1000)
    action: Literal["analyze", "publish"] = "analyze"


class ApprovalRequest(BaseModel):
    approved: bool


@app.post("/tasks", status_code=status.HTTP_202_ACCEPTED)
async def create_task(body: TaskRequest, request: Request):
    job_id = str(uuid4())
    await enqueue(request.app.state.redis, job_id, body.query, body.action)
    return {"job_id": job_id, "status": "PENDING"}


@app.get("/tasks/{job_id}")
async def task_status(job_id: UUID, request: Request):
    job = await get_job(request.app.state.redis, str(job_id))
    if not job:
        raise HTTPException(status_code=404, detail="Trabajo inexistente")
    for field in ("result", "approval"):
        if field in job:
            job[field] = json.loads(job[field])
    return {"job_id": str(job_id), **job}


@app.post("/tasks/{job_id}/approve", status_code=status.HTTP_202_ACCEPTED)
async def approve_task(job_id: UUID, body: ApprovalRequest, request: Request):
    redis = request.app.state.redis
    if not await get_job(redis, str(job_id)):
        raise HTTPException(status_code=404, detail="Trabajo inexistente")
    if not await approve(redis, str(job_id), body.approved):
        raise HTTPException(status_code=409, detail="El trabajo no espera aprobación")
    return {"job_id": str(job_id), "status": "PENDING"}
