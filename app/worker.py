import asyncio
import json
import logging

from langgraph.types import Command

from app.observability import trace_job
from app.store import CONSUMER, GROUP, STREAM, get_job, update

log = logging.getLogger(__name__)


async def execute(redis, workflow, job_id):
    job = await get_job(redis, job_id)
    if not job or job.get("status") in {"DONE", "FAILED", "REJECTED"}:
        return
    thread = {"configurable": {"thread_id": job_id}}
    await update(redis, job_id, status="RUNNING")
    with trace_job(job_id):
        snapshot = await workflow.aget_state(thread)
        if snapshot.values:
            if snapshot.next:
                interrupted = any(task.interrupts for task in snapshot.tasks)
                if interrupted and "decision" in job:
                    payload = Command(resume=json.loads(job["decision"]))
                elif interrupted:
                    await update(redis, job_id, status="WAITING_APPROVAL",
                                 approval=json.dumps({"report": snapshot.values.get("report")}))
                    return
                else:
                    payload = None
            else:
                payload = None
        else:
            payload = {"query": job["query"], "action": job["action"]}
        if payload is not None or snapshot.next:
            result = await workflow.ainvoke(payload, thread)
        else:
            result = snapshot.values
        if result.get("__interrupt__"):
            approval = result["__interrupt__"][0].value
            await update(redis, job_id, status="WAITING_APPROVAL", approval=json.dumps(approval))
            return
        status = "REJECTED" if result.get("approved") is False else "DONE"
        await update(redis, job_id, status=status, result=json.dumps(result, ensure_ascii=False))


async def process(redis, workflow, message_id, job_id):
    try:
        await execute(redis, workflow, job_id)
    except Exception as exc:
        log.exception("Falló el trabajo %s", job_id)
        await update(redis, job_id, status="FAILED",
                     error=f"Falló la ejecución del grafo ({type(exc).__name__}).")
    await redis.xack(STREAM, GROUP, message_id)


async def guarded(redis, workflow, message_id, job_id):
    try:
        await process(redis, workflow, message_id, job_id)
    except Exception:
        # Sin acceso a Redis no se puede registrar el fallo: el mensaje queda
        # pendiente y se recupera al reiniciar.
        log.exception("No se pudo guardar el estado del trabajo %s", job_id)


async def worker(redis, workflow, config):
    """Consume la cola y corre hasta worker_concurrency trabajos a la vez."""
    slots = asyncio.Semaphore(config.worker_concurrency)
    # Un consumidor fijo recupera sus entradas pendientes al reiniciar.
    recovering, last_id = True, "0"
    async with asyncio.TaskGroup() as running:
        while True:
            await slots.acquire()
            try:
                entries = await redis.xreadgroup(
                    GROUP, CONSUMER, {STREAM: last_id if recovering else ">"},
                    count=1, **({} if recovering else {"block": 1000})
                )
            except Exception:
                slots.release()
                log.exception("Error al consumir la cola")
                await asyncio.sleep(2)
                continue
            if not entries or not entries[0][1]:
                slots.release()
                recovering = False
                continue
            message_id, fields = entries[0][1][0]
            last_id = message_id
            task = running.create_task(guarded(redis, workflow, message_id, fields["job_id"]))
            task.add_done_callback(lambda _: slots.release())
