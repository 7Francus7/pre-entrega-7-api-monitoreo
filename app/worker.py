import asyncio
import json
import logging

from langgraph.types import Command

from app.observability import trace_job
from app.store import CONSUMER, GROUP, STREAM, get_job, update

log = logging.getLogger(__name__)


async def execute(redis, workflow, config, job_id):
    job = await get_job(redis, job_id)
    if not job or job.get("status") in {"DONE", "FAILED", "REJECTED"}:
        return
    thread = {"configurable": {"thread_id": job_id}}
    await update(redis, job_id, status="RUNNING")
    with trace_job(config, job_id):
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
        status = "REJECTED" if result.get("summary") == "Publicación rechazada." else "DONE"
        await update(redis, job_id, status=status, result=json.dumps(result, ensure_ascii=False))


async def worker(redis, workflow, config):
    # Un consumidor fijo recupera sus entradas pendientes al reiniciar.
    recovering = True
    while True:
        try:
            entries = await redis.xreadgroup(
                GROUP, CONSUMER, {STREAM: "0" if recovering else ">"},
                count=1, **({} if recovering else {"block": 1000})
            )
            if not entries or not entries[0][1]:
                recovering = False
                continue
            for _, messages in entries:
                for message_id, fields in messages:
                    job_id = fields["job_id"]
                    try:
                        await execute(redis, workflow, config, job_id)
                    except Exception:
                        log.exception("Falló el trabajo %s", job_id)
                        await update(redis, job_id, status="FAILED", error="Falló la ejecución del grafo.")
                    await redis.xack(STREAM, GROUP, message_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("Error al consumir la cola")
            await asyncio.sleep(2)
