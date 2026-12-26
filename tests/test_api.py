import asyncio
import json
import unittest
from contextlib import suppress
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

import httpx
from fakeredis import FakeServer
from fakeredis.aioredis import FakeRedis
from langgraph.checkpoint.memory import InMemorySaver

from app.config import Settings
from app.main import app
from app.store import initialize_queue
from app.worker import execute, worker
from app.workflow import build_workflow


class SlowWorkflow:
    """Grafo falso que cuenta cuántos trabajos corren a la vez."""

    def __init__(self, delay=0.2):
        self.delay = delay
        self.active = self.peak = 0

    async def aget_state(self, thread):
        return SimpleNamespace(values={}, next=(), tasks=())

    async def ainvoke(self, payload, thread):
        self.active += 1
        self.peak = max(self.peak, self.active)
        await asyncio.sleep(self.delay)
        self.active -= 1
        return {"summary": "ok"}


class ApiTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.redis = FakeRedis(decode_responses=True)
        await initialize_queue(self.redis)
        self.config = Settings(_env_file=None)
        self.workflow = build_workflow(InMemorySaver(), self.config)
        app.state.redis = self.redis
        self.consumer = asyncio.create_task(worker(self.redis, self.workflow, self.config))
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")

    async def asyncTearDown(self):
        self.consumer.cancel()
        with suppress(asyncio.CancelledError):
            await self.consumer
        await self.client.aclose()
        await self.redis.aclose()

    async def submit(self, action="analyze"):
        response = await self.client.post("/tasks", json={
            "query": "Compará ventas de 2025-01 y 2026-01", "action": action
        })
        self.assertEqual(response.status_code, 202)
        return response.json()["job_id"]

    async def wait_for(self, job_id, statuses):
        async with asyncio.timeout(15):
            while True:
                response = await self.client.get(f"/tasks/{job_id}")
                response.raise_for_status()
                job = response.json()
                if job["status"] in statuses:
                    return job
                await asyncio.sleep(0.03)

    async def test_five_concurrent(self):
        ids = await asyncio.gather(*(self.submit() for _ in range(5)))
        jobs = await asyncio.gather(*(self.wait_for(i, {"DONE", "FAILED"}) for i in ids))
        self.assertTrue(all(j["status"] == "DONE" for j in jobs))
        self.assertTrue(all("50.00 %" in j["result"]["summary"] for j in jobs))

    async def test_approval_and_duplicate(self):
        job_id = await self.submit("publish")
        job = await self.wait_for(job_id, {"WAITING_APPROVAL", "FAILED"})
        self.assertEqual(job["status"], "WAITING_APPROVAL")
        self.assertNotIn("result", job)
        responses = await asyncio.gather(*(self.client.post(
            f"/tasks/{job_id}/approve", json={"approved": True}
        ) for _ in range(2)))
        self.assertEqual(sorted(r.status_code for r in responses), [202, 409])
        job = await self.wait_for(job_id, {"DONE", "FAILED"})
        self.assertTrue(job["result"]["published"])

    async def test_rejection(self):
        job_id = await self.submit("publish")
        await self.wait_for(job_id, {"WAITING_APPROVAL"})
        await self.client.post(f"/tasks/{job_id}/approve", json={"approved": False})
        job = await self.wait_for(job_id, {"REJECTED", "FAILED"})
        self.assertFalse(job["result"]["published"])

    async def test_unknown_and_invalid(self):
        self.assertEqual((await self.client.get(f"/tasks/{uuid4()}")).status_code, 404)
        self.assertEqual((await self.client.post("/tasks", json={"query": ""})).status_code, 422)

    async def test_failed_execution(self):
        self.consumer.cancel()
        with suppress(asyncio.CancelledError):
            await self.consumer
        job_id = await self.submit()
        with patch.object(self.workflow.__class__, "ainvoke", side_effect=RuntimeError("fallo simulado")):
            # El consumidor registra FAILED antes de confirmar el mensaje.
            self.consumer = asyncio.create_task(worker(self.redis, self.workflow, self.config))
            job = await self.wait_for(job_id, {"FAILED"})
        self.assertEqual(job["status"], "FAILED")

    async def use_worker(self, workflow, limit, fresh=True):
        """Arranca otro worker; fresh=True usa además una cola vacía."""
        self.consumer.cancel()
        with suppress(asyncio.CancelledError):
            await self.consumer
        if fresh:
            await self.redis.aclose()
            self.redis = app.state.redis = FakeRedis(server=FakeServer(), decode_responses=True)
            await initialize_queue(self.redis)
        config = Settings(_env_file=None, worker_concurrency=limit)
        self.consumer = asyncio.create_task(worker(self.redis, workflow, config))

    async def test_jobs_overlap_up_to_limit(self):
        for limit in (5, 2):
            workflow = SlowWorkflow()
            await self.use_worker(workflow, limit)
            ids = await asyncio.gather(*(self.submit() for _ in range(5)))
            await asyncio.gather(*(self.wait_for(i, {"DONE"}) for i in ids))
            self.assertEqual(workflow.peak, limit)

    async def test_pending_jobs_recovered_after_restart(self):
        # Con los tres lugares ocupados se corta el worker: los mensajes quedan sin confirmar.
        await self.use_worker(SlowWorkflow(delay=60), 3)
        ids = await asyncio.gather(*(self.submit() for _ in range(3)))
        await asyncio.gather(*(self.wait_for(i, {"RUNNING"}) for i in ids))
        await self.use_worker(SlowWorkflow(), 3, fresh=False)
        await asyncio.gather(*(self.wait_for(i, {"DONE"}) for i in ids))
