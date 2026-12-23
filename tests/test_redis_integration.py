import os
import unittest
from uuid import uuid4

from langgraph.checkpoint.redis.aio import AsyncRedisSaver
from langgraph.types import Command

from app.config import Settings
from app.workflow import build_workflow

REDIS_URL = os.getenv("REDIS_TEST_URL")


@unittest.skipUnless(REDIS_URL, "Requiere Redis 8 o Redis Stack mediante REDIS_TEST_URL")
class RedisCheckpointTests(unittest.IsolatedAsyncioTestCase):
    async def test_resume_after_reopening_saver(self):
        thread_id = str(uuid4())
        thread = {"configurable": {"thread_id": thread_id}}
        async with AsyncRedisSaver.from_conn_string(REDIS_URL) as saver:
            await saver.asetup()
            workflow = build_workflow(saver, Settings(_env_file=None))
            result = await workflow.ainvoke({
                "query": "Ventas 2025-01 y 2026-01", "action": "publish"
            }, thread)
            self.assertIn("__interrupt__", result)
            self.assertNotIn("published", result)

        async with AsyncRedisSaver.from_conn_string(REDIS_URL) as saver:
            await saver.asetup()
            try:
                workflow = build_workflow(saver, Settings(_env_file=None))
                result = await workflow.ainvoke(Command(resume=True), thread)
                self.assertTrue(result["published"])
                self.assertTrue(result["completed"])
            finally:
                await saver.adelete_thread(thread_id)
