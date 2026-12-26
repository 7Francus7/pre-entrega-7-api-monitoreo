"""Envía cinco trabajos simultáneos y mide la espera completa del cliente."""
import asyncio
import math
import os
import time

import httpx


async def main():
    base = os.getenv("API_URL", "http://localhost:8000")
    async with httpx.AsyncClient(base_url=base, timeout=30) as client:
        async def run(index):
            started = time.perf_counter()
            response = await client.post("/tasks", json={
                "query": "Compará ventas de 2025-01 y 2026-01", "action": "analyze"
            })
            response.raise_for_status()
            job_id = response.json()["job_id"]
            async with asyncio.timeout(180):
                while True:
                    response = await client.get(f"/tasks/{job_id}")
                    response.raise_for_status()
                    status = response.json()["status"]
                    if status in {"DONE", "FAILED", "REJECTED", "WAITING_APPROVAL"}:
                        elapsed = time.perf_counter() - started
                        print(f"{index}: {job_id} {status} {elapsed:.3f}s")
                        if status != "DONE":
                            raise RuntimeError(f"Trabajo {job_id}: {status}")
                        return elapsed
                    await asyncio.sleep(0.2)

        times = await asyncio.gather(*(run(i) for i in range(1, 6)))
        p95 = sorted(times)[math.ceil(0.95 * len(times)) - 1]
        print(f"p95 cliente (5 trabajos, rango más cercano): {p95:.3f}s")
        print("Consultá el p95 de las trazas y el costo en Phoenix (http://localhost:6006).")


if __name__ == "__main__":
    asyncio.run(main())
