import json

from redis.exceptions import ResponseError, WatchError

STREAM = "agent:queue"
GROUP = "agent:workers"
CONSUMER = "api-worker"


def job_key(job_id):
    return f"agent:job:{job_id}"


async def initialize_queue(redis):
    try:
        await redis.xgroup_create(STREAM, GROUP, id="0", mkstream=True)
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


async def enqueue(redis, job_id, query, action):
    async with redis.pipeline(transaction=True) as pipe:
        pipe.hset(job_key(job_id), mapping={
            "query": query, "action": action, "status": "PENDING"
        })
        pipe.xadd(STREAM, {"job_id": job_id})
        await pipe.execute()


async def approve(redis, job_id, decision):
    key = job_key(job_id)
    while True:
        async with redis.pipeline(transaction=True) as pipe:
            try:
                await pipe.watch(key)
                status = await pipe.hget(key, "status")
                if status != "WAITING_APPROVAL":
                    return False
                pipe.multi()
                pipe.hset(key, mapping={"decision": json.dumps(decision), "status": "PENDING"})
                pipe.xadd(STREAM, {"job_id": job_id})
                await pipe.execute()
                return True
            except WatchError:
                continue


async def update(redis, job_id, **fields):
    await redis.hset(job_key(job_id), mapping=fields)


async def get_job(redis, job_id):
    return await redis.hgetall(job_key(job_id))
