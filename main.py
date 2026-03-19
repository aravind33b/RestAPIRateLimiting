from fastapi import FastAPI
from arq import create_pool
from arq.connections import RedisSettings

app = FastAPI()

@app.on_event("startup")
async def startup():
    # Connect to Redis for the Task Queue
    app.state.arq_pool = await create_pool(RedisSettings(host='redis'))

@app.post("/sync/{experiment_id}")
async def trigger_sync(experiment_id: str):
    # Dispatch the job to the background worker
    await app.state.arq_pool.enqueue_job('sync_benchling_task', experiment_id)
    return {"status": "Queued in Redis", "experiment_id": experiment_id}