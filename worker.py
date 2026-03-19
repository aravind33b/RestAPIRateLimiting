import asyncio
import httpx
import json
import logging
import os
import hashlib
from datetime import datetime
from pydantic import BaseModel, Field
from arq import create_pool
from arq.connections import RedisSettings

# Configure Logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# --- 1. DATA MODELS ---
class SilverExperiment(BaseModel):
    experiment_id: str
    status: str
    value: float
    processed_at: datetime = Field(default_factory=datetime.now)
    source_hash: str

# --- 2. TRANSFORMATION LOGIC ---
def transform_to_silver(bronze_path: str):
    with open(bronze_path, "r") as f:
        raw = json.load(f)
    
    raw_content = json.dumps(raw, sort_keys=True)
    source_hash = hashlib.sha256(raw_content.encode()).hexdigest()
    
    silver_record = SilverExperiment(
        experiment_id=raw["id"],
        status=raw["status"],
        value=raw.get("value", 0.0),
        source_hash=source_hash
    )
    
    silver_path = bronze_path.replace("bronze_", "silver_")
    with open(silver_path, "w") as f:
        f.write(silver_record.model_dump_json(indent=2))
    
    logger.info(f"SILVER SUCCESS: {silver_path}")

# --- 3. RATE LIMITER & REFILL ---
async def check_rate_limit(redis):
    tokens = await redis.get("api_tokens")
    if tokens and int(tokens) > 0:
        await redis.decr("api_tokens")
        return True
    return False

async def refill_tokens(redis):
    while True:
        await asyncio.sleep(5) # Refill every 5 seconds
        await redis.set("api_tokens", 5)
        logger.info("REFILL: Added 5 tokens to the bucket")

# --- 4. THE CORE TASK (WITH BACK-OFF) ---
async def sync_benchling_task(ctx, experiment_id: str):
    redis = ctx['redis']
    logger.info(f"Worker picked up Experiment: {experiment_id}")

    # --- THE BACK-OFF LOGIC ---
    # This loop forces the worker to wait until a token is available
    while not await check_rate_limit(redis):
        logger.warning(f"{experiment_id} RATE LIMIT HIT: Backing off for 1s...")
        await asyncio.sleep(1) 

    # --- PROCEED ONCE TOKEN ACQUIRED ---
    raw_data = {
        "id": experiment_id, 
        "status": "COMPLETED", 
        "value": 99.2
    }

    os.makedirs("./data", exist_ok=True)

    # Save Bronze
    bronze_path = f"./data/bronze_{experiment_id}.json"
    with open(bronze_path, "w") as f:
        json.dump(raw_data, f)
    logger.info(f"BRONZE SAVED: {bronze_path}")

    # Process Silver
    try:
        transform_to_silver(bronze_path)
        logger.info(f"Medallion Flow Complete for {experiment_id}")
    except Exception as e:
        logger.error(f"Silver Transformation failed: {e}")

# --- 5. ARQ SETTINGS ---
class WorkerSettings:
    functions = [sync_benchling_task]
    redis_settings = RedisSettings(host='redis')
    
    async def on_startup(ctx):
        await ctx['redis'].set("api_tokens", 5)
        asyncio.create_task(refill_tokens(ctx['redis']))