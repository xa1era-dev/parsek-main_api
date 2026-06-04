from contextlib import asynccontextmanager

import httpx
import redis.asyncio as aioredis
import uvicorn
from fastapi import FastAPI

import config
import state
from api import router as api_router


@asynccontextmanager
async def lifespan(app: FastAPI):
    state.redis_client = aioredis.Redis(
        host=config.REDIS_HOST,
        port=config.REDIS_PORT,
        decode_responses=True,
    )
    state.http_client = httpx.AsyncClient(
        base_url=f"http://{config.ORCHESTRATOR_HOST}:{config.ORCHESTRATOR_PORT}",
        timeout=30.0,
    )
    yield
    await state.redis_client.aclose()
    await state.http_client.aclose()


app = FastAPI(title="Web Console", lifespan=lifespan)
app.include_router(api_router)


if __name__ == "__main__":
    uvicorn.run(app, host=config.HTTP_HOST, port=config.HTTP_PORT)