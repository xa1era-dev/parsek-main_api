from __future__ import annotations

import httpx
import redis.asyncio as aioredis

redis_client: aioredis.Redis
http_client: httpx.AsyncClient