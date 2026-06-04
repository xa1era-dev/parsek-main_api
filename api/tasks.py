import functools

from fastapi import APIRouter, Response
from pydantic import BaseModel

import state

tasks_router = APIRouter(prefix="/tasks", tags=["tasks"])


PAGE_SIZE = 25


def proxy(method: str, path_template: str):
    """Декоратор: проксирует вызов на оркестратор.

    path_template форматируется через str.format(**path_kwargs).
    Pydantic-модели из kwargs сериализуются как JSON-тело запроса.
    """

    def decorator(func):
        @functools.wraps(func)
        async def wrapper(**kwargs):
            json_body = None
            path_kwargs: dict = {}
            for k, v in kwargs.items():
                if isinstance(v, BaseModel):
                    json_body = v.model_dump()
                else:
                    path_kwargs[k] = v

            path = path_template.format(**path_kwargs)
            resp = await state.http_client.request(method, path, json=json_body)
            return Response(
                content=resp.content,
                status_code=resp.status_code,
                media_type="application/json",
            )

        return wrapper

    return decorator


@tasks_router.get("/")
@proxy("GET", "/tasks/{uuid}/")
async def list_tasks(page: int = 1): ...
