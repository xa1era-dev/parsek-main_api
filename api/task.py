import datetime
import functools
import itertools
import json
import shutil
import sys
from pathlib import Path
from uuid import uuid4

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import Response, StreamingResponse
from pydantic import BaseModel

import state
from core.artifact_db import AsyncConnect
from core.schemas.orchestrator.pydantic_models import CreateTaskBody
from core.types_.base_parser import BaseParser
from core.types_.pipelines import BasePipeline
from pipelines.file_pipeline import FileArtifact, FileArtifactConfig

task_router = APIRouter(prefix="/task", tags=["task"])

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


# ── Validated create ───────────────────────────────────────────────────────────


def _load_module_schema(file_path: Path, base_class: type) -> dict:
    """Loads a module and returns its inner config schema (without the group key)."""
    from api.parser import _find_subclass, _load_module_mocked

    module, injected = _load_module_mocked(file_path)
    try:
        cls = _find_subclass(module, base_class)
        if cls is None:
            raise HTTPException(
                status_code=422,
                detail=f"No valid class found in '{file_path}'",
            )
        schema = cls.schema()
        return next(iter(schema.values()))
    finally:
        for name in injected:
            sys.modules.pop(name, None)
        sys.modules.pop(file_path.stem, None)


def _validate_conf(conf: dict, schema: dict, location: str) -> None:
    """Raises HTTPException if any conf value has a wrong type per the schema."""
    scalar_types: dict[str, type] = {
        "str": str,
        "int": int,
        "float": float,
        "bool": bool,
        "Path": str,
    }
    for key, value in conf.items():
        if key not in schema:
            raise HTTPException(
                status_code=422,
                detail=f"{location}.{key}: unknown field",
            )
        field_def = schema[key]
        if not isinstance(field_def, dict):
            continue
        if "type" in field_def:
            expected = field_def["type"]
            if isinstance(expected, list):
                if value not in expected:
                    raise HTTPException(
                        status_code=422,
                        detail=f"{location}.{key}: must be one of {expected}, got '{value}'",
                    )
            elif expected in scalar_types:
                if not isinstance(value, scalar_types[expected]):
                    raise HTTPException(
                        status_code=422,
                        detail=(
                            f"{location}.{key}: expected {expected},"
                            f" got {type(value).__name__}"
                        ),
                    )
        else:
            # nested schema (no "type" key at top level means sub-dict of fields)
            if isinstance(value, dict):
                _validate_conf(value, field_def, f"{location}.{key}")


def _relocate_paths(conf: dict, schema: dict, artifacts_dir: Path) -> dict:
    """Returns a new conf with Path-typed fields moved into artifacts_dir.

    If the original file exists it is moved; otherwise just the path is updated.
    """
    result = dict(conf)
    for key, value in conf.items():
        field_def = schema.get(key)
        if not isinstance(field_def, dict):
            continue
        if field_def.get("type") == "Path" and isinstance(value, str):
            original = Path(value)
            new_path = artifacts_dir / original.name
            if original.exists():
                shutil.copy(str(original), str(new_path))
            result[key] = str(Path("artifacts") / original.name)
        elif "type" not in field_def and isinstance(value, dict):
            result[key] = _relocate_paths(value, field_def, artifacts_dir)
    return result


def _resolve_parser_path(file: str) -> Path:
    p = Path(f"parsers/{file}")
    if not p.exists():
        p = Path(f"parsers/{file}.py")
    if not p.exists():
        raise HTTPException(status_code=404, detail=f"Parser '{file}' not found")
    return p


def _resolve_pipeline_path(file: str) -> Path:
    p = Path(f"pipelines/{file}")
    if not p.exists():
        p = Path(f"pipelines/{file}.py")
    if not p.exists():
        raise HTTPException(status_code=404, detail=f"Pipeline '{file}' not found")
    return p


@task_router.post("/", status_code=202)
async def create_task_validated(body: CreateTaskBody):
    # Load schemas and validate confs
    parser_schema = _load_module_schema(
        _resolve_parser_path(body.parser.file), BaseParser
    )
    _validate_conf(body.parser.conf, parser_schema, "parser.conf")

    pipe_schemas_in = []
    for i, pipe in enumerate(body.in_pipes):
        schema = _load_module_schema(_resolve_pipeline_path(pipe.file), BasePipeline)
        _validate_conf(pipe.conf, schema, f"in_pipes[{i}].conf")
        pipe_schemas_in.append(schema)

    pipe_schemas_out = []
    for i, pipe in enumerate(body.out_pipes):
        schema = _load_module_schema(_resolve_pipeline_path(pipe.file), BasePipeline)
        _validate_conf(pipe.conf, schema, f"out_pipes[{i}].conf")
        pipe_schemas_out.append(schema)

    # Create per-task artifacts directory
    task_uuid = str(uuid4())
    artifacts_dir = Path.cwd() / "artifacts" / task_uuid
    artifacts_dir.mkdir(parents=True, exist_ok=True)

    # Build body dict and relocate Path values
    body_dict = body.model_dump()

    body_dict["parser"]["conf"] = _relocate_paths(
        body.parser.conf, parser_schema, artifacts_dir
    )
    for i, (pipe, schema) in enumerate(zip(body.in_pipes, pipe_schemas_in)):
        body_dict["in_pipes"][i]["conf"] = _relocate_paths(
            pipe.conf, schema, artifacts_dir
        )
    for i, (pipe, schema) in enumerate(zip(body.out_pipes, pipe_schemas_out)):
        body_dict["out_pipes"][i]["conf"] = _relocate_paths(
            pipe.conf, schema, artifacts_dir
        )

    body_dict["task"]["conf"]["uuid"] = task_uuid

    resp = await state.http_client.post("/tasks/", json=body_dict)
    return Response(
        content=resp.content,
        status_code=resp.status_code,
        media_type="application/json",
    )


# ── Single task ────────────────────────────────────────────────────────────────


@task_router.get("/{uuid}/")
@proxy("GET", "/tasks/{uuid}/")
async def get_task(uuid: str): ...


@task_router.delete("/{uuid}/")
@proxy("DELETE", "/tasks/{uuid}/")
async def delete_task(uuid: str): ...


@task_router.post("/{uuid}/start/")
@proxy("POST", "/tasks/{uuid}/start/")
async def start_task(uuid: str): ...


@task_router.post("/{uuid}/pause/")
@proxy("POST", "/tasks/{uuid}/pause/")
async def pause_task(uuid: str): ...


@task_router.post("/{uuid}/stop/")
@proxy("POST", "/tasks/{uuid}/stop/")
async def stop_task(uuid: str): ...


@task_router.get("/{uuid}/status/")
@proxy("GET", "/tasks/{uuid}/status/    ")
async def task_status(uuid: str): ...


@task_router.get("/{uuid}/logs/")
async def get_logs(uuid: str, request: Request, page: int = 1):
    tag_filters = {k: v for k, v in request.query_params.items() if k != "page"}
    conn = AsyncConnect(uuid, "logs.db")

    if not conn.path.exists():
        raise HTTPException(status_code=404, detail="logs.db not found")

    clauses = [
        "EXISTS (SELECT 1 FROM tags t WHERE t.row_id = r.id AND t.key = 'worker_id')",
        "EXISTS (SELECT 1 FROM tags t WHERE t.row_id = r.id AND t.key = 'query_uuid')",
    ]
    clauses += [
        "EXISTS (SELECT 1 FROM tags t WHERE t.row_id = r.id AND t.key = ? AND t.value = ?)"
        for _ in tag_filters
    ]
    where = "WHERE " + " AND ".join(clauses)
    filter_params: list = []
    for k, v in tag_filters.items():
        filter_params.extend([k, v])

    offset = (page - 1) * PAGE_SIZE

    async with conn as db:
        async with db.execute(
            f"SELECT COUNT(*) FROM rows r {where}", filter_params
        ) as cur:
            total = (await cur.fetchone() or (0,))[0]

        async with db.execute(
            f"""
            SELECT r.id, r.content, r.level, r.timestamp,
                   EXISTS(SELECT 1 FROM attachments a WHERE a.row_id = r.id)
            FROM rows r {where}
            ORDER BY r.id ASC
            LIMIT ? OFFSET ?
            """,
            filter_params + [PAGE_SIZE, offset],
        ) as cur:
            rows = await cur.fetchall()

        items = []
        for row_id, content, level, timestamp, has_attachment in rows:
            async with db.execute(
                "SELECT key, value FROM tags WHERE row_id = ?", (row_id,)
            ) as cur:
                tags = {r[0]: r[1] for r in await cur.fetchall()}
            items.append(
                {
                    "id": row_id,
                    "content": content,
                    "level": level,
                    "timestamp": timestamp,
                    "tags": tags,
                    "has_attachment": bool(has_attachment),
                }
            )

    return {"items": items, "total": total, "page": page, "page_size": PAGE_SIZE}


@task_router.get("/{uuid}/attachment/{attachment_id}")
async def get_attachment(uuid: str, attachment_id: int):
    conn = AsyncConnect(uuid, "logs.db")

    if not conn.path.exists():
        raise HTTPException(status_code=404, detail="logs.db not found")

    async with conn as db:
        async with db.execute(
            "SELECT path FROM attachments WHERE id = ?", (attachment_id,)
        ) as cur:
            row = await cur.fetchone()

    if not row:
        raise HTTPException(status_code=404, detail="Attachment not found")

    file_path = Path(row[0])
    if not file_path.exists():
        raise HTTPException(status_code=404, detail="Attachment file not found")

    def iter_file():
        with open(file_path, "rb") as f:
            while chunk := f.read(65536):
                yield chunk

    return StreamingResponse(iter_file(), media_type="application/octet-stream")


@task_router.get("/{uuid}/artifacts/queries/")
async def get_queries(uuid: str, request: Request, page: int = 1):
    tag_filters = {k: v for k, v in request.query_params.items() if k != "page"}
    conn = AsyncConnect(uuid, "task.db")

    if not conn.path.exists():
        raise HTTPException(status_code=404, detail="task.db not found")

    clauses = ["1 = 1"]
    filter_params: list = []
    for k, v in tag_filters.items():
        clauses.append("json_extract(q.value, ?) = ?")
        filter_params.extend([f"$.{k}", v])
    where = "WHERE " + " AND ".join(clauses)

    offset = (page - 1) * PAGE_SIZE
    async with conn as db:
        async with db.execute(
            f"SELECT COUNT(*) FROM query q {where}", filter_params
        ) as cur:
            total = (await cur.fetchone() or (0,))[0]

        async with db.execute(
            f"""
            SELECT q.uuid, q.value, s.start_timestamp, s.end_timestamp, s.success
            FROM query q
            LEFT JOIN statistic s ON s.query_uuid = q.uuid {where}
            ORDER BY q.rowid ASC, s.start_timestamp ASC
            LIMIT ? OFFSET ?
            """,
            filter_params + [PAGE_SIZE, offset],
        ) as cur:
            rows = await cur.fetchall()

    items = [
        {
            "uuid": r[0],
            "value": r[1],
            "start_timestamp": r[2],
            "end_timestamp": r[3],
            "success": bool(r[4]) if r[4] is not None else None,
        }
        for r in rows
    ]
    return {"items": items, "total": total, "page": page, "page_size": PAGE_SIZE}


@task_router.get("/{uuid}/artifacts/results/{query_uuid}/")
async def get_results(uuid: str, query_uuid: str, page: int = 1):
    conn = AsyncConnect(uuid, "task.db")

    if not conn.path.exists():
        raise HTTPException(status_code=404, detail="task.db not found")

    offset = (page - 1) * PAGE_SIZE
    async with conn as db:
        async with db.execute(
            """
            SELECT r.query_uuid, r.key_to_get
            FROM result r
            WHERE r.query_uuid = ?
            ORDER BY r.rowid ASC
            LIMIT ? OFFSET ?
            """,
            (query_uuid, PAGE_SIZE, offset),
        ) as cur:
            rows = await cur.fetchall()

    items = [r[1] for r in rows]
    resp = await state.http_client.get(f"/tasks/{uuid}/")
    resp.raise_for_status()
    task = resp.text
    task = task.replace("artifacts/", f"artifacts/{uuid}/")
    task = json.loads(task)
    out_pipe_conf = task.get("config", {}).get("out_pipe", {})

    pipeline = FileArtifact.__new__(FileArtifact)
    pipeline.config = FileArtifactConfig(**out_pipe_conf)
    results = await pipeline.get_by_key(items[0])
    return results


@task_router.get("/{uuid}/speed/")
async def get_speed(uuid: str, page: int = 1):
    conn = AsyncConnect(uuid, "task.db")

    print(conn.path, flush=True)
    if not conn.path.exists():
        raise HTTPException(status_code=404, detail="task.db not found")
    async with conn as db:
        async with db.execute(
            """
            SELECT s.end_timestamp
            FROM statistic s
            WHERE s.end_timestamp is not null
            AND s.end_timestamp > ?
            """,
            (
                int(
                    (
                        datetime.datetime.now() - datetime.timedelta(seconds=60)
                    ).timestamp()
                ),
            ),
        ) as cur:
            rows = await cur.fetchall()

    return list(itertools.chain.from_iterable(rows))


@task_router.get("/{uuid}/statistics/")
async def get_statistic(uuid: str, page: int = 1):
    conn = AsyncConnect(uuid, "task.db")

    if not conn.path.exists():
        raise HTTPException(status_code=404, detail="task.db not found")
    inited, added, success, failed = [0, 0, 0, 0]
    async with conn as db:
        async with db.execute(
            """
            SELECT q.is_added, COUNT(*)
            FROM query q
            GROUP BY q.is_added
            """
        ) as cur:
            rows = await cur.fetchall()
            for is_added, count in rows:
                if is_added == 0:
                    inited = count
                elif is_added:
                    added = count
        async with db.execute(
            """
            SELECT s.success, COUNT(*)
            FROM statistic s
            GROUP BY s.success
            """
        ) as cur:
            rows = await cur.fetchall()
            for is_success, count in rows:
                if is_success == 0:
                    failed = count
                elif is_success:
                    success = count
    return {
        "init_count": inited,
        "added_count": added,
        "success_count": success,
        "fail_count": failed,
    }


@task_router.get("/{uuid}/statistic/chart/")
async def get_statistic_chart(uuid: str, minutes: int = 60):
    conn = AsyncConnect(uuid, "task.db")
    if not conn.path.exists():
        raise HTTPException(status_code=404, detail="task.db not found")

    now = int(datetime.datetime.now(tz=datetime.timezone.utc).timestamp())
    since = now - minutes * 60
    since_b = (since // 60) * 60
    now_b = (now // 60) * 60

    async with conn as db:
        async with db.execute(
            """
            WITH RECURSIVE buckets(b) AS (
                SELECT ?
                UNION ALL
                SELECT b + 60 FROM buckets WHERE b + 60 <= ?
            ),
            completed AS (
                SELECT (end_timestamp / 60) * 60 AS b,
                       COUNT(*)                                        AS speed,
                       SUM(CASE WHEN success = 0 THEN 1 ELSE 0 END)   AS errors
                FROM statistic
                WHERE end_timestamp IS NOT NULL
                  AND end_timestamp >= ? AND end_timestamp <= ?
                GROUP BY (end_timestamp / 60) * 60
            ),
            active AS (
                SELECT bk.b,
                       COUNT(DISTINCT s.worker_id) AS threads
                FROM buckets bk
                LEFT JOIN statistic s
                    ON s.start_timestamp < bk.b + 60
                   AND (s.end_timestamp IS NULL OR s.end_timestamp >= bk.b)
                GROUP BY bk.b
            )
            SELECT bk.b,
                   COALESCE(c.speed,   0) AS speed,
                   COALESCE(c.errors,  0) AS errors,
                   COALESCE(a.threads, 0) AS threads
            FROM buckets bk
            LEFT JOIN completed c ON c.b = bk.b
            LEFT JOIN active    a ON a.b = bk.b
            ORDER BY bk.b ASC
            """,
            (since_b, now_b, since, now),
        ) as cur:
            rows = await cur.fetchall()

    return {
        "labels": [r[0] for r in rows],
        "speed": [r[1] for r in rows],
        "errors": [r[2] for r in rows],
        "threads": [r[3] for r in rows],
    }
