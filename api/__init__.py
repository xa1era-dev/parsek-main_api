from pathlib import Path

from fastapi import APIRouter

from api.parser import is_parser
from api.parser import router as parser_router
from api.pipeline import is_source_pipeline, is_transform_pipeline
from api.pipeline import router as pipeline_router
from api.task import task_router as task_router
from api.tasks import tasks_router as tasks_router
from config import PARSERS_PATH, PIPELINES_PATH

router = APIRouter(prefix="")
router.include_router(tasks_router)
router.include_router(task_router)
router.include_router(parser_router)
router.include_router(pipeline_router)


def _get_pathes(path_dir: Path):
    if not path_dir.is_dir():
        return []
    return [f for f in path_dir.iterdir() if "__pycache__" not in str(f)]


@router.get("/parsers/")
async def get_parsers():
    pathes = _get_pathes(Path(PARSERS_PATH))
    for path in list(pathes):
        pathes.extend(_get_pathes(path))
    return [f.relative_to(PARSERS_PATH) for f in pathes if f.is_file() and is_parser(f)]


@router.get("/pipelines/")
async def get_pipelines():
    pathes = _get_pathes(Path(PIPELINES_PATH))
    for path in list(pathes):
        pathes.extend(_get_pathes(path))
    pathes = [f for f in pathes if f.is_file()]
    return {
        "source": [
            f.relative_to(PIPELINES_PATH) for f in pathes if is_source_pipeline(f)
        ],
        "transform": [
            f.relative_to(PIPELINES_PATH) for f in pathes if is_transform_pipeline(f)
        ],
    }
