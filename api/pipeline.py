import importlib.util
import inspect
import sys
from pathlib import Path
from unittest.mock import MagicMock

from fastapi import APIRouter, HTTPException

from core.types_.pipelines import (
    BasePipeline,
    KeyedSourcePipeline,
    SourcePipeline,
    TransformPipeline,
)

router = APIRouter(prefix="/pipeline", tags=["pipeline"])


def is_source_pipeline(file_path: Path) -> bool:
    module, injected = _load_module_mocked(file_path)
    try:
        return (
            _find_subclass(module, SourcePipeline) is not None
            or _find_subclass(module, KeyedSourcePipeline) is not None
        )
    finally:
        for name in injected:
            sys.modules.pop(name, None)
        sys.modules.pop(file_path.stem, None)


def is_transform_pipeline(file_path: Path) -> bool:
    module, injected = _load_module_mocked(file_path)
    try:
        return _find_subclass(module, TransformPipeline) is not None
    finally:
        for name in injected:
            sys.modules.pop(name, None)
        sys.modules.pop(file_path.stem, None)


def _load_module_mocked(file_path: Path):
    """Загружает модуль, автоматически мокая недоступные зависимости."""
    module_name = file_path.stem
    injected: list[str] = []

    for _ in range(20):
        sys.modules.pop(module_name, None)
        spec = importlib.util.spec_from_file_location(module_name, file_path)
        if spec is None or spec.loader is None:
            raise ImportError(f"Не удалось создать spec для '{file_path}'")
        module = importlib.util.module_from_spec(spec)
        sys.modules[module_name] = module
        try:
            spec.loader.exec_module(module)
            return module, injected
        except ImportError as e:
            missing = e.name
            if missing and missing not in sys.modules:
                sys.modules[missing] = MagicMock()
                injected.append(missing)
            else:
                raise

    raise ImportError("Слишком много недостающих модулей")


def _find_subclass[T](module, base_class: type[T]) -> type[T] | None:
    """Ищет в модуле первый класс, наследующий base_class."""
    for item_name in dir(module):
        item = getattr(module, item_name)
        if not inspect.isclass(item):
            continue
        if item in (base_class, BasePipeline):
            continue
        try:
            if issubclass(item, base_class):
                return item
        except TypeError:
            continue
    return None


@router.get("/{pipeline}/config/")
async def get_pipeline_config(pipeline: str):
    file_path = Path(f"pipelines/{pipeline}")
    if not file_path.exists():
        file_path = Path(f"pipelines/{pipeline}.py")
    if not file_path.exists():
        raise HTTPException(status_code=404, detail="Pipeline not found")

    module, injected = _load_module_mocked(file_path)
    try:
        parser_class = _find_subclass(module, BasePipeline)
        if parser_class is None:
            raise HTTPException(status_code=404, detail="No parser class found")
        return parser_class.schema()
    finally:
        for name in injected:
            sys.modules.pop(name, None)
        sys.modules.pop(file_path.stem, None)
