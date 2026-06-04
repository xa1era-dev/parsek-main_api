import importlib.util
import inspect
import sys
from pathlib import Path
from unittest.mock import MagicMock

from fastapi import APIRouter, HTTPException

from core.types_.base_parser import BaseParser, ConfigParser

router = APIRouter(prefix="/parser", tags=["parser"])


def is_parser(file_path: Path) -> bool:
    module, injected = _load_module_mocked(file_path)
    try:
        return _find_subclass(module, BaseParser) is not None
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
            sys.modules.pop(module_name, None)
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
        if item in (base_class, BaseParser, ConfigParser):
            continue
        try:
            if issubclass(item, base_class):
                return item
        except TypeError:
            continue
    return None


@router.get("/{parser}/config/")
async def get_parser_config(parser: str):
    file_path = Path(f"parsers/{parser}")
    if not file_path.exists():
        file_path = Path(f"parsers/{parser}.py")
    if not file_path.exists():
        raise HTTPException(status_code=404, detail="Parser not found")

    module, injected = _load_module_mocked(file_path)
    try:
        parser_class = _find_subclass(module, BaseParser)
        if parser_class is None:
            raise HTTPException(status_code=404, detail="No parser class found")
        return parser_class.schema()
    finally:
        for name in injected:
            sys.modules.pop(name, None)
        sys.modules.pop(file_path.stem, None)
