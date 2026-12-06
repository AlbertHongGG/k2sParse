from __future__ import annotations

import importlib
import inspect
import pkgutil
from functools import lru_cache

from . import sources as _sources_pkg
from .base import BaseProxySource


@lru_cache(maxsize=1)
def discover_sources() -> dict[str, type[BaseProxySource]]:
    """Auto-discover all concrete BaseProxySource subclasses in k2s_cli.proxy.sources."""
    found: dict[str, type[BaseProxySource]] = {}
    for module_info in pkgutil.iter_modules(_sources_pkg.__path__):
        if module_info.name.startswith("_"):
            continue
        module = importlib.import_module(f"{_sources_pkg.__name__}.{module_info.name}")
        for _, obj in inspect.getmembers(module, inspect.isclass):
            if (
                issubclass(obj, BaseProxySource)
                and obj is not BaseProxySource
                and not inspect.isabstract(obj)
                and getattr(obj, "name", "")
            ):
                found[obj.name.lower()] = obj
    return dict(sorted(found.items()))


def source_names() -> tuple[str, ...]:
    return tuple(discover_sources().keys())


def list_sources() -> list[type[BaseProxySource]]:
    return list(discover_sources().values())


def get_source_class(name: str) -> type[BaseProxySource]:
    key = name.strip().lower()
    sources = discover_sources()
    cls = sources.get(key)
    if cls is None:
        available = ", ".join(sources.keys()) or "(none)"
        raise ValueError(f"Unknown proxy source {name!r}. Available: {available}")
    return cls


def create_source(name: str) -> BaseProxySource:
    return get_source_class(name)()
