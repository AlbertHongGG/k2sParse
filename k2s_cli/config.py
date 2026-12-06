from __future__ import annotations

import os
import tomllib
from dataclasses import dataclass, field
from pathlib import Path


def default_config_dir() -> Path:
    if os.name == "nt":
        base = Path(os.environ.get("APPDATA", Path.home() / "AppData" / "Roaming"))
    else:
        base = Path(os.environ.get("XDG_CONFIG_HOME", Path.home() / ".config"))
    return base / "k2s-cli"


def default_cache_dir() -> Path:
    if os.name == "nt":
        base = Path(os.environ.get("LOCALAPPDATA", Path.home() / "AppData" / "Local"))
    else:
        base = Path(os.environ.get("XDG_CACHE_HOME", Path.home() / ".cache"))
    return base / "k2s-cli"


@dataclass(slots=True)
class AppConfig:
    api_domain: str = "k2s.cc"
    access_token: str | None = None
    default_concurrency: int = 16
    default_chunk_size: int = 4 * 1024 * 1024
    proxy_cache_ttl_sec: int = 1800
    proxy_check_timeout_sec: float = 5.0
    proxy_check_concurrency: int = 50
    request_timeout_sec: float = 20.0
    stall_timeout_sec: float = 25.0
    min_speed_bps: int = 15 * 1024
    speed_grace_sec: float = 6.0
    max_in_flight_per_proxy: int = 2
    user_agent: str = (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    )
    config_dir: Path = field(default_factory=default_config_dir)
    cache_dir: Path = field(default_factory=default_cache_dir)

    @property
    def config_file(self) -> Path:
        return self.config_dir / "config.toml"

    @property
    def proxy_cache_file(self) -> Path:
        return self.cache_dir / "proxies.json"

    @property
    def auth_file(self) -> Path:
        return self.config_dir / "auth.json"


def load_config(config_path: Path | None = None) -> AppConfig:
    cfg = AppConfig()
    target = config_path or cfg.config_file
    if target.exists():
        raw = tomllib.loads(target.read_text(encoding="utf-8"))
        if isinstance(raw.get("api_domain"), str):
            cfg.api_domain = raw["api_domain"]
        if isinstance(raw.get("access_token"), str):
            cfg.access_token = raw["access_token"]
        if isinstance(raw.get("default_concurrency"), int):
            cfg.default_concurrency = raw["default_concurrency"]
        if isinstance(raw.get("default_chunk_size"), int):
            cfg.default_chunk_size = raw["default_chunk_size"]
        if isinstance(raw.get("proxy_cache_ttl_sec"), int):
            cfg.proxy_cache_ttl_sec = raw["proxy_cache_ttl_sec"]
        if isinstance(raw.get("max_in_flight_per_proxy"), int):
            cfg.max_in_flight_per_proxy = raw["max_in_flight_per_proxy"]

    env_token = os.environ.get("K2S_ACCESS_TOKEN")
    if env_token:
        cfg.access_token = env_token

    return cfg
