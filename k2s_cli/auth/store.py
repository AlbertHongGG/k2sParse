from __future__ import annotations

import json

from ..config import AppConfig


class TokenStore:
    """Manages reading, persisting, and clearing the optional Keep2Share access token."""

    def __init__(self, config: AppConfig) -> None:
        self.config = config

    def load(self) -> str | None:
        if self.config.access_token:
            return self.config.access_token
        if not self.config.auth_file.exists():
            return None
        try:
            data = json.loads(self.config.auth_file.read_text(encoding="utf-8"))
            tok = data.get("access_token")
            return str(tok) if tok else None
        except (OSError, json.JSONDecodeError):
            return None

    def save(self, token: str) -> None:
        self.config.config_dir.mkdir(parents=True, exist_ok=True)
        self.config.auth_file.write_text(
            json.dumps({"access_token": token}, indent=2),
            encoding="utf-8",
        )

    def clear(self) -> bool:
        if self.config.auth_file.exists():
            self.config.auth_file.unlink()
            return True
        return False
