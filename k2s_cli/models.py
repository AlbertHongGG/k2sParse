from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from urllib.parse import urlparse


class ProxyScheme(StrEnum):
    DIRECT = "direct"
    HTTP = "http"
    HTTPS = "https"
    SOCKS5 = "socks5"
    SOCKS5H = "socks5h"


_ALLOWED_SCHEMES = {
    ProxyScheme.HTTP.value,
    ProxyScheme.HTTPS.value,
    ProxyScheme.SOCKS5.value,
    ProxyScheme.SOCKS5H.value,
}


@dataclass(frozen=True, slots=True)
class ProxyEndpoint:
    """Normalized immutable representation of a proxy or direct connection."""

    uri: str
    scheme: ProxyScheme
    host: str = ""
    port: int = 0
    username: str | None = None
    password: str | None = None
    source: str = "manual"

    @property
    def is_direct(self) -> bool:
        return self.scheme == ProxyScheme.DIRECT

    @property
    def httpx_proxy(self) -> str | None:
        """Return proxy URI string for httpx, or None for direct connection."""
        return None if self.is_direct else self.uri

    @property
    def label(self) -> str:
        if self.is_direct:
            return "DIRECT"
        return f"{self.scheme.value}://{self.host}:{self.port}"

    @classmethod
    def parse(
        cls,
        raw: str,
        *,
        default_scheme: str = "http",
        source: str = "manual",
    ) -> ProxyEndpoint:
        text = raw.strip()
        if not text:
            raise ValueError("Proxy string cannot be empty")
        if text.lower() in {"direct", "none", "local"}:
            return DIRECT

        if "://" not in text:
            text = f"{default_scheme}://{text}"

        parsed = urlparse(text)
        scheme_str = parsed.scheme.lower()
        if scheme_str not in _ALLOWED_SCHEMES:
            raise ValueError(f"Unsupported proxy scheme: {scheme_str!r}")
        if not parsed.hostname or parsed.port is None:
            raise ValueError(f"Invalid proxy endpoint (missing host or port): {raw!r}")

        auth = ""
        if parsed.username is not None:
            auth = parsed.username
            if parsed.password is not None:
                auth += f":{parsed.password}"
            auth += "@"

        normalized_uri = f"{scheme_str}://{auth}{parsed.hostname}:{parsed.port}"
        return cls(
            uri=normalized_uri,
            scheme=ProxyScheme(scheme_str),
            host=parsed.hostname,
            port=parsed.port,
            username=parsed.username,
            password=parsed.password,
            source=source,
        )


DIRECT = ProxyEndpoint(uri="direct://local", scheme=ProxyScheme.DIRECT, source="direct")


@dataclass(frozen=True, slots=True)
class HealthResult:
    endpoint: ProxyEndpoint
    ok: bool
    latency_ms: float | None = None
    error: str | None = None


@dataclass(frozen=True, slots=True)
class FileInfo:
    file_id: str
    name: str
    size: int
    is_available: bool
    is_available_for_free: bool
    access: str = "public"
    is_folder: bool = False
    md5: str | None = None


@dataclass(frozen=True, slots=True)
class CaptchaChallenge:
    challenge: str
    captcha_url: str


@dataclass(frozen=True, slots=True)
class DownloadTicket:
    file_id: str
    free_download_key: str | None = None
    time_wait: int = 0
    url: str | None = None


@dataclass(frozen=True, slots=True)
class ChunkSpec:
    index: int
    start: int
    end: int

    @property
    def size(self) -> int:
        return self.end - self.start + 1

    @property
    def range_header(self) -> str:
        return f"bytes={self.start}-{self.end}"


@dataclass(slots=True)
class TransferMeta:
    file_id: str
    filename: str
    total_size: int
    chunk_size: int
    accept_ranges: bool
    completed_chunks: list[int] = field(default_factory=list)
    md5: str | None = None
