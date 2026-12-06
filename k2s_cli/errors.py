from __future__ import annotations

from typing import Any


class K2SCLIError(Exception):
    """Base exception for all k2s-cli domain errors."""


class InvalidURLError(K2SCLIError):
    """Raised when the provided K2S URL cannot be parsed into a file_id."""


class NonJSONResponseError(K2SCLIError):
    """Raised when K2S returns HTML/text (e.g. Cloudflare challenge or 502) instead of JSON."""

    def __init__(self, status_code: int, content_type: str | None, preview: str) -> None:
        self.status_code = status_code
        self.content_type = content_type
        self.preview = preview
        super().__init__(
            f"Expected JSON from K2S API, got HTTP {status_code} "
            f"(Content-Type: {content_type!r}): {preview[:160]}"
        )


class K2SAPIError(K2SCLIError):
    """Base exception for structured K2S API v2 error responses."""

    def __init__(
        self,
        message: str,
        *,
        error_code: int | None = None,
        http_status: int | None = None,
        payload: dict[str, Any] | None = None,
    ) -> None:
        self.error_code = error_code
        self.http_status = http_status
        self.payload = payload or {}
        super().__init__(f"[K2S Error {error_code}] {message}" if error_code else message)


class CaptchaRequiredError(K2SAPIError):
    """Error 30: Captcha verification is required."""


class InvalidCaptchaError(K2SAPIError):
    """Error 31: Provided captcha response is invalid."""


class ReCaptchaRequiredError(K2SAPIError):
    """Error 33: Google reCAPTCHA is required (unsupported in headless API)."""


class InvalidFreeKeyError(K2SAPIError):
    """Error 40: Free download key is invalid or expired."""


class CooldownError(K2SAPIError):
    """Error 41: IP must wait before initiating another free download."""

    def __init__(
        self,
        message: str,
        *,
        time_wait: int = 0,
        error_code: int | None = 41,
        http_status: int | None = None,
        payload: dict[str, Any] | None = None,
    ) -> None:
        self.time_wait = time_wait
        super().__init__(message, error_code=error_code, http_status=http_status, payload=payload)


class FileNotAvailableError(K2SAPIError):
    """Error 42 or missing file: File is unavailable or not found."""


class PremiumOnlyError(K2SAPIError):
    """Error 43: File can only be downloaded by Premium accounts."""


class ProxyError(K2SCLIError):
    """Base exception for proxy fetching/checking/pooling errors."""


class NoWorkingProxyError(ProxyError):
    """Raised when no usable proxy or direct channel is available."""


class TransferError(K2SCLIError):
    """Base exception for download transfer failures."""


class RangeNotSupportedError(TransferError):
    """Raised when the target server does not support HTTP Range requests."""


class ChecksumMismatchError(TransferError):
    """Raised when downloaded file size or hash verification fails."""


class DownloadCancelledError(TransferError):
    """Raised when a download is interrupted/cancelled by the user."""


_ERROR_CODE_MAP: dict[int, type[K2SAPIError]] = {
    30: CaptchaRequiredError,
    31: InvalidCaptchaError,
    33: ReCaptchaRequiredError,
    40: InvalidFreeKeyError,
    41: CooldownError,
    42: FileNotAvailableError,
    43: PremiumOnlyError,
}


def map_api_error(payload: dict[str, Any], *, http_status: int | None = None) -> K2SAPIError:
    """Convert a K2S API v2 error JSON payload into a typed exception."""
    error_code_raw = payload.get("errorCode") or payload.get("code")
    error_code = int(error_code_raw) if isinstance(error_code_raw, int) else None
    message = str(payload.get("message") or "Unknown K2S API error")

    if message.lower() == "file not found":
        return FileNotAvailableError(
            message, error_code=error_code, http_status=http_status, payload=payload
        )

    if error_code == 41:
        time_wait = int(payload.get("time_wait") or 0)
        return CooldownError(
            message,
            time_wait=time_wait,
            error_code=error_code,
            http_status=http_status,
            payload=payload,
        )

    exc_cls = _ERROR_CODE_MAP.get(error_code or -1, K2SAPIError)
    return exc_cls(message, error_code=error_code, http_status=http_status, payload=payload)
