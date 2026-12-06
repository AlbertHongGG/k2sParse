from __future__ import annotations

import pytest

from k2s_cli.config import AppConfig, load_config
from k2s_cli.errors import (
    CooldownError,
    FileNotAvailableError,
    InvalidCaptchaError,
    PremiumOnlyError,
    ReCaptchaRequiredError,
    map_api_error,
)
from k2s_cli.models import DIRECT, ChunkSpec, ProxyEndpoint, ProxyScheme


def test_proxy_endpoint_parse_http_and_socks5():
    p1 = ProxyEndpoint.parse("127.0.0.1:8080")
    assert p1.scheme == ProxyScheme.HTTP
    assert p1.uri == "http://127.0.0.1:8080"
    assert p1.httpx_proxy == "http://127.0.0.1:8080"
    assert not p1.is_direct

    p2 = ProxyEndpoint.parse("SOCKS5://user:pass@10.0.0.1:1080")
    assert p2.scheme == ProxyScheme.SOCKS5
    assert p2.uri == "socks5://user:pass@10.0.0.1:1080"
    assert p2.label == "socks5://10.0.0.1:1080"

    assert ProxyEndpoint.parse("direct") is DIRECT
    assert DIRECT.is_direct
    assert DIRECT.httpx_proxy is None


@pytest.mark.parametrize("bad", ["", "ftp://1.2.3.4:21", "1.2.3.4", "http://:8080"])
def test_proxy_endpoint_parse_invalid(bad: str):
    with pytest.raises(ValueError):
        ProxyEndpoint.parse(bad)


def test_map_api_error_codes():
    assert isinstance(
        map_api_error({"errorCode": 31, "message": "Invalid captcha"}),
        InvalidCaptchaError,
    )
    assert isinstance(
        map_api_error({"errorCode": 33, "message": "reCAPTCHA"}),
        ReCaptchaRequiredError,
    )
    assert isinstance(map_api_error({"errorCode": 43, "message": "Premium"}), PremiumOnlyError)
    assert isinstance(map_api_error({"message": "File not found"}), FileNotAvailableError)

    cooldown = map_api_error({"errorCode": 41, "message": "Wait", "time_wait": 45})
    assert isinstance(cooldown, CooldownError)
    assert cooldown.time_wait == 45


def test_chunk_spec_properties():
    chunk = ChunkSpec(index=0, start=0, end=1023)
    assert chunk.size == 1024
    assert chunk.range_header == "bytes=0-1023"


def test_load_config_from_toml_and_env(tmp_path, monkeypatch):
    cfg_file = tmp_path / "config.toml"
    cfg_file.write_text('api_domain = "keep2share.cc"\ndefault_concurrency = 4\n', encoding="utf-8")
    monkeypatch.setenv("K2S_ACCESS_TOKEN", "secret-tok")

    cfg = load_config(cfg_file)
    assert isinstance(cfg, AppConfig)
    assert cfg.api_domain == "keep2share.cc"
    assert cfg.default_concurrency == 4
    assert cfg.access_token == "secret-tok"
