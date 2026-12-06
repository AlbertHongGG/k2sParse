from __future__ import annotations

from typer.testing import CliRunner

from k2s_cli.cli.main import app
from k2s_cli.models import FileInfo
from k2s_cli.transfer import resolve_output_path, sanitize_filename

runner = CliRunner()


def test_sanitize_and_resolve_output_path(tmp_path):
    assert sanitize_filename('bad<name>:|?*.rar') == "bad_name_____.rar"
    assert sanitize_filename("../evil.zip") == "evil.zip"

    existing = tmp_path / "movie.mp4"
    existing.write_bytes(b"123")
    resolved = resolve_output_path(tmp_path, "movie.mp4", overwrite=False)
    assert resolved == tmp_path / "movie (1).mp4"

    overwritten = resolve_output_path(tmp_path, "movie.mp4", overwrite=True)
    assert overwritten == existing


def test_cli_help_and_proxy_sources():
    res = runner.invoke(app, ["--help"])
    assert res.exit_code == 0
    assert "info" in res.stdout
    assert "proxy" in res.stdout
    assert "download" in res.stdout

    src_res = runner.invoke(app, ["proxy", "sources"])
    assert src_res.exit_code == 0
    assert "proxyscrape" in src_res.stdout
    assert "geonode" in src_res.stdout

    chk_help = runner.invoke(app, ["proxy", "check", "--help"])
    assert chk_help.exit_code == 0
    assert "--cached" in chk_help.stdout
    assert "--target-healthy" in chk_help.stdout
    assert "--file-id" in chk_help.stdout

    dl_help = runner.invoke(app, ["download", "--help"])
    assert dl_help.exit_code == 0
    assert "--refresh-proxies" in dl_help.stdout
    assert "--log-file" in dl_help.stdout


def test_cli_auth_status_and_info(tmp_path, monkeypatch):
    monkeypatch.setenv("APPDATA", str(tmp_path))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))

    auth_res = runner.invoke(app, ["auth", "status"])
    assert auth_res.exit_code == 0
    assert "Not authenticated" in auth_res.stdout

    async def fake_fetch_info(cfg, url_or_id: str) -> FileInfo:
        return FileInfo(
            file_id="3157e50285e33",
            name="Love is Undead.rar",
            size=336679368,
            is_available=True,
            is_available_for_free=True,
        )

    monkeypatch.setattr("k2s_cli.cli.commands.info.fetch_file_info", fake_fetch_info)
    info_res = runner.invoke(app, ["info", "3157e50285e33", "--json"])
    assert info_res.exit_code == 0
    assert '"name": "Love is Undead.rar"' in info_res.stdout
