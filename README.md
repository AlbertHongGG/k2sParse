# k2s-cli

Keep2Share (`k2s.cc` / `keep2share.cc`) 非同步 CLI 下載工具，支援 `http://` 與 `socks5://` 代理池與斷點續傳。

```powershell
uv sync                # 安裝依賴
uv tool install .      # 選用：全域安裝為 k2s 指令
```

---

## 一、指令手冊

### 常用流程（直接複製使用）

```powershell
# 1. 事前建好具下載資格的 Proxy 池（建議先測出 25 個）
uv run k2s proxy check -s proxyscrape -s geonode -s proxifly -s monosans --file-id 3157e50285e33 -n 25

# 2. 開始下載（自動吃快取池，16 併發 + 斷點續傳）
uv run k2s download "https://k2s.cc/file/3157e50285e33/Love%20is%20Undead.rar" --no-direct

# 3. 除錯模式（寫入毫秒級 k2s_debug.log，不干擾進度條）
uv run k2s download "https://k2s.cc/file/3157e50285e33/Love%20is%20Undead.rar" --no-direct -v
```

### 指令索引

- [`k2s download`](#1-k2s-download--下載檔案) — 下載檔案（分塊併發、自動續傳）
- [`k2s proxy`](#2-k2s-proxy--管理與測活-proxy) — `sources` / `check` / `list`
- [`k2s info`](#3-k2s-info--查詢檔案資訊) — 查詢檔名、大小與免費下載資格

---

### 1. `k2s download` — 下載檔案

```powershell
uv run k2s download <URL_OR_FILE_ID> [參數]
```

| 分類 | 參數 | 預設值 | 說明 |
| :--- | :--- | :--- | :--- |
| **檔案** | `-o, --output PATH` | 目前目錄 + 原檔名 | 輸出檔案或資料夾路徑 |
| **檔案** | `--overwrite` | `False` | 覆蓋同名檔案（預設自動改名 `檔名 (1).ext`） |
| **檔案** | `--resume / --no-resume` | `--resume` | 自動從 `.part` 與 `.k2s.meta.json` 續傳 |
| **檔案** | `--verify-ffmpeg` | `False` | 下載影音檔後以 `ffmpeg` 檢查完整性 |
| **連線** | `-c, --concurrency N` | `16` | 併發連線數（會依可用 URL 與代理容量自動對齊） |
| **連線** | `--chunk-size SIZE` | `4M` | 單一分塊大小（如 `4M`、`8M`、`512KB`） |
| **連線** | `--max-wait SEC` | `45` | 單一 IP 冷卻等待上限（超過即自動換節點） |
| **Proxy** | `--proxy-source NAME` | 無（快取優先） | 快取不足或重抓時使用的來源（可重複帶入） |
| **Proxy** | `--refresh-proxies` | `False` | 強制略過快取，重新抓取並測活線上 Proxy |
| **Proxy** | `--no-direct` | `False` | 停用本機直連備援，強制只走 Proxy |
| **驗證碼** | `--open-captcha / --no-open-captcha` | `--open-captcha` | 是否自動開啟驗證碼圖片（純終端請加 `--no-open-captcha`） |
| **通用** | `--config PATH` | 系統預設 | 指定自訂 `config.toml` |
| **通用** | `-v, --verbose` | `False` | 輸出詳細除錯日誌至 `k2s_debug.log` |
| **通用** | `--log-file PATH` | `k2s_debug.log` | 指定除錯日誌輸出路徑 |

---

### 2. `k2s proxy` — 管理與測活 Proxy

| 子指令 | 用途 | 範例 |
| :--- | :--- | :--- |
| `k2s proxy sources` | 列出所有內建來源 | `uv run k2s proxy sources` |
| `k2s proxy list` | 查看已快取的可用 Proxy | `uv run k2s proxy list` |
| `k2s proxy check` | 抓取或覆驗 Proxy 並更新快取 | `uv run k2s proxy check -s proxifly -n 20` |

**`k2s proxy check` 常用參數：**

| 參數 | 預設值 | 說明 |
| :--- | :--- | :--- |
| `-s, --source NAME` | `proxyscrape` | 指定來源名稱（可重複帶入多個） |
| `--cached` | `False` | 只快速覆驗快取內節點並剔除失效者 |
| `--file-id URL_OR_ID` | 無 | 改打 `getUrl` 驗證下載資格（直接剔除 `errorCode 42` 黑名單） |
| `-n, --target-healthy N` | `0`（全測） | 測滿 `N` 個可用節點即提前結束 |
| `-c, --concurrency N` | `50` | 測活併發數 |
| `--no-save` | `False` | 只顯示結果，不寫入快取 |
| `--config` / `-v` / `--log-file` | 同 `download` | 設定檔與除錯日誌參數 |

---

### 3. `k2s info` — 查詢檔案資訊

```powershell
uv run k2s info <URL_OR_FILE_ID> [--json] [--config PATH] [-v] [--log-file PATH]
```

> **設定與快取位置**
> - 設定檔：Windows `%APPDATA%\k2s-cli\config.toml`（Linux/macOS `~/.config/k2s-cli/config.toml`）
> - Proxy 快取：Windows `%LOCALAPPDATA%\k2s-cli\proxies.json`（Linux/macOS `~/.cache/k2s-cli/proxies.json`，預設 TTL `1800` 秒）

---

## 二、新增 / 移除 Proxy 來源規範

系統透過 `pkgutil` 自動掃描 `k2s_cli/proxy/sources/` 底下所有 `.py` 檔，**新增或移除來源不需修改任何其他檔案**。

### 實作規範
1. 在 `k2s_cli/proxy/sources/` 新增一個 `.py` 檔（檔名不可 `_` 開頭）。
2. 繼承 `BaseProxySource`（`k2s_cli.proxy.base`），定義：
   - `name: ClassVar[str]`：唯一小寫識別名稱（對應 `--source` / `--proxy-source`）。
   - `description: ClassVar[str]`：一行簡短說明（顯示於 `k2s proxy sources`）。
   - `async def _fetch_raw(self, client: httpx.AsyncClient) -> Iterable[str | ProxyEndpoint]`：只負責抓回原始清單，**不要自己寫去重或格式驗證**，基底類別的 `fetch()` 會統一處理正規化、過濾無效項目與去重。
3. 回傳字串格式支援 `ip:port`（預設 `http://`）或完整 URI（`http://ip:port`、`socks5://ip:port`、`socks5://user:pass@ip:port`）。

### 最小範本

```python
from __future__ import annotations

from collections.abc import Iterable

import httpx

from ..base import BaseProxySource


class ExampleSource(BaseProxySource):
    name = "example"
    description = "Example online SOCKS5/HTTP proxy list"

    async def _fetch_raw(self, client: httpx.AsyncClient) -> Iterable[str]:
        resp = await client.get("https://example.com/proxies.txt")
        resp.raise_for_status()
        return resp.text.splitlines()
```

### 移除來源
直接刪除 `k2s_cli/proxy/sources/<name>.py` 即可，不會產生任何 `ImportError`。
