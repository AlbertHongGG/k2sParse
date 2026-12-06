# k2s-cli

Keep2Share (`k2s.cc` / `keep2share.cc`) 非同步 CLI 下載工具，支援 `http://` 與 `socks5://` 線上代理池、斷點續傳與單連線自動降級。

## 安裝

```powershell
uv sync
```

全域安裝（之後可直接執行 `k2s` 免加 `uv run`）：

```powershell
uv tool install .
```

---

## 指令總覽

| 指令 | 用途 |
| :--- | :--- |
| `k2s info <url>` | 查詢檔案名稱、大小、是否支援免費下載 |
| `k2s download <url>` | 下載檔案（支援斷點續傳與 Proxy 池） |
| `k2s proxy <subcommand>` | 管理與測活線上 Proxy（`sources` / `check` / `list`） |
| `k2s auth <subcommand>` | 管理選用帳號 Token（`login` / `status` / `logout`） |

---

## 1. 查詢檔案資訊：`k2s info`

```powershell
uv run k2s info <URL_OR_FILE_ID> [參數]
```

| 參數 | 簡寫 | 預設值 | 說明 |
| :--- | :--- | :--- | :--- |
| `URL` | — | 必填 | `k2s.cc` / `keep2share.cc` 網址或純 `file_id` |
| `--json` | — | `False` | 以純 JSON 格式輸出（方便腳本串接） |
| `--config PATH` | — | 系統預設 | 指定自訂 `config.toml` 路徑 |
| `--verbose` | `-v` | `False` | 顯示 Debug 日誌 |

**範例：**
```powershell
uv run k2s info "https://k2s.cc/file/3157e50285e33/test.rar"
uv run k2s info 3157e50285e33 --json
```

---

## 2. 下載檔案：`k2s download`

```powershell
uv run k2s download <URL_OR_FILE_ID> [參數]
```

### 路徑與檔案處理
| 參數 | 簡寫 | 預設值 | 說明 |
| :--- | :--- | :--- | :--- |
| `--output PATH` | `-o` | 目前目錄 + 原檔名 | 輸出檔案路徑或資料夾 |
| `--overwrite` | — | `False` | 若目標檔已存在直接覆蓋（預設自動改名為 `檔名 (1).ext`） |
| `--resume / --no-resume` | — | `--resume` | 偵測到 `.part` 與 `.k2s.meta.json` 時自動續傳 |
| `--verify-ffmpeg` | — | `False` | 下載影音檔後呼叫 `ffmpeg` 檢查完整性 |

### 連線與分塊設定
| 參數 | 簡寫 | 預設值 | 說明 |
| :--- | :--- | :--- | :--- |
| `--concurrency N` | `-c` | `16` | 併發下載連線數 |
| `--chunk-size SIZE` | — | `4M` | 單一分塊大小（如 `4M`、`8M`、`512KB`） |
| `--max-wait SEC` | — | `45` | 單一 IP 冷卻等待上限（超過此秒數直接換下一個 Proxy） |

### Proxy 與驗證碼設定
| 參數 | 簡寫 | 預設值 | 說明 |
| :--- | :--- | :--- | :--- |
| `--proxy-source NAME` | — | 無（優先用快取 + 直連） | 快取不足或搭配 `--refresh-proxies` 時抓取的線上來源（可重複帶入） |
| `--refresh-proxies` | — | `False` | 略過現有快取，強制重抓並測活線上 Proxy（湊滿可用數即停） |
| `--no-direct` | — | `False` | 停用本機直連備援，強制只走 Proxy |
| `--open-captcha / --no-open-captcha` | — | `--open-captcha` | 取得圖形驗證碼時是否自動開啟圖片檢視器（純終端請加 `--no-open-captcha`） |

### 通用參數
| 參數 | 簡寫 | 預設值 | 說明 |
| :--- | :--- | :--- | :--- |
| `--config PATH` | — | 系統預設 | 指定自訂 `config.toml` 路徑 |
| `--verbose` | `-v` | `False` | 寫入毫秒級詳細除錯日誌到 `k2s_debug.log`（不干擾進度條） |
| `--log-file PATH` | — | `k2s_debug.log`（啟用 `-v` 時） | 指定自訂除錯日誌輸出路徑 |

**範例：**
```powershell
# 建議流程 1：先預先建好可用 Proxy 池（湊滿 25 個即停止）
uv run k2s proxy check -s proxyscrape -s geonode -n 25

# 建議流程 2：直接秒開下載（自動吃快取池，不需等待測活）
uv run k2s download "https://k2s.cc/file/3157e50285e33/test.rar" --no-direct -c 8

# 若要強制重抓最新 Proxy 再下載
uv run k2s download 3157e50285e33 --proxy-source proxyscrape --refresh-proxies --no-direct -c 8
```

---

## 3. Proxy 管理：`k2s proxy`

### `k2s proxy sources` — 列出所有自動偵測到的線上 Proxy 來源
```powershell
uv run k2s proxy sources
```

### `k2s proxy check` — 抓取並對 `k2s.cc/api/v2/test` 測活
```powershell
uv run k2s proxy check [參數]
```

| 參數 | 簡寫 | 預設值 | 說明 |
| :--- | :--- | :--- | :--- |
| `--source NAME` | `-s` | `proxyscrape` | 指定 Proxy 來源名稱（可重複帶入多個） |
| `--cached` | — | `False` | 僅快速覆驗本機快取內的節點並剔除失效者（不重抓線上清單） |
| `--file-id URL_OR_ID` | — | 無 | 改打 `getUrl` 驗證是否具該檔案的下載資格（直接剔除被封鎖的 `errorCode 42` 節點） |
| `--target-healthy N` | `-n` | `0`（全測） | 測到 `N` 個可用節點即提前結束 |
| `--concurrency N` | `-c` | `50` | 測活併發數 |
| `--no-save` | — | `False` | 僅顯示結果，不寫入本機快取 |
| `--config PATH` | — | 系統預設 | 指定自訂 `config.toml` 路徑 |

### `k2s proxy list` — 查看已快取的可用 Proxy
```powershell
uv run k2s proxy list [--config PATH]
```

---

## 4. 新增 / 移除 Proxy 來源（1 檔擴充規範）

所有 Proxy 來源皆放在 `k2s_cli/proxy/sources/`，系統會自動掃描註冊：

- **新增來源**：在 `k2s_cli/proxy/sources/` 新增一個 `.py` 檔，繼承 `BaseProxySource` 並實作 `_fetch_raw()`：
  ```python
  from k2s_cli.proxy.base import BaseProxySource

  class MySource(BaseProxySource):
      name = "mysource"
      description = "My custom online proxy API"

      async def _fetch_raw(self, client):
          resp = await client.get("https://example.com/proxies.txt")
          resp.raise_for_status()
          return resp.text.splitlines()
  ```
  存檔後 `k2s proxy sources`、`--source mysource`、`--proxy-source mysource` 立即生效，不需修改任何其他檔案。
- **移除來源**：直接刪除 `k2s_cli/proxy/sources/<name>.py` 即可。

---

## 5. 帳號驗證（選用）：`k2s auth`

| 指令 | 說明 |
| :--- | :--- |
| `uv run k2s auth login` | 互動輸入帳密並儲存 Token |
| `uv run k2s auth status` | 查看目前登入狀態 |
| `uv run k2s auth logout` | 清除已儲存的 Token |

亦可透過環境變數 `K2S_ACCESS_TOKEN` 直接帶入。

---

## 設定與快取位置

- **設定檔**：Windows `%APPDATA%\k2s-cli\config.toml`（Linux/macOS `~/.config/k2s-cli/config.toml`）
- **Token 檔**：同設定目錄下 `auth.json`
- **Proxy 快取**：Windows `%LOCALAPPDATA%\k2s-cli\proxies.json`（Linux/macOS `~/.cache/k2s-cli/proxies.json`），預設有效期限 `1800` 秒
