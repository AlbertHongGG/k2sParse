# k2s-cli

Keep2Share (`k2s.cc` / `keep2share.cc`) 非同步 CLI 下載工具，支援 `http://` 與 `socks5://` 代理池、斷點續傳與單連線自動降級。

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
| `k2s proxy <subcommand>` | 管理與測活 Proxy（`sources` / `check` / `list`） |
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
uv run k2s info "https://k2s.cc/file/3157e50285e33/Love%20is%20Undead.rar"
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
| `--concurrency N` | `-c` | `8` | 併發下載連線數 |
| `--chunk-size SIZE` | — | `16M` | 單一分塊大小（如 `8M`、`16M`、`512KB`） |
| `--max-wait SEC` | — | `45` | 單一 IP 冷卻等待上限（超過此秒數直接換下一個 Proxy） |

### Proxy 與驗證碼設定
| 參數 | 簡寫 | 預設值 | 說明 |
| :--- | :--- | :--- | :--- |
| `--proxy URI` | `-p` | 無 | 指定單一或多組代理（可重複帶入），支援 `http://`、`socks5://` |
| `--proxy-file PATH` | — | 無 | 從文字檔讀取代理清單（每行一筆，支援 `#` 註解） |
| `--proxy-source NAME` | — | 無 | 下載前即時抓取並測活公開來源（`proxyscrape` / `geonode` / `env`） |
| `--no-direct` | — | `False` | 停用本機直連備援，強制只走 Proxy |
| `--open-captcha / --no-open-captcha` | — | `--open-captcha` | 取得圖形驗證碼時是否自動開啟圖片檢視器（SSH/純終端請加 `--no-open-captcha`） |

### 通用參數
| 參數 | 簡寫 | 預設值 | 說明 |
| :--- | :--- | :--- | :--- |
| `--config PATH` | — | 系統預設 | 指定自訂 `config.toml` 路徑 |
| `--verbose` | `-v` | `False` | 顯示 Debug 日誌 |

**範例：**
```powershell
# 直接下載（自動使用本機與已快取的可用 Proxy）
uv run k2s download "https://k2s.cc/file/3157e50285e33/Love%20is%20Undead.rar"

# 指定本機 SOCKS5 代理（如 Clash / SSH tunnel），8 連線下載
uv run k2s download 3157e50285e33 -p socks5://127.0.0.1:1080 --no-direct -c 8

# 使用自備代理清單檔案並指定輸出資料夾
uv run k2s download 3157e50285e33 --proxy-file proxies.txt -o D:\Downloads\
```

---

## 3. Proxy 管理：`k2s proxy`

### `k2s proxy sources` — 列出內建 Proxy 來源名稱
```powershell
uv run k2s proxy sources
```
目前內建：`env`（讀取 `HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY`）、`proxyscrape`（v4 HTTP+SOCKS5）、`geonode`。

### `k2s proxy check` — 抓取並對 `k2s.cc/api/v2/test` 測活
```powershell
uv run k2s proxy check [參數]
```

| 參數 | 簡寫 | 預設值 | 說明 |
| :--- | :--- | :--- | :--- |
| `--source NAME` | `-s` | `proxyscrape` | 指定內建來源（可重複帶入多個） |
| `--proxy-file PATH` | — | 無 | 測試自訂代理清單檔 |
| `--proxy URI` | `-p` | 無 | 測試指定代理 URI |
| `--concurrency N` | `-c` | `50` | 測活併發數 |
| `--no-save` | — | `False` | 僅顯示結果，不寫入本機快取 |
| `--config PATH` | — | 系統預設 | 指定自訂 `config.toml` 路徑 |

### `k2s proxy list` — 查看已快取的可用 Proxy
```powershell
uv run k2s proxy list [--config PATH]
```

---

## 4. 帳號驗證（選用）：`k2s auth`

若有 Keep2Share 帳號（如 Premium），可儲存 Token 以略過免費驗證碼與等待：

| 指令 | 說明 |
| :--- | :--- |
| `uv run k2s auth login` | 互動輸入帳密並儲存 Token |
| `uv run k2s auth status` | 查看目前登入狀態 |
| `uv run k2s auth logout` | 清除已儲存的 Token |

亦可透過環境變數 `K2S_ACCESS_TOKEN` 直接帶入。

---

## 檔案與快取位置

- **設定檔**：Windows `%APPDATA%\k2s-cli\config.toml`（Linux/macOS `~/.config/k2s-cli/config.toml`）
- **Token 檔**：同設定目錄下 `auth.json`
- **Proxy 快取**：Windows `%LOCALAPPDATA%\k2s-cli\proxies.json`（Linux/macOS `~/.cache/k2s-cli/proxies.json`），預設有效期限 `1800` 秒
