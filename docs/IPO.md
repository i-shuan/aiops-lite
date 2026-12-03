# aiops-lite IPO 資料規格與介面盤點

唯讀盤點，沒有改任何程式。資料來源：`main`（`a8bb660`）的程式，以及在測試環境跑一輪實際流程所產生的內容。

**範例怎麼來的（請先讀這段）**
- 告警 Webhook、日誌、Trace、service graph、指標：都是從真的 Grafana 13.0.7 與各資料庫**錄下來的樣本**（`tests/fixtures/grafana13/`），經過真正的程式處理。
- 下面所有「出口的 payload」是**真正的程式在這批樣本上產生的**（事故 `82fd2466ec5c`：mq-broker、cim-eap、amhs-mcs 三條告警，呼叫鏈失敗點在 mes-db）。
- **LLM 的回答是我寫死的腳本**（不是真的模型說的），內容照錄下來的 `connection refused: mes-db:5432` 寫成 mes-db → cim-eap → mq-broker 的因果鏈。
- 事故 API、修復請求、知識庫的格式是本專案自訂，**還沒跟公司任何下游對過**。

---

## 0. 總覽

```
Grafana 告警 Webhook ─┐
                      ▼
   落地(inbox) → debounce → 收斂成事故 → 收集證據(Logs/Traces/Graph/Metrics，皆經 Grafana Editor Token)
                                              ▼
                          一次 LLM 呼叫 → 檢查回答(幻覺／依據等級) → 結構化結果存 DB
                                              ▼
   ┌──────────────┬──────────────┬──────────────┬──────────────┐
   │ ① Grafana 註記 │ ② 事故 API   │ ③ 修復請求   │ ④ 知識庫     │
   │ (已啟用)      │ 無網址=佔位  │ 無網址或未啟用=佔位 │ 一律佔位     │
   └──────────────┴──────────────┴──────────────┴──────────────┘
```
進只有 1 個（Webhook），出有 4 個。另有 `GET /healthz`（K8s 探針）不是資料出口。

---

## 1. Input

### 1.1 被動接收：Grafana Alert Webhook

| 項目 | 內容 |
| --- | --- |
| 端點 | `POST /webhook`（`webhook.host:webhook.port`，預設 `0.0.0.0:8080`） |
| 驗證 | `Authorization: Bearer <webhook.token>`（常數時間比對） |
| 大小上限 | `webhook.max_body_bytes`，預設 1,000,000 bytes |
| 回應 | `200 {"accepted": N, "problems": [...]}`；`401` Bearer 不對；`400` 內容看不懂；`411` 沒有 Content-Length；`413` 超過大小；`503` 資料庫寫不進去（Grafana 會重送）。**401／400 Grafana 不重送，程式會印 WARNING** |
| 先落地再回 200 | 寫進 `inbox` 表才回 200 |

**程式實際讀的欄位**（其餘欄位忽略）

| 欄位 | 型別 | 必填 | 說明 |
| --- | --- | --- | --- |
| `alerts[]` | array | 必 | 沒有就整包 400 |
| `alerts[].status` | `firing`／`resolved` | 必 | 其他值 → 整包 400 |
| `alerts[].fingerprint` | string | 必 | 告警的身分，收斂與去重都靠它 |
| `alerts[].startsAt` | RFC3339 | 必 | |
| `alerts[].endsAt` | RFC3339 | resolved 時用 | firing 的 `0001-01-01…` 不採用 |
| `alerts[].ruleUID` | string | 選 | 註記上的規則連結用 |
| `alerts[].values` | object | 選 | 觸發當下各節點的數值，例如 `{"A": 350, "C": 1}` |
| `alerts[].labels.alertname` | string | 選 | 規則名稱 |
| `alerts[].labels.aiops_detect` | string | **納管條件** | 不是 `true`（不分大小寫）的告警直接略過，不列入 problems |
| `alerts[].labels.service` | string | 必（缺的略過並列 problems） | 系統名稱，要跟日誌的 `service.name` 一致 |
| `alerts[].labels.aiops_severity` | `P0`～`P3` | 選 | 不合法 → 當成預設嚴重度並列 problems |
| `alerts[].labels.aiops_remediation` | string | 選 | 修復流程名稱；**這是唯一能觸發修復請求的來源** |

標籤名稱可在 `config.yaml` 的 `labels.*` 改。規則名稱含 `[Test]`／`[測試]` 的略過，並列入回給 Grafana 的 `problems`。

**真實樣本**（`webhook_firing_cim.json`，已省略不使用的欄位）
```json
{"status": "firing", "alerts": [{
  "status": "firing",
  "labels": {"aiops_detect": "true", "aiops_severity": "P2", "alertname": "CIM T3 timeout",
             "grafana_folder": "factory", "service": "cim-eap"},
  "startsAt": "2026-11-21T02:41:30Z", "endsAt": "0001-01-01T00:00:00Z",
  "fingerprint": "866d3aec816817da", "ruleUID": "bg4xgh0nwo5xcc",
  "values": {"A": 12, "C": 1}}]}
```
解析後存進 `inbox.alert` 的內容（`grouping.Alert`）：
```json
{"fingerprint": "866d3aec816817da", "status": "firing", "rule_uid": "bg4xgh0nwo5xcc", "title": "CIM T3 timeout",
 "service": "cim-eap", "severity": "P2", "starts_at": "2026-11-21T02:41:30Z", "ends_at": null,
 "values": {"A": 12, "C": 1}, "remediation": ""}
```

### 1.2 主動查詢的證據來源（全部經 Grafana，同一把 Editor Token）

| 來源 | 路徑（經資料源代理 `/api/datasources/proxy/uid/<uid>`） | 取回什麼 | 設定鍵 |
| --- | --- | --- | --- |
| 日誌（二選一） | VictoriaLogs：LogsQL `/select/logsql/query`；Elasticsearch：`_msearch` | 錯誤日誌樣本、各錯誤種類事故前後次數、警告、批號／載具時間線、識別碼次數、Trace id 對應的日誌 | `logs.type`、`logs.datasource_uid` |
| Trace（二選一） | VictoriaTraces：Jaeger API；Tempo：搜尋＋OTLP（轉成 Jaeger 形狀） | 失敗的 Trace（含 span、錯誤、peer） | `traces.type`、`traces.datasource_uid` |
| 系統關係 | Tempo 的 service graph 指標（Prometheus 型別資料源）：`traces_service_graph_request_total`、`_failed_total`、`_server_seconds`、`_client_seconds`；VictoriaTraces 用相依關係 | 誰呼叫誰、請求數、失敗數、延遲 p95／平均與事故前基線 | `traces.service_graph_datasource_uid` |
| 指標走勢 | VictoriaMetrics（Prometheus 型別資料源）`query_range` | 設定的 PromQL 在事故前後的數值 | `metrics.datasource_uid`、`metrics.queries` |
| 寫回 | Grafana `POST／PATCH／GET／DELETE /api/annotations` | 註記（見輸出 ①） | |

**整理成一包證據後的結構**（`evidence`，各欄位的真實內容見 §2 末的樣本；沒接或撈不到的那一包是空的，原因寫進 `notes`，不擋整輪）

| 欄位 | 型別 | 內容 |
| --- | --- | --- |
| `anomalies[]` | `{system, rule, severity, started, status, values}` | 本次收斂的告警 |
| `edges[]` | `{upstream, downstream, source, last_seen, times, requests, failed, hops, rps, rps_baseline, error_rate_pct, error_rate_baseline_pct, …p95／avg／_ratio、latency_from}` | 系統上下游；`source` ∈ service_graph／trace／log；`kind: messaging` 是訊息佇列 |
| `error_logs[]` | `{time, system, message, <id 欄位>, similar_in_sample?}` | 錯誤日誌樣本（同類只列最早一筆原文） |
| `id_counts` | `{欄位: {值: 次數}}` | 機台、批號、載具出現次數 |
| `error_patterns[]` | `{system, example, first_seen, during, before, new}` | 錯誤種類與事故前後次數 |
| `warnings[]` | 同上 | 警告等級的日誌 |
| `last_errors[]` | `{system, message, minutes_before_window}` 或 `{system, none_in_hours}` | 時間窗內沒有錯誤的系統往回找 |
| `timelines[]` | `{key, id, events[]}` | 同一批號／載具跨系統由舊到新 |
| `call_chains[]` | `{trace_id, spans[{service, span, called_by, offset_ms, duration_ms, status, error, origin, attributes}]}` | 失敗請求的呼叫路徑；`origin: true` 是失敗點 |
| `trace_logs[]` | `{trace_id, systems, events[]}` | 同一請求在各系統的日誌 |
| `metrics[]` | `{system, metric, labels, baseline, during{min,max,last,max_at}, points[{t,v}]}` | 指標走勢，只做算術 |
| `notes[]` | string | 撈不到的原因 |
| `sources` | `{logs, call_chains, metrics}` ∈ off／failed／empty／ok | 每一包的狀態 |
| `window`、`window_minutes`、`baseline_minutes` | | 時間窗（事故前後多看 `logs.window_padding_minutes`，預設 10 分鐘） |

### 1.3 外部設定輸入（唯一的環境變數是 `AIOPS_CONFIG_FILE`）

結構與預設值見 `config.example.yaml`；錯誤的鍵、型別、必填沒填，啟動時直接報錯。影響行為的主要區段：

| 區段 | 必填 | 影響什麼 |
| --- | --- | --- |
| `grafana.url`、`grafana.token` | 必 | 所有查詢與註記 |
| `webhook.token`、`webhook.port` | token 必 | Webhook 驗證與埠 |
| `database.url` | 預設 `sqlite:///aiops-lite.db` | SQLite／PostgreSQL |
| `llm.url`、`llm.model`、`llm.api_key` | 選（沒設 = 不分析） | OpenAI 相容端點 |
| `logs.*`、`traces.*`、`metrics.*` | 選（沒設 uid = 沒有那包證據） | 證據來源與欄位對照 |
| `outputs.incident_api.{url,token}`、`outputs.remediation.{url,token,enabled}`、`outputs.rag.{url,token}` | 選（url 空 = 佔位） | 三個出口 |
| `debounce_seconds`(60)、`followup_seconds`(60)、`close_after_seconds`(300) | 選 | 等多久分析、多久續跑、安靜多久結案 |
| `timezone`、`log_level` | 選 | 註記時間顯示、記錄等級 |

### 1.4 LLM 的輸入與輸出（內部介面）

- 請求：OpenAI 相容 `POST <llm.url>/chat/completions`，`{"model", "messages": [{"role":"system", 內建系統提示詞或 llm.system_prompt_file}, {"role":"user", 證據文字}]}`。`temperature` 預設不送。逾時 `llm.timeout_seconds`（60）。
- 回答（必須是單一 JSON 物件）：

| 欄位 | 型別 | 必填 | 說明 |
| --- | --- | --- | --- |
| `summary` | string | 必 | 繁體中文摘要，不能是空的 |
| `chain[]` | `{system, kind, what, action?}` | 選 | 因果鏈，由源頭到現象，最多 4 步；`kind`：`evidence`／`inference` |
| `alternatives[]` | 同上 | 選 | 別的解釋，最多 2 個 |
| `systems[]`、`ids[]` | string[] | 選 | 模型自己列的「我提到了誰」，給幻覺檢查用 |

---

## 2. Process

```
1 落地        Webhook → 解析（parse_webhook）→ inbox 表                         [server.py／grafana.py]
2 debounce    收到第一個 Webhook 後等 debounce_seconds（視窗不會被往後推）；單一工作執行緒、單副本  [server.py]
3 學關係      本輪 firing 的系統：讀 service graph／Trace／日誌指名 → observed_calls 表           [graph.py]
4 收斂        同系統合併；兩個都在告警且「其間有失敗的呼叫或錯誤日誌指名對方」才併成一張；
              併入進行中事故；成員全 resolved 後再安靜 close_after_seconds 才結案               [grouping.py]
5 證據組裝    對來源發查詢 → 前處理（只歸類與計數，無門檻）→ 一包 evidence                       [evidence/]
6 LLM 推論    組 prompt → 一次 call_llm → 解析 JSON                                              [rca.py]
7 檢查        幻覺檢查：點名的系統／識別碼要在證據裡；依據等級由程式判（直接／間接／推測），
              模型只能往下調成推測；失敗則 `[未經分析]` + 原因 + 直接列證據；LLM 失敗指數退避（60s 起，上限 1800s）  [rca.py／evidence/grade.py]
8 存檔        結構化結果（chain、failure_kind、facts、evidence_brief、trace_id）→ incidents.analysis  [db.py]
9 出口        ① 寫註記 ② 事故 API ③ 修復請求 ④ 知識庫；送失敗的下一輪重試                      [main.py／outputs.py]
```
一輪結果寫進 `rounds` 表（`ok`／`degraded`／`failed`）。

**證據樣本**（該事故實際送給 LLM 的第 6 節呼叫鏈，節錄）
```json
{"trace_id": "11111111111111111111111111111111", "spans": [
  {"service": "web-portal", "span": "POST /lots/track-in", "called_by": null, "offset_ms": 0,
   "duration_ms": 5010, "status": "error", "error": "upstream returned 503", "origin": false},
  {"service": "mes-db", "...": "connection refused: mes-db:5432", "origin": true}]}
```
（錯誤日誌、次數比較、時間線、指標的實際內容見 §1.2 表與下方範例；整份證據每一節的真實內容在測試產出 `llm_request.json`。）

**LLM 這一輪的輸入證據節**：【0 證據概況】【1 告警】【2 上下游關係】【3 錯誤日誌樣本】【4 識別碼次數】【3d 錯誤種類與次數】【5 關聯時間線】【6 呼叫鏈】【7 指標走勢】【補充】。

---

## 3. Output（4 個出口）

### 出口 ①：Grafana 註記（已啟用，永遠送）

| 項目 | 內容 |
| --- | --- |
| 觸發 | 事故新開、內容變、狀態變、結案；上一輪沒寫成功（`annotated=false`）的下一輪補 |
| 對象 | 公司 Grafana：`POST /api/annotations`（新）、`PATCH /api/annotations/{id}`（更新）、查不到或標籤變了就 `DELETE` 再 `POST` 重建 |
| 失敗 | Grafana 請求本身重試 `grafana.retries`（2 次，退避 0.5s）；仍失敗則下一輪補寫 |

**Output Schema**（Grafana annotation 的 body）

| 欄位 | 型別 | 必填 | 說明 |
| --- | --- | --- | --- |
| `time` | int（毫秒） | 必 | 事故開始時間 |
| `timeEnd` | int（毫秒） | 必 | 結案時間；進行中是最後一次收到告警的時間 |
| `tags` | string[] | 必 | `["aiops", "aiops-incident:<uid>", "<P0-P3>", "<open｜closed>", ...系統名]` |
| `text` | string（HTML，行與行用 `<br>`） | 必 | 見下面的行結構 |

`text` 的行（由上而下，沒有內容的行省略）：①標題行 ②`根因分析｜[LLM 推論]／[未經分析] …` ③因果鏈每一步一行（`• 系統：現象 → 建議：…`） ④`證據｜…`（只在日誌查了卻對不上或查詢失敗） ⑤`自動修復｜…` ⑥`快速檢視｜Logs｜Metrics｜Traces` ⑦時間與觸發告警連結。**依據等級不印在註記上。**

**完整範例（結案後的註記，`快速檢視` 的網址省略）**
```json
{"time": 1795228870000, "timeEnd": 1795228940000,
 "tags": ["aiops", "aiops-incident:82fd2466ec5c", "P1", "closed", "amhs-mcs", "cim-eap", "mq-broker"],
 "text": "【P1・已結案】受影響系統：amhs-mcs、cim-eap、mq-broker｜收斂告警 3 筆<br>根因分析｜[LLM 推論] mes-db 連線被拒（connection refused: mes-db:5432），cim-eap 的 T3 逾時與 mq-broker 佇列積壓是它拖累的。<br>• mes-db：呼叫鏈的失敗點：connection refused: mes-db:5432 → 建議：請 DBA 確認 mes-db 連線數與服務狀態<br>• cim-eap：T3 逾時集中在機台 EQP-CVD-07 → 建議：等 mes-db 恢復後觀察，暫時不用動<br>• mq-broker：佇列積壓，下游處理變慢 → 建議：等源頭恢復後觀察<br>自動修復｜check-mes-db-pool（cim-eap：已送出）<br>快速檢視｜<a href=\"http://grafana.test/explore?…\">Logs</a>｜…Metrics｜…Traces<br>2026-11-21 10:41 ～ 10:42（台灣時間）｜觸發告警：…MQ queue depth（P1；觸發值 A=350、C=1）、…"}
```
**LLM 連不上時的第 2 行起（實際產生）**
```
【P1・進行中】受影響系統：cim-eap、mq-broker｜收斂告警 2 筆
根因分析｜[未經分析] LLM 目前連不上（連續失敗 1 次，約 1 分鐘後重試）。以下是程式收集到的證據，沒有經過推論：
・告警：mq-broker：MQ queue depth；cim-eap：CIM T3 timeout
・cim-eap 新出現：T3 timeout waiting S6F12 reply（事故期間 3 筆，事故前 0 筆）
```

### 出口 ②：事故 API（`outputs.incident_api`）

| 項目 | 內容 |
| --- | --- |
| 狀態 | 有 `url` = 真的送；沒有 = **佔位**（只記進 `deliveries`，註記寫「佔位，沒有送出」） |
| 觸發 | 事故開單（`opened`）、內容變（`updated`）、結案（`closed`）。**內容跟上次處理過的一樣就不送**（去重鍵排除 `event`、`annotation_id`、LLM 重試倒數文字） |
| 對象 | `POST <url>`，JSON；有 `token` 帶 `Authorization: Bearer` |
| 失敗與重試 | HTTP ≥300 或連線例外 → `failed`；之後**每一輪重試一次**，最多 10 次（`MAX_ATTEMPTS`）後 `gave_up`；逾時 10 秒。成功判定 = HTTP 2xx（<300） |

**Output Schema `aiops-lite.incident.v5`**

| 欄位 | 型別 | 必填 | 說明 |
| --- | --- | --- | --- |
| `schema` | string | 必 | 固定 `aiops-lite.incident.v5`；內容格式改了會換版號 |
| `event` | `opened`／`updated`／`closed` | 必 | |
| `incident.uid` | string | 必 | 事故 id |
| `incident.status` | `open`／`closed` | 必 | |
| `incident.severity` | `P0`～`P3` | 必 | 成員中最嚴重的 |
| `incident.services` | string[] | 必 | 受影響系統 |
| `incident.started_at` | ISO8601 UTC（秒） | 必 | |
| `incident.ended_at` | ISO8601／null | 必（可 null） | 進行中是 null |
| `incident.alert_count` | int | 必 | |
| `incident.alerts[]` | `{fingerprint, rule_uid, title, service, severity, status, starts_at}` | 必 | `status`：`firing`／`resolved`（當下） |
| `root_cause.analyzed` | bool | 必 | false = summary 是原始摘要，chain／alternatives 為空 |
| `root_cause.summary` | string | 必 | 含 `[LLM 推論]` 或 `[未經分析]` 前綴 |
| `root_cause.chain[]` | `{system, what, grade, action}` | 必（可空陣列） | 因果鏈，由原因到現象；`grade`：`direct`／`indirect`／`inference`（程式判定的依據等級，**不是機率**）；`action` 是模型寫給人看的建議，**下游不應照它自動執行任何操作**，沒有就是 `""` |
| `root_cause.alternatives[]` | 同上 | 必（可空陣列） | 別的解釋 |
| `evidence` | string | 必（可 `""`） | LLM 失敗時直接列的證據（多行，`\n` 分隔）加補充說明行 |
| `grafana.url` | string | 必 | |
| `grafana.annotation_id` | int／null | 必（可 null） | |
| `grafana.tag` | string | 必 | `aiops-incident:<uid>` |
| `explore[]` | `{name, url}` | 必（可空陣列） | `Logs`／`Metrics`／`Traces` 的 Grafana Explore 連結，程式組的 |

**完整範例（`closed`，網址省略）**
```json
{"schema": "aiops-lite.incident.v5", "event": "closed",
 "incident": {"uid": "82fd2466ec5c", "status": "closed", "severity": "P1",
   "services": ["amhs-mcs", "cim-eap", "mq-broker"],
   "started_at": "2026-11-21T02:41:10Z", "ended_at": "2026-11-21T02:42:20Z", "alert_count": 3,
   "alerts": [
     {"fingerprint": "369c5f4adcb630d1", "rule_uid": "cg4xgh0mv7oqod", "title": "MQ queue depth", "service": "mq-broker", "severity": "P1", "status": "resolved", "starts_at": "2026-11-21T02:41:10Z"},
     {"fingerprint": "866d3aec816817da", "rule_uid": "bg4xgh0nwo5xcc", "title": "CIM T3 timeout", "service": "cim-eap", "severity": "P2", "status": "resolved", "starts_at": "2026-11-21T02:41:30Z"},
     {"fingerprint": "79a105fdcc14b20b", "rule_uid": "dg4xgh0oy4n40b", "title": "AMHS transfer duration", "service": "amhs-mcs", "severity": "P2", "status": "resolved", "starts_at": "2026-11-21T02:41:50Z"}]},
 "root_cause": {"analyzed": true,
   "summary": "[LLM 推論] mes-db 連線被拒（connection refused: mes-db:5432），cim-eap 的 T3 逾時與 mq-broker 佇列積壓是它拖累的。",
   "chain": [
     {"system": "mes-db", "what": "呼叫鏈的失敗點：connection refused: mes-db:5432", "grade": "direct", "action": "請 DBA 確認 mes-db 連線數與服務狀態"},
     {"system": "cim-eap", "what": "T3 逾時集中在機台 EQP-CVD-07", "grade": "direct", "action": "等 mes-db 恢復後觀察，暫時不用動"},
     {"system": "mq-broker", "what": "佇列積壓，下游處理變慢", "grade": "inference", "action": "等源頭恢復後觀察"}],
   "alternatives": []},
 "evidence": "",
 "grafana": {"url": "http://grafana.test", "annotation_id": 2, "tag": "aiops-incident:82fd2466ec5c"},
 "explore": [{"name": "Logs", "url": "http://grafana.test/explore?…"}, {"name": "Metrics", "url": "…"}, {"name": "Traces", "url": "…"}]}
```
**LLM 連不上時的 `root_cause` 與 `evidence`（實際產生）**
```json
"root_cause": {"analyzed": false, "summary": "[未經分析] LLM 目前連不上（連續失敗 1 次，約 1 分鐘後重試）。以下是程式收集到的證據，沒有經過推論：", "chain": [], "alternatives": []},
"evidence": "・告警：mq-broker：MQ queue depth；cim-eap：CIM T3 timeout\n・cim-eap 新出現：T3 timeout waiting S6F12 reply（事故期間 3 筆，事故前 0 筆）\n…"
```

### 出口 ③：修復請求（`outputs.remediation`，預設關閉）

| 項目 | 內容 |
| --- | --- |
| 狀態 | 要 `url` **而且** `enabled: true` 才真的送；否則佔位 |
| 觸發 | 事故**進行中**，且某條告警**還在 firing**、規則上貼了 `aiops_remediation=<流程名稱>`。每個（事故、告警、流程）只送一次（佔位記過的之後打開也不補送） |
| **界線** | 跑哪個流程只由規則上的標籤決定；LLM 的推論不會觸發、也不會選擇流程；`context` 只是說明，下游不應拿它當條件 |
| 對象 | `POST <url>`（Conductor）；有 `token` 帶 Bearer |
| 失敗與重試 | 同出口 ②：每輪重試，最多 10 次，逾時 10 秒；成功 = HTTP 2xx；註記的 `自動修復｜` 行顯示狀態（已送出／佔位／送出失敗會再試／已放棄） |

**Output Schema `aiops-lite.remediation.v1`**

| 欄位 | 型別 | 必填 | 說明 |
| --- | --- | --- | --- |
| `schema` | string | 必 | `aiops-lite.remediation.v1` |
| `workflow` | string | 必 | 標籤上的流程名稱 |
| `incident_uid` | string | 必 | |
| `service` | string | 必 | 告警的系統 |
| `alert.fingerprint`、`alert.rule_uid`、`alert.title`、`alert.severity` | string | 必 | |
| `context.root_cause_analyzed` | bool | 必 | |
| `context.root_cause_summary` | string | 必 | 只當說明 |

**完整範例（實際送出）**
```json
{"schema": "aiops-lite.remediation.v1", "workflow": "check-mes-db-pool", "incident_uid": "82fd2466ec5c", "service": "cim-eap",
 "alert": {"fingerprint": "866d3aec816817da", "rule_uid": "bg4xgh0nwo5xcc", "title": "CIM T3 timeout", "severity": "P2"},
 "context": {"root_cause_analyzed": true,
             "root_cause_summary": "[LLM 推論] mes-db 連線被拒（connection refused: mes-db:5432），cim-eap 的 T3 逾時與 mq-broker 佇列積壓是它拖累的。"}}
```

### 出口 ④：知識庫（`outputs.rag`，**目前只有佔位**）

| 項目 | 內容 |
| --- | --- |
| 狀態 | **永遠不送**：設了 `url` 也只記一行 log，照樣記成佔位（`deliveries.status = placeholder`、`attempts = 0`） |
| 觸發 | 事故**結案**且**經過 LLM 分析**（`analyzed = true`）才記一筆；沒分析過的沒有根因可存 |
| 對象 | 未定（只有寫入；分析前去查知識庫沒有做，要做得先改「查資料只有一把 Token」的界線） |
| 失敗與重試 | 不適用（不送） |

**Output Schema `aiops-lite.rag.index.v1`**：欄位與事故 API 結案那一筆**完全相同**（`event` 固定 `closed`），只有 `schema` 換成 `aiops-lite.rag.index.v1`。範例同出口 ② 的 `closed` 範例，把 `schema` 改成 `aiops-lite.rag.index.v1`。

---

## 4. 內部儲存（SQLite／PostgreSQL，啟動時自動建表與補欄位）

| 表 | 用途 | 主要欄位 |
| --- | --- | --- |
| `inbox` | Webhook 落地，處理完刪除 | `id`、`received_at`、`alert`（JSON） |
| `incidents` | 事故（含結構化分析） | `uid`、`status`、`severity`、`services`、`signals`、`started_at`、`ended_at`、`summary`、`analyzed`、`annotation_id`、`annotated`、`llm_failures`、`llm_next_try`、`candidates`、`evidence_note`、`actions_note`、`analysis`（JSON：chain、failure_kind、facts、evidence_brief、trace_id） |
| `deliveries` | 三個出口處理過什麼（跨重啟保留、同內容只處理一次） | `channel`（incident_api／remediation／rag）、`dedupe_key`、`incident_uid`、`status`（placeholder／sent／failed）、`payload`（JSON，送出的或本來會送的）、`detail`、`attempts` |
| `observed_calls` | 看到的系統關係 | `caller`、`callee`、`source`、`kind`、`first_seen`、`last_seen`、`times`（保留 `traces.graph_retention_days`） |
| `rounds` | 每一輪的結果 | `started_at`、`finished_at`、`status`、`alerts`、`open_incidents`、`errors`（保留 90 天） |

---

## 5. 對接公司派工接口前要知道的

1. **三個下游格式都是本專案自訂，沒有跟任何真的系統對過**；欄位名、型別、版本號（`incident.v5`、`remediation.v1`、`rag.index.v1`）都可以依對方規格改，改了要換版號（`src/outputs.py` 的 `incident_payload`／`remediation_payloads`／`rag_payload`）。
2. **事故 API 一張事故會送多次**（`opened`、內容變就 `updated`、`closed`）。下游要用 `incident.uid` 當冪等鍵，且要能處理同一事故的 `updated`。
3. **認證只支援 `Authorization: Bearer <token>`**（沒填 token 就不帶），沒有簽章或其他方式。
4. **成功判定只看 HTTP 2xx**；沒有對回應內容做任何檢查。
5. **`grade` 是依據等級、不是機率；`action` 是模型寫的建議文字，只給人看。** 下游不應拿它們自動執行。
6. **`evidence` 是帶換行的字串，不是物件**。
7. 範例裡的 LLM 回答是腳本；真模型的措辭會不同，但欄位結構由幻覺檢查與程式固定。
8. **沒驗證**：沒有對真的下游送過；PostgreSQL 這版沒重跑；這份文件的範例用錄下來的樣本，不是產線資料。
