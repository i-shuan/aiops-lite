# aiops-lite

事件驅動的極簡 AIOps：公司 Grafana 的告警經 Webhook 推進來 → 等一段 debounce → 跨系統收斂成事故 → 經 Grafana 收集證據交給 LLM →
把根因分析寫回 Grafana 註記，並送給下游的事故 API（告警中心／派工）、對貼了修復流程標籤的告警送修復請求（Conductor）。

**平台不判斷什麼算異常。** 告警沒推進來就什麼都不做；程式只做查詢、歸類、計數、算術，判讀交給 LLM，程式再把關。
這一頁是全部的設計、設定、上線與驗證狀態；開發規範與不可違背的界線見 `CLAUDE.md`。

| 你是 | 先看 |
| --- | --- |
| 各系統的開發團隊（要接進來） | 第 9 節（要送什麼、必要與選用、接入檢查清單）、第 7 節的「註記怎麼讀」 |
| 值班人員 | 第 7 節的「註記怎麼讀」、第 8 節 |
| 部署與維運 | 第 10、11 節 |
| 想知道它怎麼想的 | 第 3～7 節 |
| 改程式的人 | `CLAUDE.md`、第 12 節（評估）、第 15 節（檔案與擴充點） |

```
Grafana 告警規則 ──Webhook──▶ aiops-lite ──Editor Token 經 Grafana 資料源代理──▶ 日誌／Trace／指標／service graph
                                │
                                ├──▶ Grafana 註記（一張事故一筆）
                                ├──▶ 事故 API（沒有下游＝佔位）
                                └──▶ 修復請求（預設關閉，只認規則上的標籤）
```

---

## 1. 進與出

| 方向 | 內容 | 狀態 |
| --- | --- | --- |
| 進 | Grafana 告警 Webhook：Bearer 驗證，先落地進資料庫再回 200（存不進去回 503，Grafana 會重送） | 唯一的入口 |
| 查資料 | 一把 Grafana Editor Token，全部經資料源代理 | 嚴禁直連日誌、Trace、指標資料庫與產線資料庫 |
| 出 1 | Grafana 註記：一張事故一筆，原地更新；標籤變了（結案、升級、新系統加入）刪掉重建 | 實作 |
| 出 2 | 事故 API（派工、告警中心）：開單（`opened`）、更新（`updated`）、結案（`closed`）時 POST，`schema: aiops-lite.incident.v5` | 沒設網址＝佔位；**格式自訂、未對接** |
| 出 3 | 修復請求：規則上貼了 `aiops_remediation=<流程名稱>` 的告警在響時 POST，`schema: aiops-lite.remediation.v1` | 預設關閉；**格式自訂、未對接** |
| 出 4 | 知識庫：經過分析的事故結案時記一筆，`schema: aiops-lite.rag.index.v1` | **只有佔位，還不會送出**（設了網址也只記 log）；只有寫入，沒有分析前的查詢 |

除此之外不對外做任何事：不重啟、不改設定、不起子行程。

## 2. 支援的資料庫

| 類別 | 選項 | 設定 | 備註 |
| --- | --- | --- | --- |
| 日誌 | VictoriaLogs、Elasticsearch | `logs.type` | VictoriaLogs 要在公司 Grafana 裝外掛 `victoriametrics-logs-datasource`（唯一要動 Grafana 的地方） |
| Trace | VictoriaTraces（Grafana 的 Jaeger 型別資料源，URL 指到 `/select/jaeger`）、Tempo | `traces.type` | 兩種的回應由程式轉成同一種形狀 |
| 指標 | 一律 VictoriaMetrics（Grafana 的 Prometheus 型別資料源） | `metrics.datasource_uid` | 不另外對 Prometheus 驗證 |
| service graph | Tempo 的 metrics-generator 指標（存在 VictoriaMetrics）、VictoriaTraces 的相依關係 | `traces.service_graph_datasource_uid`（只有 Tempo 要設） | 只有 Tempo 的有延遲與失敗數 |
| 自己的帳本 | SQLite（本機）、PostgreSQL（Helm 一律用） | `database.url` | 啟動自動建表、補欄位 |

日誌與 Trace 各選各的。兩種來源給的整包證據一樣（同一批資料寫進兩邊比對過，`tests/test_backends.py`）。

## 3. 一輪的流程

1. **落地與等待**：Webhook 寫進 `inbox`，等 `debounce_seconds`（預設 60）讓上下游的告警到齊。等待期間重啟不掉告警。
2. **解析**：只收 `aiops_detect=true` 的告警；缺 `service` 的略過並記下來；嚴重度不是 P0～P3 的當 P3。
3. **學系統關係**（只在有新告警的輪次）：見第 5 節。
4. **收斂**：見第 4 節。
5. **收集證據**：見第 6 節。成員或嚴重度有變才重新分析，重複通知不重問。
6. **分析**：交給 LLM，程式檢查回答，見第 7 節。
7. **寫回**：先寫自己的資料庫，再寫註記，再送兩個出口。註記寫失敗下一輪補，不會重複建。
8. **續跑與結案**：有進行中事故時每 `followup_seconds`（60）續跑一輪；成員告警全部 resolved、再安靜 `close_after_seconds`（300）才結案，期間又響就同一張繼續。

實際看到註記的延遲 ≈ 規則的 `for` + Grafana 路由的 `group_wait` + `debounce_seconds` + LLM 回應時間。

## 4. 收斂（合併事故）

- 同一個 `service` 的告警併成一張；新告警碰到進行中的事故併進去。告警到達的順序不影響結果。
- **跨系統要同時滿足**：兩個系統都在告警，而且這段時間它們之間**有失敗的呼叫**（service graph 上有失敗數，或 Trace 裡那一段自己失敗），
  或一方的錯誤日誌指名另一方。
- **只是平常有呼叫路徑不併**：大家都連的元件不會把不相干的告警拉成一張。中間的系統沒有告警不會串過去。什麼都沒看到的各開一張。
- 這條規則不准放寬。

**整合的單位是 `service`**：三邊的系統名稱要一字不差（第 9 節）。一個 aiops-lite 對一個 Grafana、只跑 1 個副本。多個 cluster 或廠區共用一個 Grafana 時，兩種做法：把 cluster 寫進 `service` 的值（例如 `prod-a/mes-api`），
或每個 cluster 各部署一份、各自用自己的告警路由。兩個 cluster 有同名的 `service` 會被當成同一個系統。

## 5. 系統關係

**沒有手寫的 edges。** 關係只從看到的資料來，存在 `observed_calls` 表並標來源，30 天沒再看到就丟掉（`traces.graph_retention_days`）：

| 來源 | 內容 |
| --- | --- |
| service graph | Tempo：誰呼叫誰、請求數、失敗數、延遲（沒埋點的資料庫、訊息佇列的消費者也在）。VictoriaTraces：只有誰呼叫誰 |
| 呼叫鏈 | 撈到的 Trace 裡的父子關係；訊息佇列的連結接法（消費端另開一條 Trace）也接得起來，一條最多追 3 條 |
| 錯誤日誌 | 某個系統的錯誤訊息原樣提到另一個已知系統的名稱（比前兩種弱，方向不一定是呼叫） |

- **方向**：一般呼叫是「被呼叫的出問題會影響呼叫它的」；經訊息佇列的反過來（發送端出問題會影響消費端）。
- **給 LLM 的範圍**：兩跳（直接連到告警系統的，加上那些鄰居自己連到的），最多 20 條。排序只是算術：一跳的在前；同一跳照延遲變成基線的
  幾倍由大到小，沒有倍數的照最近看到的。
- **延遲邊列表**（只有 Tempo 的 service graph 有）：分析時每條呼叫帶上事故期間與**事故前 30 分鐘**（基線，`logs.baseline_minutes`）的數字，
  **只給數字、不設門檻、不貼「暴增」「重試風暴」的標籤**：

  | 欄位 | 算法 |
  | --- | --- |
  | `rps`、`rps_baseline` | 請求數的增量 ÷ 秒數（事故時間窗的平均，事故只占一小段時會被攤薄） |
  | `error_rate_pct`、`error_rate_baseline_pct` | 失敗數 ÷ 請求數 × 100 |
  | `p95_ms`、`p95_baseline_ms` | `histogram_quantile(0.95, …_seconds_bucket)`，在直方圖的桶裡內插 |
  | `avg_ms`、`avg_baseline_ms` | 耗時總和 ÷ 次數（不受桶寬影響） |
  | `p95_ratio`、`avg_ratio` | 事故期間 ÷ 基線（用原始值算；基線是 0 或沒有就不算） |
  | `latency_from` | `server`：被呼叫的那一段自己量的；server 端沒資料時改用 `client`（呼叫端量的，含網路） |

  沒有直方圖、延遲查詢失敗、VictoriaTraces：只剩請求數與失敗數，不擋分析。每張事故分析時多 12 次指標查詢。
- **關係不算直接證據**：只因為在關係邊上被點名的系統，依據等級是「推測」（見第 7 節）。

## 6. 證據（送給 LLM 的各包）

事故時間窗是告警開始前 `logs.window_padding_minutes`（10）分鐘到現在；「事故前」是再往前 `logs.baseline_minutes`（30）分鐘。
日誌的次數比較與 service graph 的基線用同一個定義（`src/promql.py` 的 `Window`）。**指標走勢不用這個定義**：它從事故開始前
`metrics.lookback_minutes`（60）分鐘查到現在，基準是事故開始前那一段的中位數。任何一包撈不到都不擋分析，原因寫進補充說明。

證據層只撈資料、歸類與計數、做算術，不設「算不算異常」的門檻。每一包都有上限（括號是預設值，後面是 `config.yaml` 的鍵），
訊息文字一律截到 300 字（`llm.max_message_chars`）。包的編號就是提示詞裡的段落順序。

| 包 | JSON 的鍵 | 內容 | 怎麼來 | 上限 | 什麼時候有 |
| --- | --- | --- | --- | --- | --- |
| 0 | — | 證據概況：已有什麼、缺什麼與原因、沒接什麼 | 程式統計；註記最後一行是它的精簡版 | — | 一定有 |
| 1 | `anomalies` | 收斂的告警（依開始時間，帶觸發當下的數值） | Webhook | 收斂進來的全部 | 一定有 |
| 2 | `edges` | 系統關係（含延遲邊列表） | 第 5 節 | 先取 500 條候選，裁成兩跳內 20 條 | 一定有（可能是空的） |
| 3 | `error_logs` | 錯誤日誌樣本：同類去重，留最早的一筆**原文**，附同類筆數；另外每個系統各取最早的 3 筆放進樣本，大量報錯的系統不會把別人擠掉 | 時間區間內**錯誤與警告一次查詢**，再照等級分開 | 撈 100 筆（`logs.max_hits`），留 20 種（`llm.max_log_samples`） | 一定有（可能是空的） |
| 3p | `last_errors` | **時間窗之前最後一筆錯誤**：時間窗內沒有錯誤日誌的系統，往回找它最後一筆錯誤，給原文與「比時間窗的起點早幾分鐘」；這段時間也沒有就寫沒有 | 每個這樣的系統一次查詢。「時間窗內查無資料」不等於沒送日誌、也不等於無關；程式不擴大時間窗、不判斷相不相關，也不拉高依據等級 | 往回 24 小時、5 個系統、各一筆 | 有找到才有 |
| 3d | `error_patterns` | 主要的錯誤種類在事故期間與事故前各幾筆（`new=true`＝事故前一筆都沒有），以及訊息裡會變的數字在同類樣本中的範圍（`numbers_in_sample`：最早那一筆的數字只是剛好的值） | 一次計數查詢。只給數字，不貼「暴增」「雜訊」 | 6 種（`llm.max_log_patterns`）；數字範圍每種 5 個 | 有才有 |
| 3e | `warnings` | 警告：同樣歸類與計數 | 跟錯誤同一次撈回來的 | 5 種（`llm.max_warn_patterns`） | 有才有 |
| 4 | `id_counts` | 機台、批號、載具的出現次數 | 錯誤日誌的 `logs.id_fields` | 每種前 10 名（`llm.top_ids`） | 一定有 |
| 5 | `timelines` | 批號／載具的跨系統時間線（不限等級、不限系統；只代表先後，不代表因果） | 出現最多次的關聯碼回頭撈 | 2 個值（`llm.max_timeline_ids`），每條 30 筆（`llm.max_timeline_events`） | 有才有 |
| 6 | `call_chains` | 呼叫鏈：**只取失敗的 Trace**，標出最底層的失敗點；經訊息佇列的那一段標 `via=messaging` | 先用錯誤日誌裡的 trace id 直接取，不夠才搜尋 | 3 條（`traces.max_traces`），每條 30 段（`traces.max_spans`）；放不下時先留入口與源頭的失敗點 | 有才有 |
| 6b | `trace_logs` | 同一個請求的日誌，**不限等級**（INFO 只在這裡撈：量小、一定跟出事的請求有關） | 用呼叫鏈的 trace id 回頭撈；日誌沒記 trace id 就沒有這一包，註記不提 | 每條 Trace 30 筆（`llm.max_timeline_events`） | 有才有 |
| 7 | `metrics` | 指標走勢：事故前的基準（中位數）、事故期間的最小／最大／最後、倍數、抽樣的點 | `metrics.queries` 設定的查詢 | 20 條查詢；每條 5 條序列（`metrics.max_series`）、12 個點（`metrics.max_points`） | 有才有 |
| 補充 | `notes` | 哪一包撈不到、為什麼 | 程式 | — | 一定有（沒有就寫「無」） |

最壞情境的實測（20 個系統、10,010 筆日誌、1,000 條關係）：提示詞約 1.7 萬字元、估計約 5 千 token（第 13 節）。這是量出來的，不是程式設的上限。

不挑「最慢的 Trace」充數：沒有對照組的單一樣本會把偶發的慢（GC、網路抖動）當成線索，延遲看第 2 包的統計。
識別碼的樣板（數字換成 `*`）只拿來歸類，不送給模型，模型看到的永遠是原文。

### 證據的 JSON 格式

一張事故的證據長這樣（沒有 Trace 的情境，數字取自壓測的實際輸出）。拿不到的欄位不放，不寫 0 也不寫 null。

```json
{
  "anomalies": [{"system": "mes-api", "rule": "mes-api 告警", "severity": "P2", "started": "2026-11-29T02:55:00Z",
                 "status": "firing", "values": {"A": 1}}],
  "edges": [{"upstream": "mes-db", "downstream": "mes-api", "source": "service_graph", "last_seen": "…", "times": 9,
             "kind": "database", "hops": 1, "requests": 100, "failed": 4,
             "rps": 0.55, "rps_baseline": 0.011, "error_rate_pct": 4.0, "error_rate_baseline_pct": 0.0,
             "p95_ms": 3111.0, "p95_baseline_ms": 95.0, "p95_ratio": 32.75,
             "avg_ms": 2000.0, "avg_baseline_ms": 12.55, "avg_ratio": 159.3, "latency_from": "server"}],
  "error_logs": [{"time": "2026-11-29T02:56:00Z", "system": "mes-api",
                  "message": "track-in failed: timeout waiting mes-db after 5000ms lot=LOT24A0031",
                  "lot_id": "LOT24A0031", "similar_in_sample": 2}],
  "error_patterns": [{"system": "mes-api", "example": "track-in failed: timeout waiting mes-db after 5000ms lot=LOT24A0031",
                      "first_seen": "2026-11-29T02:56:00Z", "during": 2, "before": 0, "new": true,
                      "numbers_in_sample": [{"in_example": "5000", "min": 5000, "max": 5100}]}],
  "warnings": [{"system": "mes-api", "example": "connection pool usage 95% (190/200)", "first_seen": "2026-11-29T02:57:00Z",
                "during": 1, "before": 0, "new": true}],
  "count_windows": {"during_minutes": 15, "before_minutes": 30},
  "last_errors": [{"time": "2026-11-29T00:00:00Z", "system": "mq-broker", "message": "disk usage 97% on /data, refusing publish",
                   "minutes_before_window": 165},
                  {"system": "web-portal", "none_in_hours": 24}],
  "id_counts": {"lot_id": {"LOT24A0031": 1, "LOT24A0044": 1}},
  "timelines": [{"key": "lot_id", "id": "LOT24A0044", "systems": ["mes-api"], "truncated": false,
                 "events": [{"time": "…", "system": "mes-api", "level": "ERROR", "message": "…", "lot_id": "LOT24A0044"}]}],
  "call_chains": [],
  "metrics": [{"system": "mq-broker", "metric": "messages_ready", "labels": {"queue": "eap.events"},
               "baseline": 0.0, "during": {"min": 0, "max": 1007, "last": 1007, "max_at": "02:59:00Z"},
               "points": [{"t": "02:00:00", "v": 0.0}]}],
  "notes": [],
  "sources": {"logs": "ok", "call_chains": "off", "metrics": "ok"},
  "baseline_minutes": 30, "window_minutes": 15,
  "window": {"start": "2026-11-29T02:45:00Z", "end": "2026-11-29T03:00:00Z"}
}
```

（`metrics` 那一筆的 `during` 是示意。基線是 0 時不算倍數，`last_vs_baseline`、`max_vs_baseline` 就不出現；事故前沒有資料時 `baseline` 是 null。）

| 包 | 欄位 | 說明 |
| --- | --- | --- |
| `edges` | `upstream`／`downstream` | 上游的問題會影響下游。一般呼叫：被呼叫的是上游；經訊息佇列（`kind: messaging`）：送訊息的是上游 |
| | `source` | `service_graph`、`trace`（呼叫鏈裡看到的）、`log`（錯誤日誌指名的，方向不一定對） |
| | `hops` | 1＝直接連到告警的系統；2＝再隔一個 |
| | `rps`、`error_rate_pct`、`p95_ms`、`avg_ms` | 事故期間；加 `_baseline` 是事故前；`_ratio`＝事故期間 ÷ 基線（基線是 0 或沒有就不算）。欄位的算法見第 5 節 |
| `error_logs` | `similar_in_sample` | 樣本裡同一種錯誤有幾筆（1 筆時不放） |
| `error_patterns`／`warnings` | `during`、`before`、`new` | 事故期間與事故前的筆數；`new`＝事故前一筆都沒有。數不出來的不放這三個鍵 |
| | `pattern` | 數字換成 `*` 的樣板，只給程式歸類用，**不送給模型** |
| `last_errors` | `minutes_before_window`／`none_in_hours` | 比時間窗的起點早幾分鐘；往回 24 小時也沒有就是 `none_in_hours` |
| `call_chains` | `{trace_id, spans, systems, truncated}` | `spans[]` 是 `{service, span, called_by, offset_ms, duration_ms, status}`；失敗的加 `error`、`origin`（底下沒有別的失敗＝最接近源頭），另有 `attributes`、`via` |
| `trace_logs` | `{trace_id, events, systems, truncated}` | 用呼叫鏈的 trace id 撈到的日誌，由舊到新 |
| `metrics` | `baseline`、`during`、`last_vs_baseline`、`max_vs_baseline`、`points` | 事故開始前的中位數；事故期間的 `min`／`max`／`last`／`max_at`；倍數；整段平均抽樣的點（最後一個點一定留） |
| `sources` | `logs`／`call_chains`／`metrics` | `ok` 有、`empty` 查了但沒有、`failed` 查詢失敗、`off` 沒接 |

### 撈不到時

| 情況 | 處理 |
| --- | --- |
| 來源沒設 | 那一包是空的，`sources` 寫 `off`，證據概況列「沒接…」並寫要設的鍵 |
| 查了但沒有資料 | `sources` 寫 `empty`。日誌 0 筆時多問一次總數，分出是「這段時間沒資料」「系統名稱對不上」還是「等級對不上」 |
| 來源不通（重試 3 次還是逾時、連不上、回 502 這類） | 那個來源**第一個失敗就停**，剩下的不再查；`sources` 寫 `failed`，`notes` 寫原因。一個來源最多等約 92 秒 |
| 單一查詢寫錯（例如指標查詢語法錯） | 只跳過那一條，其他照查 |

沒有 Trace 時靠什麼、會失去什麼，見第 9 節「沒有 Trace 時」。

## 7. LLM 分析與把關

**提示詞只有一小段**（約 800 字：4 條原則加輸出格式，使用者決定，2026-12-02；之前是 4,700 字、26 段規則，大多在管寫法，互相還有衝突）。名稱只能寫證據裡原樣出現的、以及不提資料來源缺什麼這兩句，是整份換短之後評估掉分、對照實測才補的（第 12 節）。

**模型回答的格式**：一到兩句結論（根因元件＋異常機制＋影響到的系統，150～200 字內）、一條**因果鏈**（`chain`：由原因到現象，1～4 步，每一步是系統、`evidence` 或 `inference`、
一到兩句發生了什麼與依據、選填的 `action`＝針對這一步的確認或處置）、最多 2 個別的解釋（`alternatives`，格式一樣）、點名的系統與識別碼。**模型不給分數**。
只認這一種格式：舊的頂層 `source` 與 `candidates` 排行 2026-11-29 起不讀（寫了當成沒有）；自訂提示詞（`llm.system_prompt_file`）一定要寫到 `summary`、`chain`、`systems`、`ids`，不然啟動時報錯。

為什麼是鏈不是排行榜（2026-11-28）：憑證與握手、名稱解析與被解析的對象、逾時與熔斷，這類問題是兩端共同構成的，
硬要模型選一個排第一，量到的是格式不是分析。兩端都寫進鏈裡，分不出誰對的另一種解釋放「另一種可能」。

| 規則 | 做法 |
| --- | --- |
| 依據等級由程式判定 | 鏈的每一步與每個別的解釋都有依據等級，是程式照證據算的（`evidence.evidence_grade`），同一份證據永遠得到同一個等級；講的是指向這個系統的證據有多直接，不是機率、也不保證推理對。模型不給分數（自評的分數同一份證據會飄：實測給過 75、38、35）。**註記上不印等級**（使用者決定，2026-11-29），別的解釋照等級排，事故 API 的每一項帶 `grade` |
| 直接證據 | 那個系統自己有事故前沒出現過的錯誤（`new=true`）；或呼叫鏈的失敗點停在它；或別的系統的錯誤日誌原樣指名它 |
| 間接證據 | 名稱出現在日誌、警告、時間線、呼叫鏈、請求的日誌、指標裡，但不符合上面任何一條：只有警告、平常就有或數不出次數的錯誤、指標變化 |
| 推測 | 只出現在告警與關係邊裡；或模型自己標成 `inference` 的（只會往下調，不會往上） |
| 順序 | 鏈照模型說的因果順序，程式不重排；別的解釋照等級排（直接證據在前） |
| 點名要有憑據 | 有告警、在關係邊或呼叫鏈裡，或名稱原樣（不分大小寫、至少 3 個字）出現在送給模型的證據文字裡。找不到的：鏈的第一步或結論提到它 → 整份不採用；排在後面的 → 只拿掉那一個 |
| 機台、批號 | 證據裡找不到 → 整份不採用；某一步的建議裡出現找不到的識別碼 → 只清掉那一步的建議，那一步照留 |
| LLM 不通、格式不對、整份不採用 | 第 2 行寫 `[未經分析]` 加原因與什麼時候再試，底下直接列程式收集到的證據原文與筆數（最多 5 行；錯誤種類照事故期間的筆數由多到少，「新出現」只是標示、不影響順序），不加排名或判斷字眼。退避期間第 2 行照上次真正的失敗種類寫（連不上／回答沒有通過檢查）。指數退避（60 秒起、每次加倍、最多 1800 秒，成功歸零），狀態存資料庫，重啟不重置 |

**註記怎麼讀**：

```
【P2・進行中】受影響系統：eap、service-b｜收斂告警 2 筆
根因分析｜[LLM 推論] service-b 處理 eap.events 時因 lot_id 缺失觸發 KeyError，handler 崩潰…
• eap：送出的 eap.events 沒有 lot_id… → 建議：檢查 eap 送出的 eap.events 訊息內容有沒有 lot_id
• service-b：handler 取不到 lot_id，KeyError 崩潰… → 建議：核對 service-b 處理 eap.events 的欄位規格
• [另一種可能] service-b：欄位預期有誤…
證據｜缺錯誤日誌（原因）                                       ← 日誌查了卻對不上、查詢失敗時才有
快速檢視｜Logs｜Metrics｜Traces                                ← 各是一個 Grafana Explore 連結，有設定的來源才有
自動修復｜restart-mq-consumer（mq-broker：佔位，沒有送出）      ← 規則有貼修復標籤才有
2026-11-27 19:51 ～ 進行中（台灣時間）｜觸發告警：<規則連結>（P2；觸發值 A=350、C=1）
```

- **「[LLM 推論]」** 代表是模型推的，不是定論。沒經過模型的是「[未經分析]」，底下直接列程式收集到的證據，不加任何推論。
- **每一條原因**是「系統：發生了什麼 → 建議：…」，鏈照模型說的因果順序；建議只是給值班人員看的文字，程式不照著做任何事，
  也不准拿它觸發或選擇修復流程。這一步沒有建議就沒有「→ 建議」。
- **證據｜** 那一行只在日誌「查了卻對不上」或任何一個來源查詢失敗時才出現，寫出是哪一關沒過（例如系統名稱對不上）：有這一行，代表這次的分析少了依據。指標查了沒有資料不印（設定的查詢套用到每個系統，有的系統本來就沒有那個指標；2026-12-02）。
  手上有幾筆的計數、沒有呼叫鏈、沒接哪些來源不印在註記上（2026-12-02，現場回饋：像系統在自白）；這些照舊完整交給 LLM。
- **本次告警的系統，提示詞要求都交代到**（先放沒有告警但證據直指的源頭，再交代告警的系統；無因果關聯的在摘要說明建議分開排查）。有事故前後次數的錯誤會寫成「事故前 30 分鐘 12 次 → 期間 10 分鐘 4 次」：數字是模型照證據抄的，程式沒有逐字核對；兩段的長度不同，不能直接拿筆數比大小。
- **觸發告警** 是這張事故的告警規則（連到規則的編輯頁，在那裡改嚴重度標籤），括號裡是嚴重度與規則觸發當下各節點的數值（Grafana 原樣給的，程式不解讀哪個是門檻）。
- **快速檢視** 是有設定的來源各一個 Grafana Explore 連結：日誌（這些系統的全部日誌）、指標（設定的查詢，系統名稱代進去，最多 5 條）、
  Trace（這次撈到的呼叫鏈有編號就直接開那一條，沒有就搜這些系統失敗的）。時間窗跟證據一樣，結案的到結案時間、還沒結案的到現在。
  **網址全部由程式組**，不經 LLM，也不打任何 API。

## 8. 出口

- **事故 API**（`outputs.incident_api.url`／`token`）：內容是事故、成員告警、根因分析（摘要、因果鏈 `chain`、別的解釋 `alternatives`；每一項是 `{system, what, grade, action}`，`grade` 是 `direct`／`indirect`／`inference`，`action` 是那一步的建議）、證據那一行、註記的 id 與標籤，以及快速檢視的連結 `explore`（`[{name, url}]`，跟註記上那一行同一份，由程式組、不經 LLM；v5 起）。
  觸發：每一輪寫完註記之後（`main._write_out`）。回應只看是不是 2xx。同樣的內容只送一次；失敗每一輪再試、最多 10 次，不影響註記。只支援 `Authorization: Bearer`。
- **修復請求**（`outputs.remediation.url`／`token`／`enabled`）：跑哪個流程**只看規則上的 `aiops_remediation` 標籤**（人事先寫好的），
  LLM 的推論不觸發、也不選流程；只對還在響的告警、還沒結案的事故送；同一張事故、同一條告警、同一個流程只送一次；預設 `enabled: false`。
  只知道請求有沒有送出，不知道流程成功與否；結案時不會去取消流程。
- **知識庫**（`outputs.rag.url`／`token`）：經過 LLM 分析的事故結案時，把事故 API 結案那一筆的內容（只換 `schema` 成 `aiops-lite.rag.index.v1`）記下來，給之後的檢索用。觸發：事故 API 之後；每張事故只記一次。**還沒有實作送出**（使用者決定，2026-11-29）：設了網址也只記一行 log、照樣記成佔位。分析前去知識庫查詢沒有做：它會碰到「查資料只經 Grafana」與「進只有一個」兩條界線，查回來的舊案也不能算進幻覺檢查的憑據（第 16 節）。
- **佔位**：沒設網址（或修復沒有 enabled）就不送，只把本來會送的內容記進 `deliveries` 表（`status = placeholder`），註記寫「佔位，沒有送出」。
  佔位記過的之後不補送。看佔位記了什麼：`SELECT channel, status, payload FROM deliveries ORDER BY id DESC LIMIT 5;`

## 9. 各系統要送什麼

給各系統開發團隊對接用。只寫程式現在真的做到的事。

| 等級 | 資料 | 沒有的話 |
| --- | --- | --- |
| **必要** | **Grafana 告警**（三個標籤加通知路由，見下面） | 完全不會動：沒有告警，aiops-lite 什麼都不做 |
| **必要（最基本的證據）** | **錯誤／警告日誌**，送進 VictoriaLogs 或 Elasticsearch | 只剩告警本身（有設定的話再加指標走勢），LLM 多半只能推測；沒有 Trace 的話，跨系統的告警合不成一張 |
| 強烈建議 | 日誌裡把機台、批號、載具、單號**拆成獨立欄位** | 沒有機台／批號統計，也沒有跨系統時間線（只寫在訊息文字裡的只能當幻覺檢查的憑據） |
| 強烈建議 | 錯誤訊息寫出**它連不上、等不到的是哪個系統**（完整名稱） | 沒有 Trace 時，系統之間的關係只從這裡學；沒寫就串不起上下游 |
| 選用 | 指標（IIS、資料庫、MQ 的 exporter 寫進 VictoriaMetrics） | LLM 看不到數值怎麼變壞的；指標只當證據，要觸發告警另外寫 Grafana 規則 |
| 選用（有最好） | Trace（VictoriaTraces 或 Tempo），日誌帶 trace id | 沒有呼叫鏈；也沒有 service graph（它本身就是從 Trace 算的），所以沒有系統之間的延遲數字 |

**不能妥協的兩件事**：
1. 告警的 `service`、日誌的服務欄位、Trace 的服務名稱**一字不差**（分大小寫），對不上就撈不到證據。
2. 錯誤訊息寫出具體原因，只印 `System Error` 的錯誤，LLM 什麼都推不出來；寫出下游系統名稱或單號更好。

### 告警（必要）

每條要納管的 Grafana 規則貼三個標籤：`aiops_detect=true`、`aiops_severity=P0～P3`、`service=<系統名稱>`。要讓它能觸發修復才多貼
`aiops_remediation=<流程名稱>`（只給評估過的規則貼）。每條規則明確設定 No data 的行為；每個資料來源另外加一條「資料還在進來」的規則
（收集器掛了計數是 0，看起來像正常，aiops-lite 不會知道）。
**規則名稱帶 `[Test]` 或 `[測試]`（不分大小寫）的告警不收**（使用者決定，2026-12-02：現場的測試規則混進了正式事故）；被略過的會列在回給 Grafana 的回應裡。正式規則的名稱不要用這兩個字樣。
「錯誤筆數超過固定門檻」的規則，平常就有的錯誤累積到門檻也會響，註記只能照實寫「沒有看到變化」；要它只在變多時響，規則要寫成跟平常比（下面的趨勢型規則）。

**趨勢型規則**（還沒超標但走勢不對）只要改 Grafana 規則。以 RabbitMQ 佇列為例（2026-11-25 實測值）：

| 想法 | 查詢 | 正常期 | 堆積期 |
| --- | --- | --- | --- |
| 固定門檻 | `sum by (queue) (rabbitmq_queue_messages_ready{service="mq-broker"})` | 0 | 1007 |
| 變化率 | `sum by (queue) (deriv(rabbitmq_queue_messages_ready{service="mq-broker"}[1m]))` | 0 | 10 |
| 10 分鐘後會到多少 | `sum by (queue) (predict_linear(rabbitmq_queue_messages_ready{service="mq-broker"}[1m], 600))` | 0 | 7025 |
| 有訊息但沒有消費者 | `X > 0 unless sum by (queue) (rabbitmq_queue_consumers{service="mq-broker"}) > 0` | 沒有結果 | 1007 |

### 日誌（最基本的證據）：統一欄位規範

aiops-lite 的欄位對照只有一組，各系統要用同一套名稱。範例 Fluent Bit 設定在 `deploy/fluent-bit/`（parser 的正規表示式要照真實日誌改）。

```json
{"@timestamp": "2026-11-29T02:56:00.123Z", "service": {"name": "mes-api"}, "log": {"level": "ERROR"},
 "message": "track-in failed: timeout waiting mes-db after 5000ms lot=LOT24A0031",
 "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736", "lot_id": "LOT24A0031", "eqp_id": "EQP-CVD-07"}
```

巢狀或攤平（`"service.name": "mes-api"`）都可以。讀回來時，VictoriaLogs 的時間與訊息固定叫 `_time`、`_msg`（寫入時用 `_time_field`、`_msg_field` 指定）；
Elasticsearch 用 `logs.fields.time`、`logs.fields.message` 對照。

| 欄位 | 必要性 | 內容 |
| --- | --- | --- |
| `@timestamp` | **必要** | 事件時間（RFC3339）。VictoriaLogs 寫入時用 `_time_field=@timestamp` 指定 |
| `service.name` | **必要** | 系統名稱，跟告警的 `service` 標籤**完全一樣**；建議當 VictoriaLogs 的 stream 欄位 |
| `log.level` | **必要** | 一律大寫：`ERROR`、`WARN`、`INFO`（另可用 `FATAL`、`CRITICAL`） |
| `message` | **必要** | 原始訊息。VictoriaLogs 寫入時用 `_msg_field=message`；Elasticsearch 要是 text 型別 |
| `eqp_id`、`lot_id`、`carrier_id` | 有就填 | 機台、批號、載具；寫法要固定（`EQP-CVD-07` 與 `eqp-cvd-07` 會被當成兩台） |
| `trace_id` | IT 服務有就填 | 小寫十六進位，跟 Trace 資料庫的編號一樣；兩個方向都用（日誌 → 呼叫鏈、呼叫鏈 → 同一個請求的日誌） |
| `error_type`、`queue`、`queue_depth`、`transfer_seconds`… | 選用 | 給 Grafana 規則算數用 |

- 名稱不同可以用 `logs.fields`、`logs.id_fields`、`logs.error_levels` 對照，但**對照只有一組**：所有系統進到資料庫後要用同一套欄位名稱（A 系統叫 `svc`、B 系統叫 `app_name` 不行，要在各自的收集端改成同一個名字）。
- 拆不出等級欄位時的過渡做法：`logs.fields.level: ""`，改在訊息文字裡找 error、fatal 這些完整的詞（會漏撈也會誤撈，不撈警告）。
- 不要拿批號、trace id 這種值很多的欄位當 VictoriaLogs 的 stream 欄位。只看一部分日誌：VictoriaLogs 用 `logs.extra_filter`（LogsQL 條件），Elasticsearch 用 `logs.index`。
- 系統沒有 Metrics（老舊的 CIM、AMHS、MQ）時：CIM 用日誌轉計數、AMHS 開唯讀 View 給 Grafana 的 SQL 資料源、MQ 先找現成的 exporter。
  走 SQL 或 exporter 觸發告警的系統，錯誤紀錄還是要照規範送進日誌資料庫，不然 RCA 沒有它的明細。

**不用改程式、也不用一定是 JSON**：aiops-lite 不管程式用什麼套件寫日誌，只去 VictoriaLogs／Elasticsearch 查，重點是進到資料庫後欄位對得上。

| 現況 | 要改程式嗎 | 收集端要做的事 | 差別 |
| --- | --- | --- | --- |
| 印結構化 JSON（Serilog、`ILogger` 的 JSON 輸出） | 不用 | 欄位改名成統一的名稱、補上系統名稱 | 最省事 |
| log4net／NLog 寫文字檔 | 不用（可只改輸出樣式設定） | 用正規表示式拆出時間、等級、訊息、業務 ID，補上系統名稱 | 要 trace id 的話，看套件的輸出樣式帶不帶得出來 |
| 自己寫的純文字檔 | 不用 | 同上，正規表示式照實際格式寫 | 通常沒有 trace id |

收集端扛得掉的：拆欄位、補統一的系統名稱、欄位改名、等級寫法統一。扛不掉的：訊息內容本身（原本只印 `Error` 的，收集端也變不出原因）。
repo 只有 Fluent Bit 的範例（CIM、AMHS、MQ），**沒有 IIS、.NET 或 Alloy 的**；任何收集器都可以，進到資料庫後欄位對得上就好。

### 沒有 Trace 時

可以跑，照實降級：靠錯誤日誌的歸類與事故前後次數、警告、時間窗之前最後一筆錯誤、跨系統時間線（業務 ID 要是獨立欄位）、
錯誤日誌原樣寫出的別的系統名稱、各系統的指標走勢。會失去的：

| 失去的 | 影響 |
| --- | --- |
| 呼叫鏈 | 看不到失敗的請求停在哪個系統；沒告警、也沒在日誌裡被點名的下游（例如資料庫），LLM 不會知道 |
| 系統之間的延遲數字 | 只來自 Tempo 的 service graph（也是 Trace 算的） |
| 跨系統合併 | 只有「一方的錯誤日誌寫出另一方的名稱」才併；否則各開一張 |
| 同一個請求的日誌 | 要靠 trace id |

日誌只寫 IP、不寫系統名稱的話，「誰影響誰」與跨系統合併都沒有：系統只認得看過的名稱（告警過、或已經在關係圖上），至少 3 個字。

### Trace 與 service graph（選用）

**OTel 自動埋點（不改程式）我們沒有在 Windows／.NET 或 Java 上實測過**；能產生哪些 span、能不能自動把 trace id 寫進日誌，以 OpenTelemetry 官方文件與實測為準。
aiops-lite 這一端要的是下面幾件事。非標準的 TCP／Socket 協定、自己寫的內部函式，一般不會自動產生 span。


- 呼叫沒埋點的對象（資料庫、訊息佇列、外部 API）時，那一段要寫出對象是誰：`peer.service`，沒有就用 `server.address`（OTel 自動埋點預設只帶 `server.address`）。`server.address` 只在往外呼叫（client／producer）、底下沒有子 span 的那一段才當成下一站，跟 Tempo 長出虛擬節點的條件一樣；值要跟系統名稱一樣（`mes-db`），寫成 FQDN 或 IP 就對不上（2026-11-29 起）。
- 失敗要標出來：span 的 `error=true`，或 OTel 的 status code 是 ERROR；錯誤訊息取 `otel.status_description`（沒有就取 `error.message`、`exception.message`）。
  呼叫鏈只保留這幾個屬性（`server.address` 只留在上面說的那一段）：`peer.service`、`db.system`、`server.address`、`http.response.status_code`、`messaging.system`、`messaging.destination.name`、`messaging.destination`。
- 訊息佇列有傳遞 Trace（父子接法或連結接法），消費端的 span 種類標成 consumer。
- Tempo 開 metrics-generator 的 service-graphs，把存指標的資料源 uid 填進 `traces.service_graph_datasource_uid`；
  延遲直方圖的桶最好比預設細（預設從 0.1 秒起跳，快的呼叫算不出準的 p95）。VictoriaTraces 啟動時加 `-servicegraph.enableTask=true`。

  | 來源 | 讀什麼 | 有哪些數字 |
  | --- | --- | --- |
  | Tempo | VictoriaMetrics 裡的 `traces_service_graph_request_total`、`_request_failed_total`、`_request_server_seconds`／`_request_client_seconds` 直方圖 | 請求數、失敗數、p95、平均，事故期間與基線各一份 |
  | VictoriaTraces | 同一個 Jaeger 資料源的 `/api/dependencies` | 只有誰呼叫誰 |

### 指標（選用）

`config.yaml` 的 `metrics.queries` 加查詢（`$service` 會換成系統名稱），最多 20 條；只做算術，沒有門檻。NaN 與無限大的點丟掉。
指標上要有 `service` 標籤，值等於告警的系統名稱，`$service` 才代得進去。
IIS Access Log 轉成的指標只能當「每個站台各自的走勢」（請求量、5xx 比例、耗時），**不會**變成系統之間的關係：Access Log 只有來源 IP，沒有呼叫方的系統名稱，而關係只從 Trace、呼叫鏈、錯誤日誌指名學（第 5 節）。

```yaml
metrics:
  datasource_uid: <Grafana 上 VictoriaMetrics 資料源的 uid>
  queries:
    - name: messages_ready
      expr: 'sum by (queue) (rabbitmq_queue_messages_ready{service="$service"})'
      services: [mq-broker]      # 選填：只對這幾個系統查
```

### 接入檢查清單

- [ ] 告警規則貼了 `aiops_detect`、`aiops_severity`、`service`，通知路由指到 aiops-lite；每條規則設定 No data 的行為，每個資料來源另有一條「資料還在進來」的規則
- [ ] 日誌進到資料庫後有時間、系統名稱、等級、訊息四個欄位，而且**跟其他系統同一套名稱**；系統名稱跟告警標籤一字不差
- [ ] 錯誤訊息寫出具體原因；連不上別的系統時寫出對方的完整名稱
- [ ] 業務 ID 拆成獨立欄位（有的話）
- [ ] （選用）指標帶 `service` 標籤，並在 `metrics.queries` 加查詢
- [ ] （選用）Trace：失敗標 error、呼叫沒埋點的對象時 `peer.service` 或 `server.address` 是對方的系統名稱、日誌帶小寫的 trace id
- [ ] 觸發一次告警（規則名稱不要帶 `[Test]`／`[測試]`，那種會被略過），註記上不該出現「證據｜缺錯誤日誌…」；出現的話括號裡寫了是哪一關沒過（例如「沒有一筆的 service.name 是這些系統」）

## 10. 設定

**只有一份 `config.yaml`**，預設 `/etc/aiops/config.yaml`，唯一的環境變數是 `AIOPS_CONFIG_FILE`。鍵名打錯（任何一層）、型別不對、必填沒填、
設定跟來源對不上（例如 victorialogs 卻寫了 `logs.index`），啟動時直接報錯。完整清單與每一項的說明、範圍在 **`config.example.yaml`**
（用 `#` 註解掉的是進階調整）。檔案裡有 Token：`config.yaml` 已在 `.gitignore`。

| 鍵 | 預設值 | 用途 |
| --- | --- | --- |
| `grafana.url`、`grafana.token` | 必填 | 公司 Grafana 與 Editor 服務帳號的 Token |
| `webhook.token`、`webhook.port` | 必填、8080 | Contact Point 帶的 Bearer 密鑰；監聽的 port |
| `database.url` | `sqlite:///aiops-lite.db` | 正式環境用 `postgresql+psycopg://…` |
| `llm.url`、`llm.api_key`、`llm.model` | 空 | OpenAI 相容端點；url 與 model 沒設 = 不分析 |
| `logs.type`、`logs.datasource_uid` | `victorialogs`、空 | 空 uid = 沒有日誌證據 |
| `logs.fields`、`logs.id_fields`、`logs.error_levels`、`logs.warn_levels` | `service.name`、`log.level`…；`[eqp_id, lot_id, carrier_id]` | 欄位與等級的對照 |
| `logs.max_hits`、`logs.window_padding_minutes`、`logs.baseline_minutes` | 100、10、30 | 一次撈幾筆；事故時間窗往前多看幾分鐘；事故前看多久（service graph 的基線也用這個） |
| `traces.type`、`traces.datasource_uid` | `victoriatraces`、空 | 空 uid = 沒有呼叫鏈 |
| `traces.service_graph_datasource_uid` | 空 | 只有 Tempo：存 service graph 指標的資料源 uid |
| `traces.trace_id_field`、`traces.max_traces`、`traces.graph_retention_days` | `trace_id`、3、30 | 日誌裡 trace id 的欄位；最多幾條錯誤 Trace；關係保留幾天（0 = 不學也不併） |
| `metrics.datasource_uid`、`metrics.queries` | 空 | 指標走勢 |
| `outputs.incident_api.*`、`outputs.remediation.*`、`outputs.rag.*` | 空、`enabled: false` | 三個出口；沒設 = 佔位（`rag` 設了也還不送） |
| `debounce_seconds`、`followup_seconds`、`close_after_seconds` | 60、60、300 | 等多久開始分析、多久續跑、安靜多久結案 |
| `timezone`、`log_level` | `Asia/Taipei`、`INFO` | `DEBUG` 會記下送給 LLM 的內容與原始回應 |

刻意不開放設定的內部常數（都是版面或查詢量的上限，沒有判斷門檻，多數**未驗證泛化**）：因果鏈最多 4 步、別的解釋最多 2 個、依據等級的判定規則（三級，見第 7 節）、最後一筆錯誤往回找 24 小時且最多 5 個系統、一種錯誤最多列 5 個會變的數字、
名稱比對至少 3 個字、關係先取 500 條候選再挑 20 條、合併時最多取回 5 條失敗的 Trace、快速檢視的指標最多 5 條、連結最多追 3 條、
LLM 不通時最多列 5 行證據、延遲取第 95 百分位、查詢區間最長一天。各自在程式裡的位置與理由寫在旁邊的註解。

## 11. 部署與上線

### 公司 Grafana 要做的（都在介面或 API 上做，不改映像檔）

| # | 項目 | 做法 |
| --- | --- | --- |
| 1 | 服務帳號 | Administration → Service accounts：角色 **Editor**，產生 Token |
| 2 | 外掛 | **只有日誌放 VictoriaLogs 時**：裝 `victoriametrics-logs-datasource`（實測 0.34.0） |
| 3 | 資料源 | 日誌（VictoriaLogs 或 Elasticsearch）、Trace（Jaeger 指到 VictoriaTraces 的 `/select/jaeger`，或 Tempo）、指標（Prometheus 型別指到 VictoriaMetrics）；uid 從網址 `/connections/datasources/edit/<uid>` 取。Elasticsearch 的資料源要把「Message field name」設成訊息欄位（例如 `message`），不然快速檢視打開的日誌只看得到文件編號 |
| 4 | Contact Point | Webhook；URL `http://<release>.<namespace>.svc:8080/webhook`；Authorization `Bearer` + `webhook.token`；**不要**勾 Disable resolved message |
| 5 | 通知路由 | Matcher `aiops_detect = true` → 上面的 Contact Point；`group_wait` 設短（0～10 秒）；要保留原本的通知就勾 Continue matching |
| 6 | 儀表板 | 匯入 `dashboards/aiops-overview.json`（事故清單）與 `dashboards/aiops-incident-metrics.json`（指標曲線） |
| 7 | 通知失敗告警 | Webhook 送不到時 aiops-lite 自己不會知道，要在 Grafana 那一側設 |

規則、Contact Point、路由若是用 provisioning（YAML、Terraform）管的，要加進原本那份檔案，在網頁上改會被下次部署蓋掉。
用同一把 Token 確認查得到日誌（VictoriaLogs 的寫法）：

```bash
curl -s -H "Authorization: Bearer $TOKEN" "$GRAFANA/api/datasources/proxy/uid/$UID/select/logsql/query" \
  -d 'query="service.name":="cim-eap" | sort by (_time) desc | limit 3' \
  -d "start=$(date -u -d '1 hour ago' +%Y-%m-%dT%H:%M:%SZ)" -d "end=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
```

### Helm

整份 `config.yaml` 由 chart 用 values 產生，放進 Secret、唯讀掛載；Secret 變了自動重啟。`values.yaml` 只放空白範本；真的 Token 寫在
**不進 Git** 的 `secrets.values.yaml`：

```yaml
grafana:  {url: https://grafana.corp.example, token: glsa_xxx}
webhook:  {token: xxx}
postgres: {password: xxx}        # 只用英數字（會放進連線字串）
llm:      {url: https://llm.corp.example/v1, apiKey: xxx, model: xxx}
logs:     {type: victorialogs, datasourceUid: xxx}      # Elasticsearch：type: elasticsearch，加 index
traces:   {type: tempo, datasourceUid: xxx, serviceGraphDatasourceUid: xxx}
metrics:  {datasourceUid: xxx}
```

```
helm upgrade --install aiops-lite deploy/helm/aiops-lite -f secrets.values.yaml
```

必填沒填 `helm template` 直接報錯；鍵名打錯 Helm 不會報錯，要等程式啟動才失敗（Pod 會重啟，log 寫是哪個鍵）。進階設定寫在 `extraConfig`（結構跟 config.yaml 一樣）。
**本機**：`cp config.example.yaml config.yaml`，填好後 `AIOPS_CONFIG_FILE=config.yaml python -m src.server`；`python -m src.main` 立刻跑一輪（除錯用）。

### 健康檢查

`GET /healthz`（不用 Token）回 503 的情況：工作執行緒死了、同一輪跑超過 10 分鐘。一輪失敗（例如資料庫斷線）不算不健康，30 秒後自己重試。
探針只管 Pod 裡面：Pod 活著但 Webhook 送不到，要靠 Grafana 那一側發現。

### 上線後的第一次驗證

- [ ] `GET /healthz` 回 `{"status": "ok"}`
- [ ] 讓一條貼了標籤的規則觸發 → 約 1 分鐘後「AIOps 事件總覽」出現一張事故
- [ ] 註記第 2 行是 `[LLM 推論]`，點名的機台、批號是真的
- [ ] 快速檢視的連結打得開，查詢與時間窗有帶進去
- [ ] 註記上沒有「證據｜」那一行（它只在缺錯誤日誌或查詢失敗時出現）；有的話括號裡寫了是哪一關沒過
- [ ] 規則恢復 → 等 `close_after_seconds` 之後事故移到「已結案」

### 要先跟其他團隊講好的事

第 9 節的接入規格（統一的日誌欄位、`service` 的值三處一致）；多 cluster 的做法；每個系統收哪些值、門檻多少（各系統決定，平台不管）；
日誌裡的機台、批號能不能送給 LLM（接了事故 API 也會送給下游）；哪些告警可以自動修復、由誰核准；試行範圍與成功標準。

## 12. 評估

`eval/` 是開發工具（不進映像檔）：把人造案例的日誌真的寫進 VictoriaLogs 或 Elasticsearch，用 aiops-lite 的程式經 Grafana 收證據，
問真的 LLM 幾次再計分。一次算對要同時符合：通過幻覺檢查、答案的系統**出現在因果鏈的某一步**（大小寫與 `:port` 視為相同；只列在「另一種可能」不算）、有提到重點字；
答案是「還無法判定」的，鏈上不能有等級是「直接證據」的步驟。它是不是鏈的第一步另外統計，只當參考。
（2026-11-28 以前是「排第一的可能原因要是它」，數字不能直接比。）案例分**開發用 12 個**（s01～s12）與**留出 7 個**（h01～h07）。

```bash
export EVAL_VL_URL=http://127.0.0.1:9428 EVAL_GRAFANA_URL=http://127.0.0.1:3000
export EVAL_GRAFANA_TOKEN=<Editor Token> EVAL_GRAFANA_ADMIN=admin:<密碼> LLM_API_KEY=<金鑰> LLM_CHAT_MODEL=<模型>
python -m eval.run --set tuning --runs 5 && python -m eval.run --set heldout --runs 5
python -m eval.run --backend elasticsearch --set tuning --runs 5   # EVAL_VL_URL 換成 EVAL_ES_URL
python -m eval.run --only s02 --runs 1 --show-prompt               # 看實際送給模型的內容
```

**改提示詞或證據前處理時**：改之前、改之後各跑一次（同一時間先後跑），數字記進下表。**合併的門檻是防大崩壞**（2026-11-29 起）：

| 情況 | 處理 |
| --- | --- |
| 開發用或留出的整體答對次數掉超過 10%（例如留出 35 次少 4 次以上） | 擋，不合併 |
| 改前穩定（5/5）的案例，改後錯 2 次以上 | 擋，不合併 |
| 其餘（例如少 1～2 次） | 不擋：模型每次的回答本來就會浮動。照實記進表，寫明是哪個案例 |
| 改動沒有動到提示詞與證據的內容（例如只改回答的讀法、排版、出口），而且只差 1～2 次 | 不用加跑 10 次來證明 |

不准為了讓留出的過關去調程式；新想法先加一個現在會錯的案例；前處理只能歸類與計數。
`tests/test_eval_smoke.py` 確保 eval 跟著 `src/` 一起動得了（不打 LLM、不連資料庫）：改了 `src/` 的名稱，eval 沒跟著改，那裡會先失敗。

**最近幾輪**（VictoriaLogs，各 5 次）：

| 日期 | 改動 | 開發用 | 留出 |
| --- | --- | --- | --- |
| 2026-11-25 | 日誌同類去重、各系統最早的錯誤、事故前後次數、警告 | 18/30 → 48/50 | 3/18 → 27/30 |
| 2026-11-26 | 放寬幻覺檢查（日誌指名的元件可以當原因） | 49/50 → 50/50 | 27/30 → 29/30 |
| 2026-11-27 | 下一步建議、說明寫具體、訊息佇列方向 | 56/60 → 55/60 | 35/35 → 34/35（h01 另跑 10 次：9/10 對 8/10，分不出差別） |
| 2026-11-27 | 錯誤加警告一次撈、請求的日誌、拿掉最慢的 Trace、延遲邊列表 | 53/60 → 55/60 | 34/35 → 34/35 |
| 2026-11-28 | 提示詞不寫死延遲桶寬 | 52/60 → 54/60 | 33/35 → 35/35（同一份提示詞兩輪差 2 次，判斷是浮動） |
| 2026-11-28 | 依據等級改由程式判定、模型不給分數（「無法判定」的計分同時改成「不能有直接證據等級的」） | 56/60 → 55/60 | 32/35 → 34/35（改前那一輪 h01 是 3/5，同一份程式前幾輪是 4～5/5：浮動） |
| 2026-11-28 | 時間窗之前最後一筆錯誤、同類樣本裡數字的範圍 | 56/60 → 56/60 | 33/35 → 34/35。第一版 57→55、34→32（不能合）：查到時間戳被當成數字、找不到也佔一段、範圍重複放兩處，修掉後是這一列的數字。掉過分的 h07 另外各問 10 次：9/10 → 6/10；連同這一輪是 12/15 對 11/15，分不出差別，但不能說沒有變差 |
| 2026-11-28 | 輸出改成因果鏈＋別的解釋；計分改成「答案出現在鏈的某一步」 | 54/60 → 55/60（改前用新計分重算最寬是 55/60） | 34/35 → 35/35（改前用新計分重算是 34/35）。改後答案同時是鏈的第一步：開發用 40/45、留出 29/30 |
| 2026-11-29 | 淘汰舊的回答格式、退避期間照上次的失敗種類寫、[未經分析] 照筆數排、拿掉 error_profile 的警告分支 | 59/60 → 60/60 | 35/35 → 35/35。Elasticsearch 留出 35/35 → 34/35：h07 少 1 次。改前改後送給模型的 h07 提示詞逐字相同（這次的改動不改證據與提示詞），h07 另外各問 10 次：5/10 → 8/10，合計 10/15 → 12/15，判斷是模型的浮動 |
| 2026-11-29 | 建議綁在每一步上（提示詞拿掉 actions，每一步選填 action） | 60/60 → 60/60 | 34/35 → 34/35（兩邊少的都是 h07：鏈裡沒有 s3-archive-02） |
| 2026-11-29 | 寫作風格：不寫起手式與套話、保留證據原文的技術關鍵字（錯誤碼、例外名稱、API 路徑、佇列與資料庫名稱）、summary 100～150 字、action 動詞開頭 | 59/60 → 60/60 | 35/35 → 35/35。第一版只寫「100～150 字」：60/60、33/35（h06、h07 各少 1，沒到擋的門檻），但摘要中位數 180 字、還夾著建議與缺了什麼；收緊成「不超過 150 字、不寫建議與缺什麼」之後是這一列的數字。摘要字數中位數 67 → 154，95 個裡 54 個超過 150 字（模型數不準字數；程式照舊在 `llm.max_summary_chars` 300 字截斷）。套話（根據、推測可能、綜合以上、建議值班）改前改後都是 0 |
| 2026-11-29 | summary 放寬成 150～200 字內，拿掉 300 字的截斷（`llm.max_summary_chars` 刪除；使用者決定：攔腰切斷的句子會被當成故障） | 60/60 → 60/60 | 34/35 → 34/35（兩邊少的都是 h07：鏈裡沒有 s3-archive-02）。摘要字數中位數 158 → 226，95 個裡超過 200 字的 4 → 70 個，最長 319 字：模型照樣會寫超過上限，現在也不會被切掉 |
| 2026-12-01 | 提示詞加三段（使用者寫的文字）：三種證據交叉比對點出瓶頸型態、action 寫成可直接動手的排查動作（連帶反應的那一步寫「先處理根因」）、保留英文錯誤原文並給程式碼的追查方向 | 60/60 → 60/60 | 34/35 → 34/35（改前少的是 h07、改後少的是 h06：risk-engine 被放在「另一種可能」，各 1 次）。摘要字數中位數 210 → 227。評估的案例沒有 Trace 與指標，量不到「交叉比對」那一段；建議寫得好不好也沒有量，只在真的 LLM 上看了 s01、s09、h02 的輸出 |
| 2026-12-02 | 現場回饋：每個告警的系統都要交代、系統之間有沒有關聯要講明、寫出事故前後的次數（帶時間長度）、有指標就用白話寫狀態、真故障與常見的重試分開。「不要寫任何筆數」改成只能照抄證據裡的 before／during | 60/60 → 60/60 | 33/35 → 34/35。**第一版留出 31/35**：h07 錯 3 次，另外各問 10 次是 8/10 → 3/10，不是浮動——「每個告警的系統都要在鏈裡有一步」把沒有告警的源頭（s3-archive-02）擠出了鏈。補上「不能因此擠掉源頭、鏈裡寫不下的在摘要交代」之後 h07 是 8/10，整套才是這一列的數字。這個修法是看了留出的 h07 才加的，h07 對這條規則不再算乾淨的留出案例。摘要字數中位數 226 → 236 |
| 2026-12-02 | 系統提示詞整份換成短版（使用者寫的 4 條原則加輸出格式，4,719 → 約 800 字） | 60/60 → 60/60 | 34/35 → 32/35。**使用者原文照貼是 56/60、28/35，沒過門檻**（留出掉 20%；原本 5/5 的 s11、h01 各錯 3、4 次）：11 次錯裡 8 次是幻覺檢查整份退回，被退回的名稱都是證據裡真有的名稱加一個說明字或併在一起（`MariaDb（db-host:3306）`、`Kubernetes ServiceAccount（logging/minio-sa）`），不是編造。補兩句（名稱只能照證據原樣寫；不提缺哪些資料來源）後退回 0 次；kube-controller-manager 同案例連問 8 次，採用 2 次 → 8 次（只補名稱那句）；四個系統那張提到「沒接 traces」5/5 → 0/5（兩句都補）。h07 掉到 2/5（長版 4/5），另外各問 10 次：長版 7/10、短版 6/10（兩邊合計 11/15 對 8/15，樣本太少分不出差別）；失敗都是同一種：鏈裡沒有只出現在錯誤訊息裡的 s3-archive-02。沒有為它補提示詞：補了就是照著留出案例調。真實流程（真的 Grafana 告警到註記，s1、s2、label-printer）三張都採用、都結案，抽查的數字（s1 的 19.75%、12,800 ms、47/238、36 次；s2 的 18 次、3 次）都在送給模型的證據裡；摘要裡會出現 UTC 時間（`14:05:50Z`），label-printer 那張還提了一次「指標查詢無資料」 |
| 2026-12-02 | 短版再補半句（不寫幾點幾分的時間、不寫「指標無資料」），並拿掉註記上的「缺指標走勢」（`report.QUIET_MISSING`；給 LLM 的完整版照舊） | 60/60 → 60/60 | 34/35 → 34/35（跟長提示詞同分，幻覺檢查退回 0 次，錯的是 h07）。現場兩個案例各問 6 次全部採用、沒有寫時間點、沒有寫無資料；真實流程（s1、s2、label-printer）三張都採用、都結案，沒有時間點、沒有「證據｜缺指標走勢」。**這是最後合進 main 的版本**；p95 被 Tempo 直方圖截在 12,800 ms 的問題沒有改程式（調 Tempo 的桶設定） |

s11 的答案鍵 2026-11-28 改過（使用者決定）：原本只認 `MariaDb` 在鏈裡，因果鏈的版本是 0/5。只有 `instana-agent` 自己的日誌時分不出是感測器、網路還是資料庫的問題，
模型把 `instana-agent` 寫進鏈、`MariaDb` 放在「另一種可能」是誠實的寫法；現在兩個任何一個在鏈裡都算（說明裡仍要提到 MariaDb），重跑 5/5。上表的數字都是改答案鍵之前的。
以前常錯的 s12（句子裡沒寫 `vmselect`）、h01（憑證上的主機還是閘道）、h07（寫入端還是儲存端）這一輪都是 5/5：兩端都在鏈裡就算對。

**這些數字不能代表什麼**：案例是人造的，比真實日誌乾淨，不是產線準確率；案例少，差一兩次分不出是不是巧合；留出的也是同一個人寫的；
只測了一個模型；計分只看答案的系統有沒有在鏈裡、有沒有提到重點字，依據等級的規則合不合理、建議有沒有用沒有量；**案例裡的關係是寫死的、沒有 Trace，量不到延遲邊列表與請求的日誌**。

## 13. 驗證狀態

**實測過的**（本機拋棄式元件、腳本產生的假資料，Grafana 13.0.7、Editor Token）：

| 項目 | 元件 | 結果 |
| --- | --- | --- |
| 兩種日誌來源給一樣的證據 | VictoriaLogs v1.17.0、Elasticsearch 8.19.23 | 同一批資料整包證據一樣（時間的寫法不同：VictoriaLogs 去掉小數秒尾端的 0） |
| 兩種 Trace 來源 | VictoriaTraces v0.5.0、Tempo 2.9.0 | 呼叫鏈、訊息佇列的連結接法都接得起來 |
| 合併規則 | Tempo service graph、VictoriaTraces 相依關係 | 有失敗呼叫的兩個告警系統併成一張，只有呼叫路徑的各開各的 |
| 延遲邊列表 | Tempo 2.9.0 → VictoriaMetrics v1.110.0 | rps、失敗率、p95、平均、倍數與基線都對；N+1 的請求量放大看得出來（資料庫的 rps 是上游的 5 倍） |
| 只有警告的慢查詢事故 + 真的 LLM | 兩組堆疊 | 都指出 orders-db 沒用到索引 |
| 隔兩跳的資料庫變慢 + 真的 LLM | Tempo + VictoriaLogs | 有呼叫鏈時模型指出 mes-db；只有延遲邊列表時模型也指出 mes-db，但它只在關係邊上，等級是推測（2026-11-28 實測，當時還用分數） |
| 錯誤在告警前就停了、去重留下偶然的數字 + 真的 LLM | VictoriaLogs、Elasticsearch | 兩種來源都找到「TC-4 讀取逾時，比時間窗早 22 分鐘」，LLM 把它列為推測並建議先查那支感測器（之前註記寫的是「一筆日誌都沒有，檢查日誌有沒有送進來」）；逾時錯誤附上 active sessions 的範圍 0～24，LLM 不再照著「0」下建議 |
| 因果鏈的完整流程 + 真的 LLM | Grafana 13.0.7、Tempo、VictoriaLogs | Webhook 進來到註記寫回：eap 經訊息佇列發事件、service-b 處理失敗，鏈上 service-b 是直接證據、eap 放在另一種可能。熔斷、金鑰被拒兩題各問 3 次，每次都把兩端寫進鏈裡；提示詞加了「一步只寫一個系統」之後再問 10 次，沒有一次被退回（2026-11-28） |
| 每一步帶自己的建議 + 真的 LLM | Grafana 13.0.7、VictoriaLogs | 4 個案例（s01、s11、h02、h06），每一步都帶著針對它的建議（2026-11-29） |
| 快速檢視的連結 | Grafana 13.0.7 | 用瀏覽器打開程式組的連結：VictoriaLogs、Elasticsearch 的查詢與時間窗帶進去並撈到日誌；VictoriaTraces、Tempo 直接開出那一條呼叫鏈；VictoriaMetrics 的查詢帶進去（2026-11-29） |
| LLM 不通的版面、出口的佔位與重送 | 假的 HTTP 端點 | 照設計 |
| 證據層的最壞情境（2026-11-29） | Grafana 13.0.7 ＋ VictoriaLogs v1.17.0／Elasticsearch 8.19.23，不經 LLM | 20 個系統、10,010 筆日誌（一個服務 9,000 筆同一種錯誤、5 個低頻服務各 2 筆、1,000 筆長 stack trace／巢狀 JSON／UUID 與 IP）、1,000 條關係：8 個請求，271／545 毫秒；低頻服務都留下；關係給 20 條；提示詞約 1.7 萬字元（約 5 千 token）。2,003 個詞的次數比較查詢兩種資料庫都收 |
| 壓測找到並修掉的坑（2026-11-29） | 同上 | 指標資料源不通時一張事故送 120 個請求（約 1 小時）→ 第一個失敗就停（3 個）；截 span 時丟掉源頭的失敗點 → 先留入口與源頭；延遲最高的邊進不了 20 條 → 先取 500 條候選；證據概況的計數矛盾。測試在 `tests/test_stress_evidence_graph.py` |
| 每一輪記下 1,000 條關係 | SQLite、PostgreSQL 16 | 0.16～0.4 秒、0.6～1.3 秒 |
| 自動測試 | SQLite、PostgreSQL 16 | 472 個；Grafana、各資料庫的回應都是實際錄下來的（`tests/fixtures/grafana13/`） |

**三情境的端到端實測（2026-11-29）**：真的 Grafana 告警規則 → Contact Point → Webhook → aiops-lite 服務（每個情境一個）→ 證據 → 真的 LLM → 註記 → 結案，
全程經 Grafana 13.0.7（Editor Token）。每個情境從 Webhook 送到註記寫好 41～61 秒（其中 LLM 10～18 秒）；aiops-lite 沒有任何 WARNING 或 ERROR，
註記都是 `[LLM 推論]`，都有從「進行中」更新到「已結案」。

| 情境 | 元件 | 合併 | 證據 | 結果 |
| --- | --- | --- | --- | --- |
| ① 模擬只有 OTel 自動埋點的 span（web-portal → mes-api → 沒埋點的 mes-db，只有 web-portal、mes-api 告警） | Tempo 2.9.0（service graph 寫進 VictoriaMetrics）、Elasticsearch | 2 → 1 張：service graph 上兩者之間有失敗的呼叫 | 呼叫鏈 3 條；延遲邊 mes-api→mes-db p95 95→12,800 ms、平均 13→7,797 ms、失敗率 0→24.6%；沒有業務 ID，沒有時間線 | mes-db 排在鏈的第 1 步。改用 VictoriaTraces 重跑（server.address 補上之後）：mes-api→mes-db 由 Trace 學到，mes-db 的等級由間接變直接 |
| ② 沒有 Trace（wms-api 呼叫 erp-gateway 連線池滿；另有不相干的 label-printer） | VictoriaLogs、VictoriaMetrics | wms-api＋erp-gateway 1 張（wms-api 的錯誤寫出 `http://erp-gateway:8080/...`）；label-printer 另一張 | 錯誤 3 種、警告 1 種、批號時間線 2 條、指標 4 條 | 慢查詢 → 連線池滿 → 呼叫端逾時都寫對；平常就有的 `redis-cache not ready` 沒被當成原因，redis-cache 也沒被學成關係 |
| ③A MQ 磁碟滿（cim-eap → mq-broker → svc-a／b／c，traceparent 沒過 MQ：4 條各自獨立的 trace） | VictoriaLogs、VictoriaTraces | mq-broker＋cim-eap 1 張（cim-eap 的錯誤寫出 `mq-broker:5672`；不寫的話靠 producer span 的 `server.address` 也合得起來）；**svc-a、svc-b、svc-c 各 1 張** | 主事故：錯誤 3 種、警告 4 種、時間線 2 條、呼叫鏈 3 條；consumer：只有警告與指標 | 主事故的原因寫對。三個 consumer 只寫佇列名稱、沒有失敗的 span，連不到 mq-broker，各自只能推測「收不到訊息」 |
| ③B 只有 svc-b 處理這批 lot 時出錯 | VictoriaLogs、VictoriaTraces | 只有 svc-b 告警 | 呼叫鏈 3 條（`via=messaging`）、時間線 2 條（同一個 lot：cim-eap 已發出、svc-b 失敗、svc-a 與 svc-c 成功） | 指出 svc-b 收到缺 `recipe_id` 的訊息；發布端漏欄放在「另一種可能」 |

這幾個數字要這樣看：
- **span 與日誌是照 OTel 語意慣例手寫的**（HTTP server／client、SqlClient、RabbitMQ producer／consumer 的屬性），不是真的 .NET 或 Java 自動埋點送出來的；
  真的埋點會帶哪些屬性、`server.address` 寫的是不是系統名稱，要在現場確認。
- **告警規則查的是腳本送進 VictoriaMetrics 的訊號**（`e2e_signal`），代替各系統自己的告警指標；aiops-lite 只看 Webhook，這一段不影響後面的流程。
- **① 用了縮短的時間窗**（`logs.window_padding_minutes: 1`、`logs.baseline_minutes: 5`）：Tempo 的 service graph 只收「現在」的 span，基線流量要即時送。
  預設的 10／30 分鐘沒有測。②、③ 用預設值。
- 測試工具自己出過三個問題，結果都排除後重跑：③A 第一次的 lot 時間排錯（沒有落在磁碟滿之後）；Trace 沒有照情境分開，前一輪的失敗 Trace 被下一輪撈到；
  Contact Point 刪不掉（還被通知路由引用），舊的那個帶著舊 Token，Grafana 收到 401 只試一次就丟掉（這也是後來 401 改印 WARNING 的原因）。
- 實測找到、還沒處理的：③A 的 consumer 合不進主事故；模型的保留語氣會把根因的等級壓成推測（② 的 erp-gateway）；
  Tempo 預設的直方圖桶最大 12.8 秒，30 秒逾時的 p95 被截在 12,800 ms；指標約 6 分鐘一個點，告警前幾分鐘的變化看不清楚。

**沒測過的**：現場的資料與日誌；映像檔與實際部署到叢集；公司 Grafana 的權限與版本；叢集版或有認證的 Victoria、Elasticsearch、Tempo；
內部 LLM；真的告警中心、Conductor 與知識庫（三個出口的格式都是自訂的，知識庫還不會送出）；查詢在大量資料上的耗時；現場 Tempo 有沒有開 service graph、日誌有沒有帶 trace id；Windows／.NET、Java 真的 OTel 自動埋點（三情境實測用的是照慣例手寫的 span）；Alertmanager 直接打 Webhook 的格式；service graph 那 12 次指標查詢在大規模下的耗時（最壞情境的壓測是直接餵數字）。

## 14. 已知限制

**資料與接入**
- **送給 LLM 的日誌沒有遮罩**：敏感資訊要在產生端去識別化，或用公司內部的模型。
- 只收 Grafana 自己判斷的告警：外部系統判斷完推出來的（Zabbix、Nagios、Alertmanager、Email）經不了 Grafana，要先變成 Grafana 查得到的資料再寫規則（第 9 節）。
- 沒有 Trace、日誌也沒提到別人的系統，不會跟任何人併；剛上線、又沒有 service graph 時關係圖是空的；從日誌學只認得已經看過的系統名稱。
- 系統之間的關係只從 Trace、呼叫鏈、錯誤日誌指名學：IIS Access Log 這類只有來源 IP 的資料學不到。學關係只在有新告警的輪次；30 天沒再看到就清掉。
- Trace 上呼叫的對象（`peer.service`，沒有就是 `server.address`）寫成 FQDN 或 IP 時，跟系統名稱對不上，關係圖上會多出那個名稱的節點，也合不起來；程式不做名稱對照。
- Webhook 被拒（401 Token 不對、400 內容看不懂）時 Grafana 不重送、直接丟掉那批告警：aiops-lite 會印 WARNING，但告警已經漏了，要回 Grafana 修。
- 只認同一個 Grafana 組織、一個副本；Tempo 收到 Trace 後要 8～40 秒才搜得到（用編號取則立刻取得到）。

**元件的行為**
- **VictoriaMetrics 會丟掉 exemplar**（v1.110.0 實測）：沒辦法從告警指標直接拿慢請求的 trace id。
- **Tempo 2.9.0 對沒埋點的資料庫，server 端填的是呼叫端量的耗時**（兩端一模一樣），「server 端沒資料改用 client」在這個版本沒有觸發過，只有測試驗過。
- p95 是桶內插的：預設的桶從 0.1 秒起跳，基線 20 毫秒的呼叫會算成 95 毫秒左右；快的呼叫看平均。
- VictoriaTraces 的 service graph 沒有延遲與失敗數，只能當線索、不能拿來合併；它回報的呼叫次數會重複計算，所以不用。

**分析**
- **依據等級評的是證據，不是推理**：兩個系統的錯誤日誌互相指名時兩邊都是直接證據，誰先誰後程式分不出來；「舊的錯誤變頻繁」不是新錯誤，只算間接證據。判定規則是這個專案自己定的，只在人造案例上跑過。
- **註記上不印依據等級**（使用者決定）：值班人員從註記上分不出哪一條有直接證據、哪一條是推測；等級在事故 API 與資料庫裡。
- 「時間窗之前最後一筆錯誤」只往回找 24 小時、只取一筆，而且只找時間窗內完全沒有錯誤的系統；數字的範圍只看獨立的數字（機台、批號、位址裡的不算）、只來自撈回來的樣本，每筆的數字個數不一樣就不給。
- 錯誤與警告共用 `logs.max_hits`：警告很多時最新的那一批可能大半是警告，較早的錯誤靠「各系統最早的幾筆」補。
- 時間線靠各系統的時間戳排序，沒有對時的話先後可能是錯的；指標走勢的基準是事故前的中位數，事故前就在爬升的序列倍數會偏小。
- 提示詞裡「事故期間幾分鐘」（`count_windows.during_minutes`）是四捨五入，`window_minutes` 是無條件進位，兩者可能差 1。

**上限與耗時**
- 一個系統連的關係超過 500 條時（`main.RELATION_CANDIDATES`，未驗證泛化），超過的照「最近看到」截掉，排不進延遲的排序；一條 Trace 的源頭失敗點比 `traces.max_spans` 還多時照開始時間取前面的。
- 任何一個來源整個不通時，一張事故在那個來源上最多等約 92 秒（3 次 × `grafana.timeout_seconds` 30 秒＋退避）；四個來源同時不通約 6 分鐘，還在 `/healthz` 的 10 分鐘內。

## 15. 檔案與擴充點

| 檔案 | 行數 | 職責 |
| --- | --- | --- |
| `src/server.py` | 221 | 收 Webhook、debounce、單一工作執行緒、`/healthz` |
| `src/main.py` | 365 | 一輪的流程 |
| `src/config.py` | 465 | 讀 `config.yaml`（嚴格檢查；一般設定照 `FIELDS` 表） |
| `src/grafana.py` | 244 | 解析 Webhook、對 Grafana 的 HTTP、資料源代理的通道（`DatasourceProxy`）、指標查詢、註記 |
| `src/logs.py` | 301 | 日誌來源的介面 `LogStore` 與兩種實作，同一種形狀 |
| `src/traces.py` | 180 | Trace 來源的介面 `TraceStore` 與兩種實作，統一成 Jaeger 的形狀 |
| `src/graph.py` | 206 | service graph（含延遲邊列表）、日誌指名、子圖裁切 `prune`；只提供事實 |
| `src/times.py` | 22 | 時間的解析與 UTC 格式（純函式） |
| `src/promql.py` | 71 | 時間窗 `Window`、PromQL 組裝、捨入、倍數（純函式） |
| `src/grouping.py` | 191 | 收斂、結案、哪些連結可以合併（`failing_links`）（純函式） |
| `src/evidence/__init__.py` | 20 | 對外匯出的名稱（`from src import evidence as gather`） |
| `src/evidence/collect.py` | 452 | 對來源發查詢、組成一包證據、找失敗的 Trace |
| `src/evidence/logprep.py` | 150 | 日誌的前處理（純函式） |
| `src/evidence/traceprep.py` | 121 | 呼叫鏈的前處理（純函式） |
| `src/evidence/grade.py` | 44 | 依據等級的判定（純函式） |
| `src/rca.py` | 267 | 組提示詞、呼叫 LLM、檢查回答（含每一步的建議；不排版） |
| `src/report.py` | 301 | 註記上每一行的寫法與整份註記的組裝、證據概況；結構化的分析結果 → 文字只在 `notes()` |
| `src/outputs.py` | 183 | 事故 API、修復請求、知識庫（佔位、不重送、重試） |
| `src/db.py` | 294 | 建表與自動補欄位 |

另外：`RELEASE_NOTES.md`（版本說明）、`docs/IPO.md`（輸入／處理／輸出的資料規格，對接下游用）、`config.example.yaml`（設定的完整說明）、`deploy/helm/aiops-lite`、`deploy/fluent-bit/`（三個系統的範例）、`dashboards/`、
`eval/`（評估）、`tests/`（`tests/fixtures/grafana13/README.md` 寫每份錄下來的樣本怎麼錄的）、`demo/README.md`（Grafana 實際畫面）。

測試：`python -m pytest tests -q`；`TEST_DATABASE_URL=postgresql+psycopg://… python -m pytest tests -q` 在 PostgreSQL 上跑同一批。
幾個專門的測試：`tests/test_backends.py`（兩種來源給一樣的證據）、`tests/test_stress_evidence_graph.py`（證據層與 graph 的壓測）、`tests/test_explore_links.py`（快速檢視的網址）、`tests/test_eval_smoke.py`（eval 跟著 `src/` 動得了）。

**擴充點**：
- 來源的介面寫成正式定義：`logs.LogStore`、`traces.TraceStore`（`typing.Protocol`）；`evidence.collect_evidence` 只認這兩個介面。
  service graph 的一條邊長什麼樣寫在 `src/graph.py` 開頭。
- 請求怎麼送到資料來源交給「通道」：`grafana.Channel`，現在只有 `grafana.DatasourceProxy`（在路徑前面接
  `/api/datasources/proxy/uid/<uid>`，經 Grafana 用那一把 Editor Token）。日誌、Trace、相依關係、指標的查詢都走它，來源類別只寫資料來源自己的路徑。
- 要接新的來源（例如 Instana）：寫一個照介面的類別、把對方的格式轉成現有的形狀，樣本從真的元件錄。能經 Grafana 外掛代理就用
  `DatasourceProxy`；要直連就另寫一個通道，但那等於多一把 Token，要先改 `CLAUDE.md` 的界線。**現在沒有任何 Instana 的程式。**


## 16. 下一步

**等決定的**：
1. 有延遲數字的邊要不要算間接或直接證據（現在只靠關係邊被點名的系統是「推測」；放寬要改 `CLAUDE.md` 的界線）。
2. 沒有 trace id 時用 service graph 補撈鄰居系統的日誌：2026-11-28 做過、實測有效（只有 API 告警、原因在沒告警的資料庫日誌裡時，LLM 說得出具體原因），使用者決定先不要，已移除；程式在 Git 歷史的 fc69d4d。評估案例裡沒有「鄰居有日誌」的情況，量不到它。

**Phase 2：歷史案例參考（只有設計，還沒有實作）**：工程師在註記上用標籤確認「準確」的已結案事故，分析新事故時檢索相似的舊案給 LLM 參考，
不重新訓練模型。兩個防呆：只收明確的標籤回饋、不做隱式回饋；舊案不能進幻覺檢查的範圍（舊案裡的系統名稱不算這次的憑據）。
等試行累積真實事故之後再做：現在沒有真實案例，做了也無法驗證有沒有幫助。
