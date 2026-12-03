# CLAUDE.md - aiops-lite 開發規範

## 0. 這個 repo 是什麼

事件驅動的極簡 AIOps：公司 Grafana 的告警經 Webhook 推進來 → 等一段 debounce → 跨系統收斂成事故 → 收集證據交給 LLM → 寫回 Grafana 註記，
並把事故送給下游的 API（告警中心／派工）、對貼了修復流程標籤的告警送修復請求（Conductor）。後兩個出口沒有下游時是佔位。

原本的 aiops-platform（管線加可插拔算子、自帶偵測器、自己的 Grafana 與 Alertmanager chart）已經移除，要找請看 Git 歷史。
這裡沒有管線引擎、沒有算子註冊、沒有偵測演算法；不要照舊平台的寫法加回來，除非使用者明確要求。

---

## 1. 不可違背的界線

| 界線 | 內容 |
| :--- | :--- |
| **查資料只有一把 Grafana Editor Token** | 日誌、Trace、指標、註記全部經 Grafana（資料源代理、Annotations API）。日誌可以是 VictoriaLogs 或 Elasticsearch，Trace 可以是 VictoriaTraces 或 Tempo，指標一律是 VictoriaMetrics，不另外對 Prometheus 驗證（使用者決定，2026-11-27）（`logs.type`、`traces.type`；使用者決定日誌與 Trace 兩種都支援，2026-11-26）。嚴禁直連它們，也嚴禁直連產線資料庫 |
| **什麼算異常由各系統自己的 Grafana 規則決定** | 平台不判斷數值、不放偵測器。告警沒推進來，平台就什麼都不做。唯一照名稱略過的例外：規則名稱帶 `[Test]`／`[測試]` 的告警不收（`grafana.TEST_MARKS`；使用者決定，2026-12-02，略過的要列在回給 Grafana 的 problems 裡，不准無聲丟掉，也不准再加別的字樣）。指標走勢那包證據只做算術（基準、最大、倍數），不准加「超過多少算異常」的門檻；要抓趨勢就寫成 Grafana 規則（`README.md` 第 9 節） |
| **進只有一個、出只有四個** | 進：Grafana 告警 Webhook。出：Grafana 註記、事故 API、修復請求（`src/outputs.py`；使用者決定照架構圖加後兩個，2026-11-26）、知識庫（結案的分析記下來給之後檢索；使用者決定加，2026-11-29，**目前只有佔位、不送出**；只有寫入，分析前去查知識庫沒有做，要做得先改「查資料只有一把 Grafana Editor Token」這條）。除此之外不對外做任何事：不重啟、不改設定、不起子行程。新增出口要使用者明確要求 |
| **自動修復只認規則上的標籤** | 跑哪個修復流程只由告警規則上的 `aiops_remediation` 標籤決定（人事先寫好的）。**LLM 的推論不准觸發、也不准選擇修復流程**；只對還在響的告警、還沒結案的事故送；同一張事故、同一條告警、同一個流程只送一次；預設關閉。這幾條不准放寬 |
| **沒有下游就佔位，不准假裝送了** | 出口沒設網址（或修復沒有 enabled）：不送，只把本來會送的內容記進 `deliveries` 表，註記上寫「佔位，沒有送出」。送出去的格式是這個專案自己定的，沒有跟真的系統對過之前，文件不准寫成已經整合 |
| **LLM 的結論不准看起來像定論** | 註記第 2 行固定是 `根因分析｜[LLM 推論] …` 或 `根因分析｜[未經分析] …`；底下是一條因果鏈（由原因到現象，最多 4 步）與最多 2 個別的解釋（使用者決定改成因果鏈，2026-11-28：兩端共同構成的問題不硬選一個源頭）。每一步都有依據等級：直接證據／間接證據／推測；**註記上不印等級**（使用者決定，2026-11-29：版面只留原因與建議），等級照判、照排別的解釋、存在事故上、送進事故 API（`grade`）。鏈的順序是模型說的因果順序，程式不重排。**等級由程式照證據判定（`evidence.evidence_grade`），模型不給分數**（使用者決定，2026-11-28，取代 2026-11-25 的 0～100 分數：模型自評的分數同一份證據會飄）。等級講的是指向那個系統的證據有多直接，不是機率，文件與畫面都不准寫成機率或加 %；只出現在告警與關係邊的系統一律是推測、模型自己標成推測的一律是推測，這兩個把關不准拿掉（註記上不印，結構化的等級還是照這兩條判）；不准讓模型的說法把等級往上調。註記上「快速檢視｜Logs｜Metrics｜Traces」的 Grafana Explore 連結**一律由程式**照設定的資料源 uid、事故的系統與時間窗組（`grafana.explore_url`），不准讓 LLM 產生網址，也不准為了它多打任何 API。根因分析講的是問題為什麼會發生，不是每次都指一個源頭系統；系統關係與機台批號欄位是有就用，沒有不算缺、註記不提（使用者決定，2026-11-26）。註記的主角是根因分析，證據的狀況只在日誌查了卻對不上、查詢失敗時用一行補充（使用者決定，2026-12-02：手上有幾筆的計數、沒有呼叫鏈、指標查了沒有資料、沒接哪些來源不印在註記上，照舊交給 LLM）；點名的系統要有憑據：有告警、在關係邊或呼叫鏈裡，或名稱原樣出現在送給模型的證據文字裡（關係邊是加分的、不是白名單；使用者決定，2026-11-26）。證據裡完全找不到的名稱，是鏈的第一步或結論提到它就整份不採用，其餘的只拿掉那一個；機台批號找不到一律整份不採用。LLM 連不上、格式不對、整份不採用時不硬猜：第 2 行寫 `[未經分析]` 加原因與什麼時候再試，底下直接列程式收集到的證據（原文與筆數，最多 5 行）。那幾行沒有經過模型，不准標成 `[LLM 推論]`，也不准加排名或判斷的字眼。每一條原因後面的「→ 建議：…」是模型寫給值班人員看的文字（使用者決定加，2026-11-27；2026-11-29 改成綁在每一步上，取代原本底下另一行的「下一步建議｜…」）：只有經過模型分析時才有，**程式不准照著它做任何事**，也不准拿它觸發或選擇修復流程；建議裡夾了證據裡找不到的識別碼，只清掉那一步的建議 |
| **系統關係只准從看到的資料來** | 沒有手寫的 `edges`（使用者決定移除，2026-11-27）。關係只有三個來源：Trace 資料庫自己的 service graph（Tempo 的指標或 VictoriaTraces 的相依關係）、事故的呼叫鏈、錯誤日誌裡原樣提到的已知系統名稱（`src/graph.py`，存在 `observed_calls` 表並標來源）。不准從「常常一起告警」或時間接近去推關係。**合併事故的條件不准放寬**：兩個系統都在告警，而且這段時間它們之間有失敗的呼叫（那一段自己失敗才算）或一方的錯誤日誌指名另一方；只是平常有呼叫路徑不併。關係不算直接證據：只靠它被點名的系統，依據等級是推測 |
| **資料源的缺口不在程式裡補** | 沒日誌、欄位對不上、時間戳錯，照實寫進證據的補充說明與文件的「已知限制」。格式差異只能用 `config.yaml` 的欄位對照吸收，不准寫業務特判 |
| **設定只有一份 `config.yaml`** | 唯一的環境變數是 `AIOPS_CONFIG_FILE`。鍵名打錯、型別不對、必填沒填，啟動時直接報錯 |
| **機密不進 Git** | Token、密碼只放 `config.yaml`／`secrets.values.yaml`（已被 `.gitignore` 排除）；Helm 用 Secret 掛載 |
| **單副本** | 一個 aiops-lite 對一個 Grafana，只跑 1 個副本（單一工作執行緒，debounce 狀態在記憶體） |
| **不動公司的 Grafana 本體** | 只在它的介面或 API 上設 Contact Point、通知路由、資料源、儀表板；不改映像檔。外掛只有一個例外：日誌用 VictoriaLogs 時，它的資料源外掛（`victoriametrics-logs-datasource`）要請 Grafana 管理員裝；用 Elasticsearch、Tempo 不用裝任何外掛 |

---

## 2. 檔案與依賴方向

```
grouping、promql、times（不依賴任何模組）
   ▲
report、db、grafana、outputs
   ▲
logs、traces、graph（用 grafana）
   ▲
evidence（套件：collect 收集證據，用 grafana；logprep、traceprep、grade 是純函式。日誌與 Trace 的來源是傳進來的物件，不知道後面是哪一種）
   ▲
rca（組 Prompt、呼叫 LLM、檢查回答；用 evidence，排版交給 report）
   ▲
config（讀設定；用到上面各模組的選項型別）
   ▲
main（一輪的流程：照設定建來源物件、學系統關係、叫 rca、寫註記、叫 outputs）
   ▲
server（HTTP 服務與排程；流程只呼叫 main 的那一輪，另外直接用 db 落地 Webhook、用 grafana 解析它）
```

| 檔案 | 職責 |
| :--- | :--- |
| `src/server.py` | 收 Webhook（Bearer 驗證、先落地再回 200）、debounce、單一工作執行緒、`/healthz` |
| `src/main.py` | 「一輪」的流程 |
| `src/config.py` | 讀 `config.yaml`（嚴格檢查）：`Settings`、一般設定的對照表 `FIELDS`（欄位、區段、鍵、型別、範圍）與 `from_dict` |
| `src/grafana.py` | 解析 Webhook、Explore 網址（`explore_url`，純函式）、對 Grafana 的 HTTP（重試、錯誤訊息；重試後還是不通丟 `GrafanaUnreachable`：要對同一個來源連發很多條查詢的地方看到它就停，不准每一條都再等一次逾時）、資料源代理的通道（`Channel`／`DatasourceProxy`：代理路徑的前綴只寫在這裡）、指標查詢、註記 |
| `src/logs.py` | 日誌來源的介面（`LogStore`）與兩種實作（VictoriaLogs、Elasticsearch）：同一組方法，回同一種形狀 |
| `src/traces.py` | Trace 來源的介面（`TraceStore`）與兩種實作（VictoriaTraces、Tempo）：同一組方法，回同一種形狀（Jaeger 的） |
| `src/graph.py` | 系統之間的關係。查詢與算術：讀 Tempo 的 service graph（含延遲邊列表：事故期間與事故前的請求量、失敗率、p95、平均）、從日誌找提到的系統（只提供事實，要不要合併由 `grouping.failing_links` 決定）；子圖裁切：`prune`（兩跳、排序、上限，純函式）。格式化給 LLM 在 `evidence.relation` |
| `src/times.py` | 時間的解析（RFC3339，小數秒到奈秒）與給 LLM、下游看的 UTC 格式（純函式）。要讀或寫這兩種時間就用它，不要各寫一份 |
| `src/promql.py` | 時間窗（事故期間與事故前的基線，全部共用同一個定義）、PromQL 組裝、捨入與倍數（純函式，不連線） |
| `src/grouping.py` | 收斂（純函式）：同實體合併、有連結的併成一張、併入進行中事故、結案；**哪些連結可以拿來合併的規則也在這裡**（`failing_links`） |
| `src/evidence/` | 證據。別的模組一律 `from src import evidence as gather`，用 `__init__.py` 匯出的名稱（區域變數常叫 evidence） |
| `src/evidence/collect.py` | 對來源發查詢、組成一包證據（日誌、呼叫鏈含訊息佇列的連結、指標走勢、系統關係）；找失敗的 Trace（`recent_error_traces`／`chain_of`，合併事故時也用）。撈不到寫進 `notes`，不擋整輪 |
| `src/evidence/logprep.py` | 日誌的前處理（純函式）：樣板、同類歸併、數字範圍、計數用的詞、識別碼計數 |
| `src/evidence/traceprep.py` | 呼叫鏈的前處理（純函式）：`summarize_trace`、`linked_spans`、`calls_in` |
| `src/evidence/grade.py` | 依據等級的判定（`evidence_grade`，純函式） |
| `src/rca.py` | 組 Prompt、呼叫 LLM、幻覺檢查（每一步的建議也檢查）。只產生結構化的結果，不排版 |
| `src/report.py` | 註記上每一行的寫法都在這裡（純函式）：因果鏈與別的解釋的寫法（每一條後面接它的建議）、等級的字樣、LLM 不通時的說明與證據列表、整份註記的組裝；證據概況（`overview`、`overview_text`、`overview_brief`：手上有什麼、缺什麼與原因）。事故上結構化的分析結果（`chain`、`failure_kind`、`facts`、`evidence_brief`）→ 文字只在 `notes()`；別的模組要用分析結果就讀結構化的欄位，**不准反過來拆註記的文字** |
| `src/outputs.py` | 註記以外的三個出口：事故 API、修復請求、知識庫（含佔位、不重送、重試；知識庫目前只有佔位） |
| `src/db.py` | SQLAlchemy Core（SQLite／PostgreSQL），啟動自動建表與補欄位 |

依賴方向不准反過來（例如 `grouping` import `grafana`）。目前沒有自動檢查，靠 code review。

---

## 3. 新東西放哪裡

 * **要調門檻、時間、欄位名稱、標籤名稱？** 不寫程式：改 `config.yaml`（Helm 是 `values.yaml` 或 `extraConfig`）。可調項目見 `config.example.yaml`，內部常數見 `README.md` 第 10 節。
 * **要讓某個系統的告警進來？** 不寫程式：在公司 Grafana 的規則貼標籤、設通知路由（`README.md` 第 9、11 節）。
 * **要讓指標走勢成為 RCA 證據？** 不寫程式：`config.yaml` 的 `metrics.queries` 加一條查詢。全部的輸入與最理想的狀態見 `README.md` 第 9 節。
 * **要改提示詞、或改證據交給 LLM 之前的處理？** 先照 `README.md` 第 12 節跑評估量出現況，改完再跑，數字記進那一節的表。合併的門檻是**防大崩壞**（使用者決定，2026-11-29，取代原本「留出只要變差就不合併」）：只有明顯退步才擋——開發用或留出的整體答對次數掉超過 10%，或改前穩定（5/5）的案例改後錯 2 次以上；掉 1～2 次在模型的正常浮動內，不擋，照實記進表、寫明是哪個案例。改動沒有動到提示詞與證據的內容時，這種小幅浮動不用加跑來證明。不准為了讓留出的案例過關去調程式。前處理只能歸類與計數，不准貼「暴增」「雜訊」這類要門檻的標籤。
 * **要讓日誌成為 RCA 證據？** 不寫程式：照 `README.md` 第 9 節的統一欄位規範送進 VictoriaLogs 或 Elasticsearch，範例在 `deploy/fluent-bit/`。
 * **要加新的設定項？** `src/config.py` 的 `Settings` 加欄位、`FIELDS` 加一列（型別與範圍）；清單或彼此有關的檢查才寫進 `from_dict`，同步更新 `config.example.yaml`、`README.md` 第 10 節、Helm `values.yaml`。
 * **要算時間窗或組 PromQL？** 用 `src/promql.py`（`Window`、`increase`／`quantile`／`mean`、`round4`、`ratio`），不要在各模組各寫一份。
 * **要加新的證據來源？** 對 Grafana 的呼叫寫在 `src/grafana.py`，收集寫在 `src/evidence/collect.py`、純粹的整理寫在 `logprep.py`／`traceprep.py`；撈不到要寫進 `evidence["notes"]`，不准讓整輪失敗。
 * **要支援另一種日誌或 Trace 的資料庫？** 在 `src/logs.py`／`src/traces.py` 加一個照 `LogStore`／`TraceStore` 的類別，回傳的形狀跟現有的一樣，`main.py` 的 `log_store`／`trace_store` 加一個選項。
   請求一律經通道（`self.channel.request(...)`，預設 `DatasourceProxy`），來源類別裡不准自己拼 `/api/datasources/proxy/...`。要直連資料來源的通道等於多一把 Token，要使用者先改第 1 節的界線。
   `src/evidence/`、`rca.py` 不准出現任何一種資料庫的名字或查詢語法。要有「同一批資料、兩種來源、整包證據一樣」的測試（`tests/test_backends.py`），樣本要從真的元件錄。
 * **要改送給下游的內容？** `src/outputs.py` 的 `incident_payload`／`remediation_payloads`／`rag_payload`；改了要換 `schema` 的版本號。跟真的下游對過之前，照實寫「格式自訂、未對接」。
 * **要加資料庫欄位？** `src/db.py`（啟動時會自動補欄位，不用另外寫遷移）。
 * **要改儀表板？** `dashboards/*.json`，在公司 Grafana 匯入。

---

## 4. 送出修改前的驗證

```bash
python -m pytest tests -q                                             # SQLite
TEST_DATABASE_URL=postgresql+psycopg://… python -m pytest tests -q    # PostgreSQL 再跑一遍
helm lint deploy/helm/aiops-lite                                      # 有動 chart 的時候
python -m eval.run --set tuning && python -m eval.run --set heldout   # 有動提示詞或證據前處理的時候：改之前、改之後各跑一次
```

測試用的 Grafana、VictoriaLogs、VictoriaTraces、Elasticsearch、Tempo 回應是實際錄下來的（`tests/fixtures/grafana13/`），不要手寫假的回應格式去取代。
假的 Grafana 用 `tests/logsql.py`（只懂 `src/grafana.py` 會送的那幾種 LogsQL）照查詢條件篩資料；改了查詢的寫法，要對真的元件重跑 `record_victoria.py`，
並讓 `tests/test_grafana.py` 的「假的跟真的答案一樣」那兩個測試通過，不准只改 `tests/logsql.py` 去迎合。

---

## 5. 發版與 Release Note

每次打 tag 後，馬上更新 `RELEASE_NOTES.md`：在最上面加一節（版本、日期），只寫這個 tag 與上一個 tag 之間動了什麼，文字精簡扼要。

 * **內容**：做什麼／動了哪些部分（用表格或條列）、升級注意（設定鍵、資料庫、不相容的地方）、驗證狀態、已知限制或未對接的項目。
 * **驗證狀態**照 §100：實測過的與沒測的分開寫，沒跑的就寫沒跑。
 * **一起對**：`deploy/helm/aiops-lite/Chart.yaml` 的 `version`／`appVersion` 與映像檔 tag 有沒有跟著版本；README 第 13 節的測試數。
 * 還沒打 tag 的內容不寫成已發版；舊的版本說明不改寫。

---

## 99. 開發行為與驗收鐵律

1. **不准拿環境或安全問題當不驗證的藉口**：開發與驗證用 `.gitignore` 排除的 `config.yaml`。缺資料或連線時，主動給最精簡的一行指令，不要求使用者走繁複流程。
2. **真實元件優先於單元測試**：「測試全過」不等於完成。動到查詢、Webhook、註記、LLM 的改動，要對真的 Grafana、設定會用到的那種日誌與 Trace 資料庫（動到共用的部分就兩種都要）、LLM 跑過；回報時貼實際的結果（撈到幾筆、漏掉什麼、誤撈什麼、LLM 的回應），不准只報「通過 N 個測試」。
3. **先拿到結果，周邊清理後置**：使用者要求跑驗證時，不主動轉去重構周邊。
4. **提案前先過五把尺**（使用者決定，2026-12-02）：調整現有功能、修現場問題時，提出改動前與改完後各量一次，中任何一條就是過度設計，換成更小的做法再提。
   回報時要寫出量的結果，不准只寫「已檢查」。
   1. **為了 1 個特例改了整個規則嗎？** 不准為某個案例、某個系統寫專屬的分支；要用一句通用的邏輯或一條提示詞原則涵蓋，類似的情況也要一起變好。
   2. **要別人配合改東西嗎？** 程式的設計不准靠別人維護對照表、白名單或自訂標籤才能動；能消化在 aiops-lite 內部（提示詞、現有設定）的就不往外推。
      這一條管的是程式設計，不是資料品質：系統名稱三邊一致、錯誤訊息寫出原因、測試規則不貼納管標籤，這些只能靠各系統，程式不替他們補（第 1 節「資料源的缺口不在程式裡補」），照實列成對方要做的事。
   3. **多了一個要人去調的魔術數字嗎？** 不加猜測性的門檻（幾分鐘、相似度多少）；靠看得到的事實（有沒有呼叫關係、事故前後的次數）。
   4. **程式變複雜了，效果卻沒變好嗎？** 不為「以後可能會有」先建抽象、工廠或設定欄位。改前改後跑評估：分數掉了就擋。
      分數沒變時（評估只量根因的系統有沒有在鏈裡，量不到註記好不好讀），要拿得出現場看得到的差別，拿不出來就不合併；
      分數沒掉也不代表沒事，有懷疑的案例要另外多問幾次（2026-12-02 的 h07：整套還在門檻內，多問 10 次才看出 8/10 掉到 3/10）。
   5. **半夜值班的人看得出差別嗎？** 每個改動都要對得上一個現場的痛點（少一句讓人誤會的話、多一段能直接拿去查的錯誤原文、少一張被測試告警弄髒的事故）；對不上的不做。
   不在這五把尺的範圍內、不准以「過度設計」為由拿掉的既定設計（使用者決定保留，為接下來的對接預留）：知識庫出口的佔位（`outputs.rag`）、
   資料來源的通道與介面（`grafana.Channel`／`DatasourceProxy`、`LogStore`／`TraceStore`）。

---

## 100. 測試誠實性

1. **不准改既有測試的數值或斷言去迎合程式**。行為真的變了要改斷言時，在 commit 訊息寫明原因與語意變更。
2. **程式不准知道自己在被測試**：不准有 `if is_test`、`if "mock" in …` 這類分支。隔離只能靠注入（`transport`、`run_round`、`db_url`）。
3. **狀態不准跨輪殘留**：這是常駐服務。新增旗標、快取、計數器時，要說明它在跨輪執行時怎麼重置；不准用模組層級或類別層級的可變狀態，也不准依賴重啟來重置。要跨重啟保留的（例如 LLM 退避次數）存資料庫。
4. **死區照實寫**：某種資料撈不到、某種情況判不出來，寫進文件的「已知限制」或測試的 docstring，不准換測試資料粉飾。
5. **不准用客製化補丁讓測試過關**：不准針對特定服務名、資料長度、場景寫分支或字面值比較。新增或調整門檻與常數時，寫明來源、驗證的資料、有沒有留出驗證；沒有就寫「未驗證泛化」。
6. **沒驗證的就說沒驗證**：文件的「驗證狀態」要分開寫實測過的與沒測過的；假資料跑出來的結果不准寫成產線結果。
