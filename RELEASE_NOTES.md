# Release Notes

## v2.0.0（2026-12-03）

舊的 aiops-platform（管線、可插拔算子、自帶偵測器）已移除，這是 aiops-lite 取代它的第一個版本。`1.0`～`1.2` 是舊平台的 tag。

### 做什麼
Grafana 告警 Webhook → debounce → 跨系統收斂成事故 → 收集證據 → 一次 LLM 根因分析 → 寫回 Grafana 註記。只用一把 Grafana Editor Token。

### 重點
| 範圍 | 內容 |
| --- | --- |
| 進與出 | 進：Grafana Webhook。出：Grafana 註記、事故 API、修復請求、知識庫（後三者沒設網址時是佔位，不送出） |
| 證據 | 日誌（VictoriaLogs／Elasticsearch）、Trace（VictoriaTraces／Tempo）、service graph 與延遲基線、指標走勢、批號時間線、往回找最後一筆錯誤 |
| 收斂 | 兩個系統都在告警，且其間有失敗的呼叫或錯誤日誌指名對方才合併；系統關係只從看到的資料學，沒有手寫 edges |
| 分析 | 因果鏈（最多 4 步）、別的解釋最多 2 個、每步附建議；依據等級由程式判定；幻覺檢查；LLM 不通時 `[未經分析]` 並直接列證據 |
| 註記 | 不印等級、不印系統自白；「快速檢視」Explore 連結由程式組；只在日誌對不上或查詢失敗時補一行證據 |
| 修復 | 只認規則上的 `aiops_remediation` 標籤，LLM 不能觸發或選擇；預設關閉 |
| 提示詞 | 系統提示詞 4,719 → 約 900 字，評估分數不變 |
| 維運 | 單一 `config.yaml`、`/healthz`、LLM 失敗指數退避、資料表自動補欄位；SQLite／PostgreSQL |

### 本版最後的清理
移除沒在用的依賴（numpy、pandas）與死碼、修正過期的說明與儀表板文字；行為不變。

### 升級注意
- 只能跑 1 個副本。
- 設定鍵打錯或必填沒填，啟動直接報錯；移除了手寫 `edges`。
- 資料庫不用遷移，啟動時自動補欄位。

### 驗證狀態
- 實測：測試 472 個（SQLite；PostgreSQL 在前幾輪過，本版文件整理後沒重跑）、對真實 Grafana 13 與 LLM 的評估與真實流程。
- 未對接：事故 API、修復請求、知識庫的送出格式是自訂的，還沒跟公司下游對過；知識庫目前只有佔位。
- 已知限制見 `README.md` 第 14 節。
