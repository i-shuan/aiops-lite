"""把一個事故寫成 Grafana 註記。主角是根因分析；數字與時間由程式產生。

  第 1 行（程式）      受影響系統、嚴重度、收斂的告警筆數
  第 2 行              根因分析｜[LLM 推論] 一句結論   或   根因分析｜[未經分析] …（沒設定 LLM：原始的告警清單；
                       LLM 連不上或回答沒通過檢查：原因與什麼時候再試）
  • …                  因果鏈，由原因到現象（最多 4 步），接著是 • [另一種可能] …（最多 2 個）。每一行是
                       「系統：發生了什麼 → 建議：…」：內容與建議是模型寫的（建議只給人看，程式不會照著做）。
                       依據等級照判、照排，但不印在註記上。沒有經過模型時沒有這幾行
  ・…（程式）          只有 LLM 沒有分析成的時候：程式收集到的證據，原文與筆數（最多 5 行），沒有推論
  證據｜…（程式）      最多一行，只在日誌查了卻對不上、查詢失敗時才有（overview_brief）
  自動修復｜…（程式）  請下游跑了哪些修復流程、狀態；沒有就沒有這一行
  快速檢視｜…（程式）  Logs／Metrics／Traces 的 Grafana Explore 連結，照設定與事故的時間窗組的（不經 LLM）
  最後一行（程式）     起訖時間（台灣時間）+ 觸發告警的規則連結

Grafana 的註記文字會當 HTML 顯示（消毒過），所以換行用 <br>、連結用 <a>；系統名稱、規則名稱、LLM 的文字一律先跳脫，
日誌或模型輸出裡的 <script>、<img> 之類不會變成標籤。
"""
from __future__ import annotations

import html
from datetime import datetime
from typing import Any
from urllib.parse import quote
from zoneinfo import ZoneInfo

from src.grouping import SEVERITY_RANK, Incident

STATUS_TEXT = {"open": "進行中", "closed": "已結案"}


def local_time(t: datetime, tz: str) -> str:
    return t.astimezone(ZoneInfo(tz)).strftime("%Y-%m-%d %H:%M")


def rule_link(grafana_url: str, rule_uid: str, title: str) -> str:
    """Grafana 告警規則的編輯頁：在那裡改 aiops_severity 標籤，下一輪就生效。"""
    if not rule_uid:  # webhook 沒帶 ruleUID：只顯示名稱，不給壞掉的連結
        return html.escape(title)
    href = f"{grafana_url.rstrip('/')}/alerting/{quote(rule_uid, safe='')}/edit"
    return f'<a href="{html.escape(href, quote=True)}" target="_blank">{html.escape(title)}</a>'


def explore_line(links: list[tuple[str, str]]) -> str:
    """「快速檢視｜Logs｜Metrics｜Traces」：每個名稱是一個連結（網址由 main 照設定組好，見 grafana.explore_url）。沒有連結就是空字串。"""
    return "快速檢視｜" + "｜".join(f'<a href="{html.escape(url, quote=True)}">{html.escape(name)}</a>' for name, url in links) if links else ""


MAX_TRIGGER_VALUES = 3   # 一條規則最多印幾個觸發值（版面的上限）


def trigger_values(values: Any) -> str:
    """規則觸發當下各節點的數值，寫成「A=350、C=1」。Grafana 的 Webhook 原樣給的（鍵是規則裡各查詢與運算式的代號），
    程式不解讀哪一個是門檻：只是讓人看得到規則是踩到什麼數字才響的。不是數字的不印。"""
    shown = [f"{key}={value:.4g}" for key, value in sorted((values or {}).items())
             if isinstance(value, (int, float)) and not isinstance(value, bool)]
    return "、".join(shown[:MAX_TRIGGER_VALUES])


def render(incident: Incident, grafana_url: str, tz: str, max_links: int = 5, explore: list[tuple[str, str]] = ()) -> dict[str, Any]:
    """回傳 POST／PATCH /api/annotations 的內容（time、timeEnd、tags、text）。explore 是「快速檢視」那一行的 (名稱, 網址)。"""
    line1 = (f"【{incident.severity}・{STATUS_TEXT[incident.status]}】"
             f"受影響系統：{html.escape('、'.join(incident.services))}｜收斂告警 {incident.alert_count} 筆")
    line2 = "根因分析｜" + html.escape(" ".join(incident.summary.split()))   # 這一行是主角；[LLM 推論]／[未經分析] 的標示緊接在後
    end = incident.ended_at if incident.status == "closed" and incident.ended_at else None
    span = f"{local_time(incident.started_at, tz)} ～ {local_time(end, tz) if end else '進行中'}（台灣時間）"
    rules: dict[tuple[str, str], str] = {}  # (rule_uid, 規則名稱) -> 這條規則在這個事故裡最高的嚴重度
    seen: dict[tuple[str, str], str] = {}   # 同一條規則最早響的那一筆的觸發值
    for m in sorted(incident.signals.values(), key=lambda m: m["starts_at"]):
        key = (m["rule_uid"], m["title"])
        rules[key] = min(rules.get(key, m["severity"]), m["severity"], key=SEVERITY_RANK.__getitem__)
        seen.setdefault(key, trigger_values(m.get("values")))
    ranked = sorted(rules.items(), key=lambda kv: (SEVERITY_RANK[kv[1]], kv[0][1]))
    label = lambda key, sev: f"{key[1]}（{sev}" + (f"；觸發值 {seen[key]}" if seen[key] else "") + "）"
    links = "、".join(rule_link(grafana_url, key[0], label(key, sev)) for key, sev in ranked[:max_links])
    more = f" 等 {len(ranked)} 條" if len(ranked) > max_links else ""
    lines = lambda text: [html.escape(" ".join(line.split())) for line in text.splitlines() if line.strip()]
    causes = lines(incident.candidates)   # 因果鏈與別的解釋，每一條後面接它的建議
    proof = lines(incident.evidence_note) + lines(incident.actions_note)
    last = f"{span}｜觸發告警：{links}{more}"
    return {
        "time": int(incident.started_at.timestamp() * 1000),
        "timeEnd": int((end or incident.last_seen_at).timestamp() * 1000),
        "tags": ["aiops", uid_tag(incident.uid), incident.severity, incident.status, *incident.services],
        "text": "<br>".join([line1, line2, *causes, *proof, *([explore_line(list(explore))] if explore else []), last]),
    }


def uid_tag(uid: str) -> str:
    return f"aiops-incident:{uid}"


# ── 各行的寫法（rca 只產生結構化的結果，字怎麼排都在這裡）──

ALTERNATIVE = "[另一種可能] "
GRADE_TEXT = {"direct": "直接證據", "indirect": "間接證據", "inference": "推測"}   # gather.evidence_grade() 的等級的中文寫法。註記上不印（使用者決定，2026-11-29），現在只有評估工具的輸出在用
MAX_FACT_LINES = 5   # LLM 沒有分析時，註記上最多直接列幾行證據（版面的上限，不是判斷門檻）
FACT_CHARS = 120     # 每一行引用的原文最多幾個字
FAILURE_TEXT = {"unreachable": "LLM 目前連不上", "rejected": "LLM 的回答沒有通過檢查"}


def raw_summary(incident: Incident) -> str:
    """不經 LLM 的原始摘要：各系統哪些告警響了（不含推論）。"""
    by_service: dict[str, list[str]] = {}
    for m in sorted(incident.signals.values(), key=lambda m: (m["starts_at"], m["title"], m["service"])):
        titles = by_service.setdefault(m["service"], [])
        if m["title"] not in titles:
            titles.append(m["title"])
    return "；".join(f"{svc}：{'、'.join(titles)}" for svc, titles in by_service.items())


def alerts_fact(incident: Incident) -> str:
    return f"・告警：{raw_summary(incident)}"


def collected_facts(evidence: dict[str, Any]) -> list[str]:
    """LLM 沒有分析的時候直接貼在註記上的幾行證據（「・告警：」那一行之後的）。全部是程式收集到的原文與筆數，沒有推論、沒有排名次：
    錯誤種類（照事故期間的筆數由多到少；「新出現」只是標示，不影響順序）；最後一行是呼叫鏈最底層的失敗點。
    告警那一行不在這裡：它跟著事故現在的成員走，排版時（notes）才產生。"""
    clip = lambda text: " ".join(str(text).split())[:FACT_CHARS]
    lines: list[str] = []
    chain = next((sp for c in evidence.get("call_chains") or [] for sp in c["spans"] if sp.get("origin")), None)
    room = MAX_FACT_LINES - 1 - (1 if chain else 0)   # 告警那一行佔一行
    patterns = sorted(evidence.get("error_patterns") or [], key=lambda r: -r.get("during", 0))   # 筆數一樣的照原本的順序
    for r in patterns[:room]:
        if "during" not in r:
            lines.append(f"・{r['system']}：{clip(r['example'])}")
        else:
            lines.append(f"・{r['system']}{' 新出現' if r['new'] else ''}：{clip(r['example'])}"
                         f"（事故期間 {r['during']} 筆，事故前 {r['before']} 筆）")
    if not patterns:   # 沒有做次數比較（查詢失敗或關掉了）：退而列錯誤日誌的樣本
        for e in (evidence.get("error_logs") or [])[:room]:
            lines.append(f"・{e['system']}：{clip(e['message'])}")
    if chain:
        target = (chain.get("attributes") or {}).get("peer.service")
        path = " → ".join(x for x in (chain.get("called_by") if chain.get("called_by") != chain["service"] else None,
                                      chain["service"], target) if x)
        lines.append(f"・呼叫鏈停在：{path}，{clip(chain.get('error') or chain['span'])}")
    return lines


def failure_line(kind: str, failures: int, retry_seconds: int) -> str:
    """LLM 沒有分析時註記第 2 行的內容：說明原因、什麼時候再試，並交代下面幾行是什麼。"""
    minutes = max(1, round(retry_seconds / 60))
    return (f"[未經分析] {FAILURE_TEXT.get(kind, FAILURE_TEXT['unreachable'])}（連續失敗 {failures} 次，約 {minutes} 分鐘後重試）。"
            f"以下是程式收集到的證據，沒有經過推論：")


def step_text(step: dict[str, Any]) -> str:
    """因果鏈的一步（或一個別的解釋）：「系統：發生了什麼」。依據等級不印在註記上（使用者決定，2026-11-29）：
    還是照判、照排別的解釋、存在事故上、送進事故 API。模型寫的文字不截斷（使用者決定，2026-12-02）。"""
    return f"{step['source']}：{step['reason']}"


def chain_text(steps: list[dict[str, Any]]) -> str:
    """因果鏈與別的解釋寫成註記上的幾行，一條一行：「• 系統：發生了什麼 → 建議：…」。
    鏈照模型給的因果順序（由原因到現象），接著是別的解釋（前面加「[另一種可能] 」，照程式判定的依據等級排）。
    這一步沒有建議就沒有「→ 建議：」。"""
    out = []
    for step in steps:
        body = ("" if step.get("role") != "alternative" else ALTERNATIVE) + step_text(step)
        out.append(f"• {body}" + (f" → 建議：{step['action']}" if step.get("action") else ""))
    return "\n".join(out)


def notes(incident: Incident) -> tuple[str, str]:
    """事故上結構化的分析結果 → 註記上那幾行的文字 (candidates, evidence_note)。只有這裡產生；
    別的地方要用分析的結果就讀結構化的欄位（chain、failure_kind、facts、evidence_brief），不准反過來拆這些文字。
    LLM 失敗時（failure_kind 不是空的）證據的幾行在前：第一行是事故現在的成員有哪些告警響了。"""
    facts = [alerts_fact(incident), *incident.facts] if incident.failure_kind else []
    note = "\n".join(line for line in (*facts, incident.evidence_brief) if line)
    return chain_text(incident.chain), note


# ── 證據概況：手上有什麼、缺什麼與原因（註記上最多補一行：overview_brief；完整版交給 LLM：overview_text）──

# 每一種證據能回答什麼問題。只用在交給 LLM 的完整版：「缺錯誤日誌｜還看不出哪個系統出了什麼錯…」
CAN_ANSWER = {
    "關係邊": "這幾個系統誰影響誰",
    "日誌": "哪個系統出了什麼錯、哪些錯誤是這次才出現的",
    "錯誤日誌": "哪個系統出了什麼錯、哪些錯誤是這次才出現的",
    "機台與批號": "問題集中在哪台機台、哪個批號",
    "呼叫鏈": "失敗的請求實際停在哪個系統（包含沒有告警的相依服務）",
    "指標走勢": "數值是怎麼變壞的（流量、佇列、資源）",
}


def overview(evidence: dict[str, Any], log_fields: Any, error_levels: tuple[str, ...]) -> dict[str, list[Any]]:
    """這次分析手上有什麼、缺什麼、為什麼缺。全部由程式從實際撈到的結果算出來，不經過 LLM。
    回傳四組：have（有的，白話的句子）、missing（缺的：查了但沒有，或沒有宣告）、failed（查詢失敗）、off（還沒接）。
    後三組的每一項是 (名稱, 原因與下一步)；off 的第二段是 config.yaml 要設的鍵。名稱要在 CAN_ANSWER 裡：
    只說「沒有日誌」沒有用，要說少了它哪一種分析做不了、是哪一關沒過（這段時間沒資料、系統名稱對不上、等級對不上）。
    log_fields 是 config 的 logs.fields（src/logs.py 的 LogFields：用到 service 與 level 兩個欄位名稱），error_levels 是 logs.error_levels。"""
    out: dict[str, list[Any]] = {"have": [], "missing": [], "failed": [], "off": []}
    sources = evidence.get("sources") or {}
    systems = {a["system"] for a in evidence["anomalies"]}
    out["have"].append(f"告警 {len(evidence['anomalies'])} 筆")
    related = [e for e in evidence["edges"] if e["upstream"] in systems and e["downstream"] in systems]
    touching = [e for e in evidence["edges"] if e["upstream"] in systems or e["downstream"] in systems]
    further = len(evidence["edges"]) - len(touching)   # 兩跳的（兩端都沒有告警）
    # 「其中 N 條有延遲」只數這一句前面數的那幾條（兩端都在告警的；沒有的話是連到這個系統的），不是全部的邊：
    # 數全部會寫出「關係邊 1 條；其中 2 條有延遲」（壓測找到的，2026-11-29）
    timed = sum(1 for e in (related or touching) if "latency_from" in e)
    extra = "".join([f"，另有隔一個系統的 {further} 條" if further else "", f"；其中 {timed} 條有延遲與基線" if timed else ""])
    if related:
        out["have"].append(f"這些系統之間的關係邊 {len(related)} 條{extra}")
    elif touching:
        out["have"].append(f"連到這個系統的關係邊 {len(touching)} 條（另一端沒有告警）{extra}")
    # 沒有宣告關係邊：不列為「缺」。關係邊是加分的（幫忙把上下游的告警併成一張、提示誰可能影響誰），
    # 沒寫照樣分析；每次都列出來只會讓人以為非寫不可（使用者的決定，2026-11-26）

    logs = sources.get("logs", "off")
    log_source = evidence.get("log_source") or {"name": "日誌", "scope_hint": "檢查日誌有沒有在送進來"}
    if logs == "off":
        out["off"].append(("日誌", "logs.datasource_uid"))
    elif logs == "failed":
        out["failed"].append(("日誌", f"Grafana 的 {log_source['name']} 資料源查不動，原因見服務的 log"))
    elif logs == "empty":
        counts = evidence.get("log_counts")
        if counts is None:
            why = "沒有查到這些系統的錯誤日誌"
        elif counts["all"] == 0:
            why = (f"事故時間窗內（{evidence.get('window_minutes', '?')} 分鐘）一筆日誌都沒有：可能這段時間真的沒有輸出，也可能日誌沒有送進來。"
                   f"要確認的話{log_source['scope_hint']}")
        elif counts["services"] == 0:
            why = (f"這段時間有 {counts['all']} 筆日誌，但沒有一筆的 {log_fields.service} 是這些系統。"
                   f"檢查欄位名稱，以及值是否跟告警的系統名稱完全一樣")
        elif log_fields.level:
            levels = "／".join(dict.fromkeys(v.upper() for v in error_levels))
            why = (f"這些系統有 {counts['services']} 筆日誌，但 {log_fields.level} 沒有一筆是 {levels}。"
                   f"可能真的沒有錯誤，或等級的寫法對不上")
        else:
            why = f"這些系統有 {counts['services']} 筆日誌，但訊息文字裡沒有錯誤字樣。可能真的沒有錯誤"
        seen = [f"{r['system']} 最後一筆錯誤在時間窗之前 {r['minutes_before_window']} 分鐘" if "minutes_before_window" in r
                else f"{r['system']} 之前 {r['none_in_hours']} 小時內也沒有錯誤" for r in evidence.get("last_errors") or []]
        out["missing"].append(("錯誤日誌", why + ("。往回找：" + "；".join(seen) if seen else "")))
        if evidence.get("warnings"):
            out["have"].append(f"警告 {len(evidence['warnings'])} 種")
    else:
        patterns = evidence.get("error_patterns") or []
        counted = [r for r in patterns if "during" in r]
        out["have"].append(f"錯誤日誌 {len(evidence['error_logs'])} 種")
        if counted:
            out["have"].append(f"事故前後的次數比較 {len(counted)} 種錯誤（{sum(r['new'] for r in counted)} 種事故前沒出現過）")
        if evidence.get("warnings"):
            out["have"].append(f"警告 {len(evidence['warnings'])} 種")
        ids = sum(len(counts) for counts in evidence["id_counts"].values())
        if ids:
            out["have"].append(f"機台／批號等識別碼 {ids} 個")
        # 日誌沒有機台、批號欄位：不列為「缺」。IT 服務本來就沒有這些欄位，有就用、沒有就照其他證據分析
        if evidence["timelines"]:
            out["have"].append(f"批號／載具的跨系統時間線 {len(evidence['timelines'])} 條")

    chains = sources.get("call_chains", "off")
    if chains == "ok":
        out["have"].append(f"失敗請求的呼叫鏈 {len(evidence['call_chains'])} 條")
        if evidence.get("trace_logs"):
            out["have"].append(f"呼叫鏈對應的日誌 {sum(len(t['events']) for t in evidence['trace_logs'])} 筆")
    elif chains == "empty":
        out["missing"].append(("呼叫鏈", f"{evidence.get('trace_source', 'Trace 資料源')} 裡沒有這些系統的失敗請求。可能沒有埋點、被取樣掉，或失敗沒有被標成 error"))
    elif chains == "failed":
        out["failed"].append(("呼叫鏈", "Grafana 的 Trace 資料源查不動，原因見服務的 log"))
    else:
        out["off"].append(("呼叫鏈", "traces.datasource_uid"))

    metrics = sources.get("metrics", "off")
    if metrics == "ok":
        out["have"].append(f"指標走勢 {len(evidence['metrics'])} 條")
    elif metrics == "empty":
        out["missing"].append(("指標走勢", "設定的查詢在這段時間都沒有資料。檢查指標上對應系統名稱的標籤"))
    elif metrics == "failed":
        out["failed"].append(("指標走勢", "查詢失敗，原因見服務的 log"))
    else:
        out["off"].append(("指標走勢", "metrics.datasource_uid 與 metrics.queries"))
    return out


def overview_text(groups: dict[str, list[Any]]) -> str:
    """把 overview() 的結果寫成幾行，只交給 LLM（提示詞的第 0 節）；註記上的那一行是 overview_brief。
    重點不是列出證據的名稱，而是「少了它，哪一種分析做不了」：
      已有的證據｜…                                    一行
      缺<名稱>｜還看不出<它能回答的問題>。<原因與下一步>   每項一行
      <名稱>查詢失敗｜還看不出…。<原因>                   每項一行
      沒接<名稱>｜還看不出…。要接就設定 <config.yaml 的鍵>  每項一行"""
    lines = [f"已有的證據｜{'、'.join(groups['have'])}"]
    lines += [f"缺{name}｜還看不出{CAN_ANSWER[name]}。{why}" for name, why in groups["missing"]]
    lines += [f"{name}查詢失敗｜還看不出{CAN_ANSWER[name]}。{why}" for name, why in groups["failed"]]
    lines += [f"沒接{name}｜還看不出{CAN_ANSWER[name]}。要接就設定 {key}" for name, key in groups["off"]]
    return "\n".join(lines)


QUIET_MISSING = ("呼叫鏈", "指標走勢")   # 缺這兩樣不印在註記上


def overview_brief(groups: dict[str, list[Any]]) -> str:
    """註記上的補充說明，最多一行，沒有要說的就沒有這一行。只留值班的人要知道的：日誌或指標查了卻對不上、查詢失敗
    （那代表這次的分析少了依據，要動手處理）。不印的（使用者決定，2026-12-02，現場回饋：像系統在自白）：
    手上有幾筆的計數（沒有明細，又會跟第 1 行的告警數對不起來）、沒有呼叫鏈、指標查了沒有資料（設定的查詢套用到每個系統，
    有的系統本來就沒有那個指標，每次都印是雜訊）、沒接哪些來源。完整版（overview_text）照舊交給 LLM。"""
    parts = [f"缺{name}（{why}）" for name, why in groups["missing"] if name not in QUIET_MISSING]
    parts += [f"{name}查詢失敗（{why}）" for name, why in groups["failed"]]
    return "證據｜" + "；".join(parts) if parts else ""
