"""收集證據：對日誌、Trace、指標的來源發查詢，把查得到的東西整理成一包交給 src/rca.py。Python 不推理。

  collect_evidence   告警、系統關係、錯誤日誌與識別碼統計、關聯時間線、呼叫鏈、指標走勢。任何一包撈不到都不擋，留空並寫進 notes
  _profile_logs      錯誤日誌的前處理：同類去重、各系統最早的錯誤不被擠掉、事故前後各出現幾筆、警告（歸類的純函式在 logprep.py）
  recent_error_traces、chain_of   找失敗的 Trace、壓成呼叫鏈（合併事故時 main.observe 也用這兩個；壓縮的純函式在 traceprep.py）

日誌與 Trace 的來源是傳進來的物件（src/logs.py、src/traces.py），這裡不知道後面是哪一種資料庫。
"""
from __future__ import annotations

import logging
import statistics
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from src import promql
from src.evidence.logprep import (count_ids, dig, earliest_patterns, group_by_pattern, merge_samples, message_of, number_ranges,
                                  pattern_words, patterns_to_compare, stamp, time_of)
from src.evidence.traceprep import linked_spans, summarize_trace
from src.grafana import Grafana, GrafanaError, GrafanaUnreachable
from src.graph import EDGE_COUNTS, EDGE_FIELDS
from src.grouping import Incident
from src.logs import ERROR_LEVELS, MESSAGE_FIELD, TIME_FIELD, WARN_LEVELS, LogFields, LogStore
from src.times import iso_seconds
from src.traces import TraceStore

log = logging.getLogger("aiops_lite.rca")   # 沿用原本的 logger 名稱：現場的 log 篩選條件不用改


TRACE_SEARCH_LIMIT = 20  # 向 Trace 資料庫搜尋時最多要幾條，再從裡面挑最近的 max_traces 條


@dataclass(frozen=True)
class EvidenceLimits:
    """證據要撈多少、給 LLM 看多少（config.yaml 的 logs.*、traces.* 與 llm.*，哪一項對到哪個鍵見 config.FIELDS；都是選填，下面是預設值）。"""
    max_hits: int = 100                  # 錯誤日誌最多撈幾筆（最新的在前）；識別碼的出現次數只統計這幾筆
    window_padding_minutes: int = 10     # 事故時間窗往前多看幾分鐘：錯誤日誌常比告警觸發早出現（規則有 for 的等待時間）
    error_levels: tuple[str, ...] = ERROR_LEVELS     # 日誌等級欄位是這些值才算錯誤日誌
    max_log_samples: int = 20            # 給 LLM 的錯誤日誌樣本筆數
    max_message_chars: int = 300         # 單筆訊息截斷長度
    top_ids: int = 10                    # 每種識別碼只列出現次數前幾名
    timeline_fields: tuple[str, ...] = ("lot_id", "carrier_id")  # 哪些識別碼要串成跨系統的時間線；空的 = 不做
    max_timeline_ids: int = 2            # 最多替幾個關聯碼做時間線（取錯誤日誌裡出現最多次的）
    max_timeline_events: int = 30        # 每條時間線最多幾筆紀錄
    trace_id_field: str = "trace_id"     # 日誌裡記 trace id 的欄位。兩個方向都用：錯誤日誌帶的編號直接取那條 Trace；
                                         # 取到的呼叫鏈也用編號回頭撈同一個請求的日誌（不限等級）。空的 = 兩個方向都不做
    max_traces: int = 3                  # 最多整理幾條錯誤 Trace 的呼叫鏈（只取失敗的）
    max_trace_spans: int = 30            # 每條呼叫鏈最多列幾個 span（失敗的優先）
    baseline_minutes: int = 30           # 「事故前」看多久：同一種錯誤在事故前這段時間出現幾次，用來分辨平常就有的與新出現的
    max_log_patterns: int = 6            # 最多替幾種錯誤比較事故前後的次數；0 = 不比較
    warn_levels: tuple[str, ...] = WARN_LEVELS   # 日誌等級是這些值算警告；空的 = 不撈警告
    max_warn_patterns: int = 5           # 最多給 LLM 看幾種警告；0 = 不撈警告


SERVICE_PLACEHOLDER = "$service"   # 指標查詢裡的這個字會換成系統名稱


@dataclass(frozen=True)
class MetricQuery:
    """一條要在事故時查的指標（config.yaml 的 metrics.queries）。expr 是 PromQL／MetricsQL，裡面的 $service 會換成系統名稱。
    services 有寫就只對這幾個系統查（例如佇列堆積只對 broker 查）；空的 = 事故裡每個系統都查。"""
    name: str
    expr: str
    services: tuple[str, ...] = ()


@dataclass(frozen=True)
class MetricOptions:
    """指標走勢這一包證據（config.yaml 的 metrics.*）。datasource_uid 或 queries 是空的 = 不查。"""
    datasource_uid: str = ""             # Grafana 上指到 VictoriaMetrics 的資料源（Prometheus 型別）的 uid
    queries: tuple[MetricQuery, ...] = ()
    lookback_minutes: int = 60           # 事故開始前往回看多久當基準：太短會把事故前的爬升也算進基準
    step_seconds: int = 60               # 取樣間隔；要不小於指標的抓取間隔，不然每一格都是同一個值
    max_points: int = 12                 # 每條序列給 LLM 看幾個點（整段時間窗平均抽樣）
    max_series: int = 5                  # 一條查詢回很多條序列時（例如每個佇列一條）只留事故期間數值最大的幾條


def _members(incident: Incident) -> list[dict[str, Any]]:
    return sorted(incident.signals.values(), key=lambda m: (m["starts_at"], m["title"], m["service"]))


def relation(edge: dict[str, Any]) -> dict[str, Any]:
    """證據裡的一條系統關係。db.calls_touching 的列（caller 呼叫 callee）轉成 upstream＝被呼叫的、downstream＝呼叫的
    （被呼叫的出問題會影響呼叫它的），並帶上來源、最後看到的時間、這一輪的請求數與失敗數。"""
    # 一般的呼叫：被呼叫的出問題會影響呼叫它的。經訊息佇列的反過來：送訊息的（或佇列）出問題，收的那一端才會受影響
    asynchronous = edge.get("kind") == "messaging"
    out = {"upstream": edge["caller"], "downstream": edge["callee"]} if asynchronous else {"upstream": edge["callee"], "downstream": edge["caller"]}
    out.update({k: edge[k] for k in ("source", "last_seen", "times", *EDGE_COUNTS, "hops", *EDGE_FIELDS)
                if edge.get(k) not in (None, "")})
    return out


def collect_evidence(incident: Incident, edges: list[dict[str, Any]], grafana: Grafana, *, logs: LogStore | None = None,
                     traces: TraceStore | None = None, id_fields: list[str], now: datetime, limits: EvidenceLimits = EvidenceLimits(),
                     metrics: MetricOptions = MetricOptions()) -> dict[str, Any]:
    """組證據：告警、關係邊、錯誤日誌與識別碼統計、關聯時間線、呼叫鏈、指標走勢。全部經 Grafana 的資料源代理。
    logs 是 src/logs.py 的 VictoriaLogs 或 Elasticsearch，traces 是 src/traces.py 的 VictoriaTraces 或 Tempo；None = 沒接。
    這裡不管後面是哪一種：兩種來源回的日誌與 Trace 是同一種形狀。
    任何一包撈不到（沒設資料源、Grafana 回錯）都不擋分析：那一包留空，並在 notes 寫明原因。"""
    iso = iso_seconds
    window = promql.Window.of_incident(incident.started_at, incident.last_seen_at, now, padding_minutes=limits.window_padding_minutes,
                                       baseline_minutes=limits.baseline_minutes)
    start, end = window.start, window.end
    evidence: dict[str, Any] = {
        "anomalies": [{"system": m["service"], "rule": m["title"], "severity": m["severity"],
                       "started": iso(m["starts_at"]), "status": m["status"], "values": m["values"]}
                      for m in _members(incident)],
        "edges": [relation(e) for e in edges],
        "baseline_minutes": limits.baseline_minutes,
        "window_minutes": window.minutes,   # 「事故前」的長度：日誌的次數比較與 service graph 的基線同一段
        "error_logs": [], "id_counts": {f: {} for f in id_fields},
        "timelines": [], "call_chains": [], "metrics": [], "notes": [],
        "error_patterns": [], "warnings": [],
        # 每一包的狀態，給 overview() 用：off 沒接／failed 查詢失敗／empty 查了但沒有／ok 有
        "sources": {"logs": "off", "call_chains": "off", "metrics": "off"},
    }
    trace_ids: list[str] = []
    if logs is not None:
        evidence["log_source"] = {"name": logs.name, "scope_hint": logs.scope_hint}
        trace_ids = _collect_logs(evidence, incident, logs, id_fields, start, end, limits)
    else:
        evidence["notes"].append("沒有設定日誌資料源：沒有日誌證據")
    if traces is not None and limits.max_traces >= 1:
        evidence["trace_source"] = traces.name
        _collect_call_chains(evidence, incident, traces, start, end, limits, trace_ids)
        if logs is not None and limits.trace_id_field and evidence["call_chains"]:
            _collect_trace_logs(evidence, incident, logs, id_fields, start, end, limits)
    if metrics.datasource_uid and metrics.queries:
        _collect_metrics(evidence, incident, grafana, metrics, end)
    evidence["window"] = {"start": iso(start), "end": iso(end)}
    return evidence


def summarize_series(points: list[tuple[datetime, float]], incident_start: datetime, max_points: int) -> dict[str, Any] | None:
    """一條序列壓成：事故前的基準（中位數）、事故期間的最小／最大／最後一個值、相對基準的倍數、平均抽樣的幾個點。
    只做算術，不判斷「算不算異常」：那是 Grafana 規則的事，這裡沒有任何門檻。事故前沒有資料時 baseline 是 None。"""
    if not points:
        return None
    before = [v for t, v in points if t < incident_start]
    during = [(t, v) for t, v in points if t >= incident_start]
    baseline = statistics.median(before) if before else None
    out: dict[str, Any] = {"baseline": None if baseline is None else promql.round4(baseline)}
    if during:
        values = [v for _t, v in during]
        peak_at = max(during, key=lambda tv: tv[1])[0]
        out["during"] = {"min": promql.round4(min(values)), "max": promql.round4(max(values)), "last": promql.round4(values[-1]),
                         "max_at": peak_at.strftime("%H:%M:%SZ")}
        if baseline:   # 基準是 0 或沒有基準就不算倍數（除以零沒有意義）
            out["last_vs_baseline"] = promql.round4(values[-1] / baseline)
            out["max_vs_baseline"] = promql.round4(max(values) / baseline)
    step = max(1, -(-len(points) // max_points))   # 無條件進位的整數除法
    picked = points[::step]
    if picked[-1] != points[-1]:
        picked.append(points[-1])   # 最後一個點一定留：它是「現在」
    out["points"] = [{"t": t.strftime("%H:%M:%S"), "v": promql.round4(v)} for t, v in picked]
    return out


def _collect_metrics(evidence: dict[str, Any], incident: Incident, grafana: Grafana, options: MetricOptions,
                     end: datetime) -> None:
    """指標走勢：對事故裡的每個系統跑設定的每條查詢，時間窗是事故開始前 lookback_minutes 到現在。
    一條查詢自己失敗（語法錯）只記進 notes，其他查詢照跑；查得到但這個系統沒有資料的不列、也不算錯。
    **資料源不通（重試之後還是逾時、連不上、回 502 之類）就整個停**，剩下的不再查：跟日誌、Trace、service graph 一樣第一個不通就放棄。
    不停的話每條查詢 × 每個系統都各等一次逾時（20 個系統、2 條查詢、逾時 30 秒要卡 1 小時），單一的工作執行緒整個卡住。"""
    start = incident.started_at - timedelta(minutes=options.lookback_minutes)
    failed: list[str] = []
    jobs = [(query, service) for query in options.queries for service in incident.services
            if not query.services or service in query.services]
    for done, (query, service) in enumerate(jobs):
        expr = query.expr.replace(SERVICE_PLACEHOLDER, promql.string(service))
        try:
            series = grafana.query_range(options.datasource_uid, expr, start, end, options.step_seconds)
        except GrafanaUnreachable as e:
            log.warning("事故 %s 的指標資料源不通，剩下的 %d 條指標查詢不再試：%s", incident.uid, len(jobs) - done - 1, e)
            failed.append(f"{query.name}（{service}）")
            evidence["notes"].append(f"指標資料源不通（{query.name}／{service} 重試後仍失敗），其餘 {len(jobs) - done - 1} 條指標查詢這一輪沒有再試")
            break
        except GrafanaError as e:
            log.warning("事故 %s 查不到指標「%s」（%s）：%s", incident.uid, query.name, service, e)
            failed.append(f"{query.name}（{service}）")
            continue
        series = [s for s in series if s["points"]]
        # 一條查詢回很多條序列時，留事故期間數值最大的幾條（沒有事故期間的點就看整段）
        peak = lambda s: max((v for t, v in s["points"] if t >= incident.started_at), default=max(v for _t, v in s["points"]))
        kept = sorted(series, key=peak, reverse=True)[:options.max_series]
        for item in kept:
            summary = summarize_series(item["points"], incident.started_at, options.max_points)
            labels = {k: v for k, v in item["labels"].items() if k != "__name__"}
            evidence["metrics"].append({"system": service, "metric": query.name, **({"labels": labels} if labels else {}),
                                        **summary})
        if len(series) > len(kept):
            evidence["notes"].append(f"指標「{query.name}」（{service}）有 {len(series)} 條序列，只列數值最大的 {len(kept)} 條")
    evidence["sources"]["metrics"] = "ok" if evidence["metrics"] else ("failed" if failed else "empty")
    if failed:
        evidence["notes"].append(f"指標查詢失敗：{'、'.join(failed)}")
    elif not evidence["metrics"]:
        evidence["notes"].append("設定的指標查詢在這段時間都沒有資料")


def _entry_of(log_fields: LogFields, id_fields: list[str], limits: EvidenceLimits) -> Any:
    """回傳「一筆日誌 → 給 LLM 看的樣子」的函式：時間、系統、（要的話）等級、截斷的訊息、有值的識別碼。"""
    def entry(d: dict[str, Any], with_level: bool = False) -> dict[str, Any]:
        out = {"time": dig(d, TIME_FIELD), "system": dig(d, log_fields.service)}
        if with_level and log_fields.level:
            out["level"] = dig(d, log_fields.level)
        out["message"] = str(dig(d, MESSAGE_FIELD) or "")[:limits.max_message_chars]
        out.update({f: dig(d, f) for f in id_fields if dig(d, f) not in (None, "")})
        return out
    return entry


def _events(got: dict[str, Any], entry: Any, log_fields: LogFields) -> dict[str, Any]:
    """search_timeline 對一個值撈回來的 {"hits", "total"} → 證據裡的一列：由舊到新的紀錄（帶等級）、出現的系統、有沒有被截掉。
    時間線（批號／載具）與請求的日誌（trace id）都是這個樣子。"""
    return {"events": [entry(d, with_level=True) for d in got["hits"]],
            "systems": sorted({str(dig(d, log_fields.service)) for d in got["hits"] if dig(d, log_fields.service)}),
            "truncated": got["total"] > len(got["hits"])}


def _collect_trace_logs(evidence: dict[str, Any], incident: Incident, store: LogStore, id_fields: list[str],
                        start: datetime, end: datetime, limits: EvidenceLimits) -> None:
    """呼叫鏈 → 日誌：用每條呼叫鏈的 trace id 回頭撈「同一個請求」在各系統留下的日誌，不限等級、不限系統，由舊到新。
    照時間撈的錯誤日誌是「這段時間這些系統的所有錯誤」，不保證跟出事的請求有關；這一包一定有關，而且警告與一般紀錄也帶得出來。
    前提是日誌有記 trace id（limits.trace_id_field），而且寫法跟 Trace 資料庫的編號一樣（小寫十六進位）。
    沒撈到不算缺：多數日誌本來就沒有這個欄位，註記不提。多一次日誌查詢（兩個請求）；失敗只記進 notes。"""
    ids = [chain["trace_id"] for chain in evidence["call_chains"]]
    try:
        lines = store.search_timeline(limits.trace_id_field, ids, start, end, limits.max_timeline_events)
    except GrafanaError as e:
        log.warning("事故 %s 撈不到呼叫鏈對應的日誌：%s", incident.uid, e)
        evidence["notes"].append(f"呼叫鏈對應的日誌撈取失敗：{e}")
        return
    entry = _entry_of(store.fields, id_fields, limits)
    rows = [{"trace_id": trace_id, **_events(got, entry, store.fields)}
            for trace_id in ids for got in [lines.get(trace_id) or {"hits": [], "total": 0}] if got["hits"]]
    if rows:
        evidence["trace_logs"] = rows


LAST_ERROR_LOOKBACK_HOURS = 24   # 時間窗內沒有錯誤的系統，往回找最後一筆錯誤最多找多久。查詢量的上限，未驗證泛化


MAX_LAST_ERROR_SYSTEMS = 5       # 最多替幾個系統找（每個系統一次查詢）。查詢量的上限，未驗證泛化


def _collect_last_errors(evidence: dict[str, Any], incident: Incident, store: LogStore, start: datetime, limits: EvidenceLimits,
                         have_errors: set[str], entry: Any) -> None:
    """事故時間窗內沒有錯誤日誌的系統：往回找它**最後一筆錯誤**是什麼時候、寫了什麼（每個系統一次查詢，只取一筆）。
    「時間窗內查無資料」不等於「沒有送日誌」，也不等於「跟這次無關」：錯誤可能在告警之前就停了（感測器逾時之後才開始偏移）。
    程式不擴大時間窗、不判斷相不相關：只給時間差與原文，由 LLM 與值班人員判斷。往回最多看 LAST_ERROR_LOOKBACK_HOURS 小時；
    這段時間也沒有就照實寫沒有。查詢失敗只記進 notes。"""
    quiet = [s for s in incident.services if s not in have_errors][:MAX_LAST_ERROR_SYSTEMS]
    since = start - timedelta(hours=LAST_ERROR_LOOKBACK_HOURS)
    rows = []
    for system in quiet:
        try:
            latest = store.search_errors([system], since, start, 1, error_levels=limits.error_levels)
        except GrafanaError as e:
            log.warning("事故 %s 找不到 %s 最後一筆錯誤：%s", incident.uid, system, e)
            evidence["notes"].append(f"找不到 {system} 在時間窗之前最後一筆錯誤（查詢失敗）")
            continue
        if latest:
            at = stamp(dig(latest[0], TIME_FIELD))
            rows.append({**entry(latest[0]), "minutes_before_window": max(0, round((start - at).total_seconds() / 60))})
        else:
            rows.append({"system": system, "none_in_hours": LAST_ERROR_LOOKBACK_HOURS})
    if rows:
        evidence["last_errors"] = rows


def _collect_logs(evidence: dict[str, Any], incident: Incident, store: LogStore, id_fields: list[str],
                  start: datetime, end: datetime, limits: EvidenceLimits) -> list[str]:
    """填好日誌相關的幾包證據；回傳錯誤日誌裡看到的 trace id（新的在前、不重複），給呼叫鏈直接取用。
    時間區間內的錯誤與警告**一次查詢一起撈**（最新的在前，最多 max_hits 筆），撈回來再照等級分開。
    沒有等級欄位時不撈警告：只能比對訊息文字裡的字樣，warn 這個詞太常出現，分不出來。"""
    log_fields: LogFields = store.fields
    warn_levels = limits.warn_levels if log_fields.level and limits.max_warn_patterns > 0 else ()
    try:
        rows = store.search_errors(incident.services, start, end, limits.max_hits, error_levels=(*limits.error_levels, *warn_levels))
    except GrafanaError as e:
        log.warning("事故 %s 撈不到日誌證據：%s", incident.uid, e)
        evidence["notes"].append(f"日誌撈取失敗：{e}")
        evidence["sources"]["logs"] = "failed"
        return []
    is_warning = lambda d: bool(warn_levels) and str(dig(d, log_fields.level) or "") in warn_levels
    found = [d for d in rows if not is_warning(d)]
    warnings = [d for d in rows if is_warning(d)]
    evidence["sources"]["logs"] = "ok" if found else "empty"
    if not found:
        # 0 筆有三種完全不同的原因，處理方式也不同：多問一次總數，把它分清楚（只在 0 筆時多這一次查詢）
        try:
            evidence["log_counts"] = store.count_logs(incident.services, start, end)
        except GrafanaError as e:
            log.warning("事故 %s 數不出日誌筆數：%s", incident.uid, e)
    counts = count_ids(found, id_fields)
    evidence["id_counts"] = {f: dict(c.most_common(limits.top_ids)) for f, c in counts.items()}

    entry = _entry_of(log_fields, id_fields, limits)
    evidence["error_logs"] = [entry(d) for d in found[:limits.max_log_samples]]
    # 只有警告、沒有錯誤也照樣歸類與計數：延遲類的事故常常只有警告（慢查詢、重試變多）
    if found or warnings:
        _profile_logs(evidence, incident, store, start, end, limits, found, warnings, entry)
    _collect_last_errors(evidence, incident, store, start, limits, {str(dig(d, log_fields.service) or "") for d in found}, entry)
    if not found:
        evidence["notes"].append("事故時間窗內沒有查到這些系統的錯誤日誌")
    elif not log_fields.level:  # 讓 LLM 知道這批樣本怎麼來的，不要把每一筆都當成錯誤
        evidence["notes"].append("日誌沒有等級欄位：錯誤日誌樣本是依訊息文字裡的等級字樣挑的，可能混入不是錯誤的紀錄")

    _collect_timelines(evidence, incident, store, counts, start, end, limits, entry)
    seen = (str(dig(d, limits.trace_id_field) or "") for d in found) if limits.trace_id_field else ()
    return list(dict.fromkeys(t for t in seen if t))


def _collect_timelines(evidence: dict[str, Any], incident: Incident, store: LogStore, counts: dict[str, Counter],
                       start: datetime, end: datetime, limits: EvidenceLimits, entry: Any) -> None:
    """關聯時間線：錯誤日誌裡出現最多次的批號／載具，回頭把它在各系統的紀錄（不限等級）照時間排出來。
    工廠沒有 trace id，批號與載具編號是天然的關聯碼；它只說明先後，不說明因果。每個欄位一次查詢；失敗只記進 notes。"""
    picks = [(f, value) for f in limits.timeline_fields if f in counts
             for value, _n in counts[f].most_common(limits.max_timeline_ids)]
    picks = sorted(picks, key=lambda fv: -counts[fv[0]][fv[1]])[:limits.max_timeline_ids]
    for field in dict.fromkeys(f for f, _v in picks):
        values = [v for f, v in picks if f == field]
        try:
            lines = store.search_timeline(field, values, start, end, limits.max_timeline_events)
        except GrafanaError as e:
            log.warning("事故 %s 撈不到 %s 的時間線：%s", incident.uid, field, e)
            evidence["notes"].append(f"關聯時間線撈取失敗：{e}")
            continue
        for value in values:
            got = lines.get(value) or {"hits": [], "total": 0}
            if got["hits"]:
                evidence["timelines"].append({"key": field, "id": value, **_events(got, entry, store.fields)})


FIRST_ERRORS_PER_SYSTEM = 3   # 每個系統取最早的幾筆錯誤：保證被別的系統擠掉的錯誤至少有樣本，也用來決定先比較哪一種錯誤


def _profile_logs(evidence: dict[str, Any], incident: Incident, store: LogStore, start: datetime, end: datetime,
                  limits: EvidenceLimits, sample: list[dict[str, Any]], warnings: list[dict[str, Any]], entry: Any) -> None:
    """錯誤日誌的前處理（都是算術與歸類，沒有「算不算異常」的門檻）：
      error_logs      同一種錯誤只留最早的一筆原文，附樣本裡同類的筆數。樣本除了最新的那一批，還加上每個系統最早的幾筆
                      （各系統分開問）：某個系統大量報錯時，別的系統較早、較少的錯誤不會被擠掉
      error_patterns  幾種主要的錯誤在事故期間與事故前各出現幾筆（向日誌資料庫計數）；new = 事故前一筆都沒有
      warnings        這些系統的警告（跟錯誤同一次查詢撈回來的），同樣歸類並比較事故前後
    多兩次日誌查詢（各系統最早的錯誤、計數；沒有錯誤時不問各系統最早的錯誤）。任何一次失敗都只記進 notes，原本的樣本照舊。

    試過但拿掉的（eval 的 16 個案例量不到差別）：把各系統第一筆錯誤的時間排成一張表、
    列出兩個以上系統都提到的識別碼。"""
    service = store.fields.service
    try:
        profile = (store.error_profile(incident.services, start, end, error_levels=limits.error_levels,
                                       first_n=FIRST_ERRORS_PER_SYSTEM) if sample else {"services": {}})
    except GrafanaError as e:
        log.warning("事故 %s 查不到錯誤概況：%s", incident.uid, e)
        evidence["notes"].append("錯誤概況查詢失敗：沒有事故前後的次數比較，樣本也只有最新的那一批")
        profile = {"services": {}}

    # 樣本 = 最新的那一批 + 每個系統最早的幾筆（大量報錯的系統不會把別人擠掉）
    pool = merge_samples([*sample, *(d for first in profile["services"].values() for d in first)], service)
    errors = group_by_pattern(pool, service)   # 已經照各組最早的時間排好
    evidence["error_logs"] = [{**entry(g["first"]), **({"similar_in_sample": g["count"]} if g["count"] > 1 else {})}
                              for g in errors[:limits.max_log_samples]]   # 數字的範圍只放在 error_patterns／warnings，不重複放兩處

    chosen = patterns_to_compare(errors, earliest_patterns(profile["services"], service), limits.max_log_patterns) \
        if profile["services"] else []
    warns = sorted(group_by_pattern(warnings, service), key=lambda g: -g["count"])[:limits.max_warn_patterns]
    jobs = [(g, limits.error_levels) for g in chosen] + [(g, limits.warn_levels) for g in warns]
    countable = [(g, levels, pattern_words(g["pattern"])) for g, levels in jobs]
    before_start = promql.Window(start, end, limits.baseline_minutes).baseline_start   # 跟 service graph 的基線同一段
    try:
        counted = store.count_phrases([(g["system"], words, levels) for g, levels, words in countable if words],
                                      start, end, before_start)
    except GrafanaError as e:
        log.warning("事故 %s 數不出事故前後的次數：%s", incident.uid, e)
        evidence["notes"].append("事故前後的次數比較查詢失敗")
        counted = []
    numbers = iter(counted)
    for g, _levels, words in countable:
        during, before = next(numbers, (0, 0)) if words else (0, 0)
        row = {"system": g["system"], "pattern": g["pattern"], "example": message_of(g["first"])[:limits.max_message_chars],
               "first_seen": time_of(g["first"])}
        if during > 0:   # 比不到（0 筆）就不給次數：寧可沒有，也不要給一個錯的 0
            row.update(during=during, before=before, new=before == 0)
        if spread := number_ranges(g["messages"]):
            row["numbers_in_sample"] = spread
        (evidence["warnings"] if g in warns else evidence["error_patterns"]).append(row)
    if evidence["error_patterns"] or evidence["warnings"]:
        evidence["count_windows"] = {"during_minutes": max(1, round((end - start).total_seconds() / 60)),
                                     "before_minutes": limits.baseline_minutes}


MAX_LINKED_TRACES = 3   # 一條 Trace 最多追幾條它連結到的 Trace（訊息佇列的發送端）。查詢量的上限，未驗證泛化


def senders_of(trace: dict[str, Any], store: TraceStore) -> dict[tuple[str, str], str]:
    """這條 Trace 用連結接續的那幾段，各是哪個服務送的：把對方那條 Trace 取回來看（最多 MAX_LINKED_TRACES 條）。
    取不到（過期、被取樣掉）就沒有，那一段的 called_by 維持空的。"""
    found: dict[tuple[str, str], str] = {}
    wanted = linked_spans(trace)
    for other_id in list(dict.fromkeys(t for t, _s in wanted))[:MAX_LINKED_TRACES]:
        other = store.get_trace(other_id) or {}
        processes = other.get("processes") or {}
        for sp in other.get("spans") or []:
            key = (other_id, str(sp.get("spanID")))
            if key in wanted:
                found[key] = str((processes.get(sp.get("processID")) or {}).get("serviceName", ""))
    return {key: name for key, name in found.items() if name}


def recent_error_traces(store: TraceStore, services: list[str], start: datetime, end: datetime, limit: int) -> list[dict[str, Any]]:
    """這段時間這些系統有失敗的 Trace，離現在最近的在前（搜尋不保證先回最新的：多搜一些，自己排）。"""
    return sorted(store.search_error_traces(services, start, end, limit), key=lambda t: t["start"], reverse=True)


def chain_of(store: TraceStore, trace_id: str, trace: dict[str, Any] | None, limits: EvidenceLimits) -> dict[str, Any] | None:
    """一條 Trace 壓成呼叫鏈（含訊息佇列的發送端）。搜尋結果只有編號的（Tempo）這時才取整條；取不到回 None。"""
    trace = trace or store.get_trace(trace_id)
    return summarize_trace(trace, trace_id, limits, senders_of(trace, store)) if trace else None


def _collect_call_chains(evidence: dict[str, Any], incident: Incident, store: TraceStore, start: datetime, end: datetime,
                         limits: EvidenceLimits, hinted_ids: list[str]) -> None:
    """先用錯誤日誌裡的 trace id 直接取（一定跟這次的錯誤有關，而且不用等它搜尋得到）；不夠才用搜尋補，挑離現在最近的幾條。
    搜尋結果有的已經帶整條 Trace（VictoriaTraces），有的只有編號（Tempo）：只有編號的，要用到時才取。
    只取失敗的 Trace。延遲類的事故（請求沒有失敗、只是慢）看 service graph 的延遲統計（關係邊上的 p95），
    不挑「最慢的幾條」：沒有對照組的單一樣本會把偶發的慢（GC、網路抖動）當成線索。"""
    def add(trace_id: str, trace: dict[str, Any] | None = None) -> None:
        if trace_id and len(evidence["call_chains"]) < limits.max_traces \
                and trace_id not in {c["trace_id"] for c in evidence["call_chains"]}:
            chain = chain_of(store, trace_id, trace, limits)
            if chain:
                evidence["call_chains"].append(chain)

    try:
        for trace_id in hinted_ids[:limits.max_traces * 2]:      # 有些 id 可能被取樣掉、取不回來，多試幾個
            add(trace_id)
        if len(evidence["call_chains"]) < limits.max_traces:
            for item in recent_error_traces(store, incident.services, start, end, max(TRACE_SEARCH_LIMIT, limits.max_traces)):
                add(item["id"], item["trace"])
    except GrafanaError as e:
        log.warning("事故 %s 撈不到呼叫鏈：%s", incident.uid, e)
        evidence["notes"].append(f"呼叫鏈撈取失敗：{e}")
        evidence["sources"]["call_chains"] = "ok" if evidence["call_chains"] else "failed"
        return
    evidence["sources"]["call_chains"] = "ok" if evidence["call_chains"] else "empty"
    if not evidence["call_chains"]:
        evidence["notes"].append("事故時間窗內沒有這些系統的錯誤 Trace（沒有埋點、被取樣掉、或失敗沒有被標成 error）")


MAX_RELATIONS = 20   # 一次最多給 LLM 看幾條系統關係（兩跳內；一跳的優先，同一跳照延遲變成基線的幾倍排）。版面的上限，未驗證泛化
