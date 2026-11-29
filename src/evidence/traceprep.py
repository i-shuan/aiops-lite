"""呼叫鏈的前處理（純函式）：一條 Trace（Jaeger 的形狀）壓成給 LLM 看的呼叫鏈、找出接續別條 Trace 的那幾段、
讀出這次的呼叫鏈裡誰呼叫誰。要取 Trace 的（senders_of、chain_of）在 collect.py。
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from src.evidence.collect import EvidenceLimits


# 呼叫鏈上保留的 span 屬性：能指出「下一站是誰」或「這一段是佇列」的那幾個。佇列的兩種命名都留
# （新版 messaging.destination.name；舊版 messaging.destination，實測 pika 的自動埋點送的是舊版）。
SPAN_ATTRIBUTES = ("peer.service", "db.system", "server.address", "http.response.status_code", "messaging.system",
                   "messaging.destination.name", "messaging.destination")


# 往外呼叫、而且底下沒有子 span 的這幾種：對方沒有埋點，server.address 就是下一站（OTel 自動埋點預設不帶 peer.service）
CALLING_KINDS = ("client", "producer")

ERROR_TAG_VALUES = ("true", "error", "2")   # Jaeger 的 error 標籤、otel.status_code＝ERROR／2：都表示這個 span 失敗


def _tags(items: Any) -> dict[str, str]:
    """Jaeger 的 tags 陣列（[{key, type, value}]）→ {key: 字串化的值}。"""
    return {str(item.get("key")): str(item.get("value", "")) for item in items or [] if isinstance(item, dict)}


def call_target(attributes: dict[str, Any]) -> str:
    """這一段呼叫的對象：peer.service，沒有就用 server.address（summarize_trace 只在對方沒有埋點的那一段留下 server.address）。"""
    return str(attributes.get("peer.service") or attributes.get("server.address") or "")


def linked_spans(trace: dict[str, Any]) -> list[tuple[str, str]]:
    """這條 Trace 裡，有哪幾段是接續「另一條 Trace」的某一段：[(那條的 trace id, 那一段的 span id)]。
    訊息佇列常這樣接：消費端自己開一條新的 Trace，用連結指回發送的那一段。連結寫明了對方是誰，不用靠時間去猜。"""
    own = str(trace.get("traceID") or "")
    refs = [(str(ref.get("traceID") or ""), str(ref.get("spanID") or "")) for sp in trace.get("spans") or []
            for ref in sp.get("references") or [] if ref.get("refType") == "FOLLOWS_FROM"]
    return list(dict.fromkeys(r for r in refs if r[0] and r[0] != own))


def summarize_trace(trace: dict[str, Any], trace_id: str, limits: EvidenceLimits,
                    linked: dict[tuple[str, str], str] | None = None) -> dict[str, Any] | None:
    """把一條 Trace（Jaeger 格式：spans 帶 processID 與 references，processes 對到服務名稱）壓成給 LLM 看的呼叫鏈。
    失敗的判定：span 的 error 標籤是 true，或 otel.status_code 是 ERROR。錯誤訊息取 otel.status_description（沒有就取
    error.message／exception.message）。origin = 失敗、而且底下沒有其他失敗 span 的那一段（最接近源頭的失敗點）。
    linked 是 {(另一條的 trace id, span id): 那一段的服務名稱}：這條 Trace 的某一段是用連結接續別條 Trace 時，called_by 填那個服務。
    經訊息佇列收到的那一段（span.kind 是 consumer）標 via="messaging"：它跟發送端是非同步的關係。
    server.address 只留在「往外呼叫（client／producer）、底下沒有子 span」的那一段：對方沒有埋點，它就是下一站（資料庫、訊息佇列）。
    其他段的 server.address 不留：server span 上是自己的主機名稱；對方有埋點時下一站已經由父子關係知道，
    而它常是 FQDN 或 IP（跟系統名稱對不上，留著會在關係裡多出一個假的節點）。跟 Tempo 長出虛擬節點的條件一樣。"""
    linked = linked or {}
    processes = trace.get("processes") or {}
    spans = []
    for sp in trace.get("spans") or []:
        tags = _tags(sp.get("tags"))
        parent = next((str(ref.get("spanID")) for ref in sp.get("references") or [] if ref.get("refType") == "CHILD_OF"), None)
        sender = next((linked[key] for ref in sp.get("references") or [] if ref.get("refType") == "FOLLOWS_FROM"
                       for key in [(str(ref.get("traceID") or ""), str(ref.get("spanID") or ""))] if key in linked), None)
        failed = tags.get("error", "").lower() in ERROR_TAG_VALUES or tags.get("otel.status_code", "").lower() in ERROR_TAG_VALUES
        message = tags.get("otel.status_description") or tags.get("error.message") or tags.get("exception.message") or ""
        start = int(sp.get("startTime") or 0)   # 微秒
        spans.append({"id": str(sp.get("spanID")), "parent": parent, "name": str(sp.get("operationName", "")),
                      "service": str((processes.get(sp.get("processID")) or {}).get("serviceName", "")),
                      "start": start, "end": start + int(sp.get("duration") or 0), "failed": failed, "sender": sender,
                      "messaging": tags.get("span.kind") == "consumer", "kind": tags.get("span.kind", ""),
                      "error": message[:limits.max_message_chars],
                      "attrs": {k: v for k, v in tags.items() if k in SPAN_ATTRIBUTES}})
    if not spans:
        return None
    by_id = {sp["id"]: sp for sp in spans}
    has_child = {sp["parent"] for sp in spans if sp["parent"]}
    for sp in spans:
        if "server.address" in sp["attrs"] and (sp["kind"] not in CALLING_KINDS or sp["id"] in has_child):
            del sp["attrs"]["server.address"]
    failed_parents = {sp["parent"] for sp in spans if sp["failed"] and sp["parent"]}
    spans.sort(key=lambda sp: sp["start"])
    t0 = spans[0]["start"]
    # 放不下時留誰（每一級裡照開始時間）：入口 → 源頭的失敗點（origin：失敗、底下沒有別的失敗）→ 其餘失敗的 → 其他。
    # 錯誤一層層往上傳時失敗的 span 可以比上限多；源頭在最底下、開始得最晚，只照時間截會先丟掉它，
    # 依據等級的「直接證據」與 [未經分析] 的「呼叫鏈停在」就都沒了（壓測找到的，2026-11-29）
    rank = lambda sp: 0 if sp["parent"] is None else 1 if sp["failed"] and sp["id"] not in failed_parents else 2 if sp["failed"] else 3
    keep = sorted(sorted(spans, key=rank)[:limits.max_trace_spans], key=lambda sp: sp["start"])   # sorted 是穩定的：同一級維持時間順序
    rows = []
    for sp in keep:
        row = {"service": sp["service"], "span": sp["name"],
               "called_by": by_id[sp["parent"]]["service"] if sp["parent"] in by_id else sp["sender"],
               "offset_ms": (sp["start"] - t0) // 1000, "duration_ms": max(0, sp["end"] - sp["start"]) // 1000,
               "status": "error" if sp["failed"] else "ok"}
        if sp["failed"]:
            row["error"] = sp["error"]
            row["origin"] = sp["id"] not in failed_parents
        if sp["attrs"]:
            row["attributes"] = sp["attrs"]
        if sp["messaging"]:
            row["via"] = "messaging"
        rows.append(row)
    systems = {sp["service"] for sp in spans if sp["service"]} | {call_target(sp["attrs"]) for sp in spans if call_target(sp["attrs"])}
    return {"trace_id": trace_id, "spans": rows, "systems": sorted(systems), "truncated": len(spans) > len(rows)}


def calls_in(evidence: dict[str, Any], *, failed_only: bool = False, messaging_only: bool = False) -> list[tuple[str, str]]:
    """這次的呼叫鏈裡實際出現的「誰呼叫誰」（系統層級，同一個系統內部的呼叫不算）。
    來源只有 Trace：是真的發生過的呼叫，不是從指標或日誌推的。呼叫的對象（call_target：peer.service，沒有就用沒埋點的那一段的
    server.address；常見的是資料庫、訊息佇列）也算。
    failed_only：只留「被呼叫的那一段自己失敗」的呼叫。失敗的 Trace 裡也有成功的呼叫（例如請求失敗了，但順手送出去的訊息有送到），
    判斷要不要合併事故時那種不算。
    messaging_only：只留經訊息佇列的（接收的那一段標了 via="messaging"）：發送的 → 接收的，是非同步的關係。"""
    pairs: list[tuple[str, str]] = []
    for chain in evidence.get("call_chains") or []:
        for span in chain["spans"]:
            if failed_only and span.get("status") != "error":
                continue
            service, caller = span.get("service") or "", span.get("called_by") or ""
            if caller and service and caller != service and (not messaging_only or span.get("via") == "messaging"):
                pairs.append((caller, service))
            target = call_target(span.get("attributes") or {})
            if service and target and target != service and not messaging_only:
                pairs.append((service, target))
    return list(dict.fromkeys(pairs))
