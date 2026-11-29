"""依據等級的判定（純函式）：指向一個系統的證據有多直接。由程式照證據判定，不是模型自評。"""
from __future__ import annotations

import json
from typing import Any

from src import graph
from src.evidence.traceprep import call_target


# ── 依據等級 ──

DIRECT_EVIDENCE = ("error_logs", "error_patterns", "warnings", "timelines", "call_chains", "trace_logs", "metrics")


# 依據等級：由程式照證據判定，不是模型自評（模型自評的分數同一份證據會飄：實測同一題給過 75、38、35）。
# 講的是「指向這個系統的證據有多直接」，不是機率，也不保證推理對。規則是這個專案自己定的，只在人造案例上跑過，未驗證泛化。
GRADES = ("direct", "indirect", "inference")


def evidence_grade(name: str, evidence: dict[str, Any]) -> str:
    """指向這個系統的證據有多直接（純函式，同一份證據永遠得到同一個等級）：
      direct     它自己有事故前沒出現過的錯誤（new=true）；或呼叫鏈的失敗點（origin）停在它（或那一段呼叫的對象是它：peer.service，沒有就是 server.address）；
                 或別的系統的錯誤日誌原樣指名它
      indirect   名稱出現在日誌、警告、時間線、呼叫鏈、請求的日誌、指標裡（DIRECT_EVIDENCE），但不符合上面任何一條：
                 只有警告、平常就有或數不出次數的錯誤、指標變化、呼叫鏈裡不是失敗點的那幾段
      inference  只出現在告警與關係邊裡
    評的是證據，不是推理：兩個系統互相指名對方時兩邊都是 direct，誰先誰後程式分不出來。"""
    key = name.strip().lower()
    if any(str(r.get("system", "")).lower() == key and r.get("new") is True for r in evidence.get("error_patterns") or []):
        return "direct"
    for chain in evidence.get("call_chains") or []:
        for span in chain.get("spans") or []:
            if span.get("origin") and key in (str(span.get("service", "")).lower(),
                                              call_target(span.get("attributes") or {}).lower()):
                return "direct"
    said = [{"system": r.get("system"), "message": r.get("message") or r.get("example")}
            for r in [*(evidence.get("error_logs") or []), *(evidence.get("error_patterns") or [])]
            if str(r.get("system", "")).lower() != key]   # 自己的日誌提到自己不算被指名
    if graph.mentions(said, {name.strip()}):
        return "direct"
    visible = json.dumps({k: [{f: v for f, v in row.items() if f != "pattern"} if isinstance(row, dict) else row
                              for row in evidence.get(k) or []] for k in DIRECT_EVIDENCE}, ensure_ascii=False).lower()
    return "indirect" if key in visible else "inference"
