"""日誌的前處理（純函式）：讀欄位、時間排序用的時間、把訊息變成樣板、同類樣本裡數字的範圍、能拿去計數的詞。
只做歸類與計數，沒有任何「算不算異常」的門檻。給 LLM 看的範例永遠是原文。
"""
from __future__ import annotations

import re
from collections import Counter
from datetime import datetime, timezone
from typing import Any

from src.logs import MESSAGE_FIELD, TIME_FIELD
from src.times import parse_rfc3339


def dig(doc: dict[str, Any], path: str) -> Any:
    """讀 'service.name' 這種欄位：日誌是帶點的扁平鍵（src/logs.py 保證）；巢狀物件也讀得到。"""
    if path in doc:
        return doc[path]
    cur: Any = doc
    for part in path.split("."):
        if not isinstance(cur, dict) or part not in cur:
            return None
        cur = cur[part]
    return cur


def stamp(raw: Any) -> datetime:
    """日誌的 _time（RFC3339，小數位數不固定）轉成時間，給排序用。字串直接比會排錯：
    "…:40.5Z" 會排在 "…:40Z" 前面。讀不懂的當成最早。"""
    try:
        parsed = parse_rfc3339(str(raw or ""))
    except ValueError:
        return datetime.min.replace(tzinfo=timezone.utc)
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


_UUID = re.compile(r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b")


_LONG_HEX = re.compile(r"\b(?=[0-9a-fA-F]*\d)[0-9a-fA-F]{8,}\b")   # 至少帶一個數字的長十六進位字串（雜湊、位址）


_DIGITS = re.compile(r"\d+")


_STAR_RUN = re.compile(r"\*(?:[.:/\-_,]?\*)+")                      # *.*.*.*:* 這種連續的星號合成一個


def log_pattern(message: str) -> str:
    """把訊息裡會變的部分（UUID、長十六進位字串、數字）換成 *，同一種錯誤就會得到同一個樣板。
    只用來歸類與計數；給 LLM 看的範例永遠是原文（機台、批號常常只寫在訊息裡，不能被洗掉）。"""
    text = _DIGITS.sub("*", _LONG_HEX.sub("*", _UUID.sub("*", message)))
    return _STAR_RUN.sub("*", " ".join(text.split()))


_NUMBER = re.compile(r"(?<![A-Za-z0-9_\-.])\d+(?:\.\d+)?")   # 獨立的數字：前面不是字母、數字、底線、連字號、點（機台與批號裡的數字不算）


# 訊息文字裡的日期與時刻（沒拆欄位的日誌，時間戳就寫在訊息開頭）：每一筆都不同，不是要看的數字
_CLOCK = re.compile(r"\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2}(?:[.,]\d+)?)?)?(?:Z|[+-]\d{2}:?\d{2})?|\b\d{1,2}:\d{2}(?::\d{2}(?:[.,]\d+)?)?\b")


MAX_NUMBER_RANGES = 5   # 一種錯誤最多列幾個會變的數字。版面的上限，未驗證泛化


def number_ranges(messages: list[str]) -> list[dict[str, Any]]:
    """同一種錯誤的幾筆樣本裡，會變的數字各自的範圍：[{"in_example": 範例（最早那一筆）裡寫的, "min", "max"}]。
    去重只留最早一筆的原文，它裡面的數字只是那一筆剛好的值（實測模型照著「active sessions 0」下建議）；這裡補上同類樣本的範圍。
    只是算術：不判斷哪個值算高。只看獨立的數字（機台、批號、主機名稱裡的不算）；每筆的數字個數要一樣才對得起來，
    不一樣就不給。訊息文字裡的日期與時刻先拿掉。只有一筆、或數字都沒變：空的。
    分不出流水號與量測值：「request 0～13」這種也會列出來。範圍來自撈回來的樣本（最多 logs.max_hits 筆），不是全部的日誌。"""
    found = [_NUMBER.findall(_CLOCK.sub(" ", _LONG_HEX.sub(" ", _UUID.sub(" ", m)))) for m in messages]
    if len(found) < 2 or len({len(row) for row in found}) != 1:
        return []
    out = []
    for position in range(len(found[0])):
        values = [float(row[position]) for row in found]
        if min(values) != max(values):
            show = lambda v: int(v) if v == int(v) else v
            out.append({"in_example": found[0][position], "min": show(min(values)), "max": show(max(values))})
    return out[:MAX_NUMBER_RANGES]


def pattern_words(pattern: str) -> list[str] | None:
    """把樣板變成可以拿去數筆數的條件：固定不變的詞，照原本的順序（LogsQL 的 seq：這些詞照順序出現，中間可以隔別的字）。
    帶 * 的詞整個丟掉（「attempt=*」「v*」「*ms」在原文裡是完整的一個詞，留半個反而比不到）；詞兩端的標點去掉。
    固定的詞少於兩個就不數（回 None）：只有一個詞會把不相干的訊息都算進來。
    這是近似：別種錯誤剛好有同樣的詞、順序也一樣時會被算在一起。"""
    kept = [re.sub(r"^\W+|\W+$", "", token) for token in pattern.split() if "*" not in token]
    kept = [word for word in kept if word]
    return kept if len(kept) >= 2 else None


# ── 樣本的歸併、歸類、挑選（_profile_logs 用）──

def time_of(doc: dict[str, Any]) -> str:
    return str(dig(doc, TIME_FIELD) or "")


def message_of(doc: dict[str, Any]) -> str:
    return str(dig(doc, MESSAGE_FIELD) or "")


def system_of(doc: dict[str, Any], service_field: str) -> str:
    return str(dig(doc, service_field) or "")


def count_ids(docs: list[dict[str, Any]], id_fields: list[str]) -> dict[str, Counter]:
    """每種識別碼（機台、批號…）在這些日誌裡各出現幾次。空值不算。"""
    counts: dict[str, Counter] = {f: Counter() for f in id_fields}
    for doc in docs:
        for f in id_fields:
            value = dig(doc, f)
            if value not in (None, ""):
                counts[f][str(value)] += 1
    return counts


def merge_samples(docs: list[dict[str, Any]], service_field: str) -> list[dict[str, Any]]:
    """幾批樣本合在一起，同一筆（時間、系統、訊息都一樣）只留一次，順序照原本的。"""
    pool, seen = [], set()
    for doc in docs:
        key = (time_of(doc), system_of(doc, service_field), message_of(doc))
        if key not in seen:
            seen.add(key)
            pool.append(doc)
    return pool


def group_by_pattern(docs: list[dict[str, Any]], service_field: str) -> list[dict[str, Any]]:
    """同一個系統、同一個樣板的歸成一組：[{"system", "pattern", "count", "first"（最早的那一筆）, "messages"}]，
    組的順序照各組最早的時間。"""
    groups: dict[tuple[str, str], dict[str, Any]] = {}
    for doc in sorted(docs, key=lambda d: stamp(time_of(d))):
        item = groups.setdefault((system_of(doc, service_field), log_pattern(message_of(doc))), {"count": 0, "first": doc, "messages": []})
        item["count"] += 1
        item["messages"].append(message_of(doc))
    return [{"system": system, "pattern": pattern, **item} for (system, pattern), item in groups.items()]


def earliest_patterns(firsts: dict[str, list[dict[str, Any]]], service_field: str) -> dict[str, str]:
    """{系統: 它最早的那一筆錯誤的樣板}。firsts 是 error_profile 回的「每個系統最早的幾筆」。"""
    return {system_of(first[0], service_field): log_pattern(message_of(first[0])) for first in firsts.values() if first}


def patterns_to_compare(errors: list[dict[str, Any]], earliest: dict[str, str], limit: int) -> list[dict[str, Any]]:
    """要比較事故前後次數的錯誤：每個系統最早出現的那一種先選，其餘照樣本裡的筆數由多到少補滿，最多 limit 種。"""
    chosen = [g for g in errors if earliest.get(g["system"]) == g["pattern"]]
    chosen += sorted((g for g in errors if g not in chosen), key=lambda g: -g["count"])
    return chosen[:limit]
