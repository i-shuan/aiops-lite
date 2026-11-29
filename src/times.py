"""時間的解析與格式化（純函式，不依賴任何模組）。

  parse_rfc3339   Grafana、日誌給的 RFC3339 時間：小數秒可能到奈秒（Python 的 fromisoformat 只吃到微秒），Z 結尾
  iso_seconds     給 LLM 與下游看的 UTC 時間，到秒：2026-11-29T03:09:27Z

格式本來就不同的照舊各自寫：資料庫存 isoformat（db.py）、LogsQL 的時間要到微秒（logs.py）。
"""
from __future__ import annotations

import re
from datetime import datetime

_EXTRA_DIGITS = re.compile(r"(\.\d{6})\d+")


def parse_rfc3339(text: str) -> datetime:
    """讀不懂丟 ValueError。沒有時區的照原樣回傳（呼叫的人決定當成什麼時區）。"""
    return datetime.fromisoformat(_EXTRA_DIGITS.sub(r"\1", text.replace("Z", "+00:00")))


def iso_seconds(t: datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")
