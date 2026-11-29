"""eval/ 的防呆測試：不打真的 LLM、不連真的資料庫，只確認評估工具跟著 src/ 一起動得了。

為什麼要有：eval/ 不會被服務載入，原本也沒有任何測試執行它。2026-11-29 的重構把 overview 從 evidence 搬到 report，
tests/ 都改了，eval/run.py 卻漏改，`python -m eval.run` 一跑就 AttributeError，410 個測試沒有一個抓到。
這裡不量準確率（那要真的 LLM，見 README 第 12 節），只量「評估工具還接得上現在的 src/」：
  1. eval/ 裡寫到的 src 名稱都還存在
  2. 每一個案例都能收斂成一張事故、組出證據與提示詞（日誌來源是假的 Grafana，沒有任何日誌）
  3. 計分讀得懂現行格式的回答（LLM 由 transport 注入）
  4. 命令列參數照舊組得起來
"""
from __future__ import annotations

import ast
import json
import pathlib
from datetime import datetime, timezone

import httpx
import pytest

from eval import run as evalrun
from eval.scenarios import HELD_OUT, SCENARIOS
from src import evidence as gather
from src import grouping, rca, report
from src.config import Settings
from src.grafana import Grafana
from src.logs import VictoriaLogs

EVAL = pathlib.Path(__file__).resolve().parents[1] / "eval"
NOW = datetime(2026, 11, 29, 3, 0, tzinfo=timezone.utc)
SETTINGS = Settings(grafana_url="http://grafana.test", grafana_token="t", webhook_token="unused")
MODULES = {"gather": gather, "rca": rca, "report": report, "grouping": grouping}


def test_every_src_name_that_eval_uses_still_exists():
    """eval/*.py 裡寫的 gather.x、rca.x、report.x、grouping.x 都要找得到（就是這種漏改讓 eval 壞掉的）。"""
    missing = []
    for path in sorted(EVAL.glob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id in MODULES:
                if not hasattr(MODULES[node.value.id], node.attr):
                    missing.append(f"{path.name}:{node.lineno} {node.value.id}.{node.attr}")
    assert missing == []


@pytest.mark.parametrize("scenario", SCENARIOS + HELD_OUT, ids=lambda s: s["name"])
def test_every_scenario_still_builds_evidence_and_a_prompt(fake, scenario):
    grafana = Grafana("http://grafana.test", "t", transport=fake.transport, retries=0)
    fields = evalrun.UNPARSED_FIELDS if scenario.get("unparsed") else SETTINGS.log_fields
    store = VictoriaLogs(grafana, "vl-uid", fields, '{dataset="smoke"}')
    evidence, overview = evalrun.build_evidence(scenario, grafana, store, NOW, SETTINGS)   # 收斂不成一張事故會丟 AssertionError
    assert sorted({a["system"] for a in evidence["anomalies"]}) == sorted({service for service, *_ in scenario["alerts"]})
    assert len(evidence["edges"]) == len(scenario["edges"])                               # 案例的關係都轉得進證據
    assert overview.startswith("已有的證據｜")
    assert "【1. 本次收斂的告警" in rca.build_prompt(evidence, overview)


def answering(content: dict) -> httpx.MockTransport:
    return httpx.MockTransport(lambda request: httpx.Response(200, json={"choices": [{"message": {"content": json.dumps(content, ensure_ascii=False)}}]}))


def test_scoring_reads_an_answer_in_the_current_format(fake):
    scenario = next(s for s in SCENARIOS if isinstance(s["source"], str) and s["source"])
    grafana = Grafana("http://grafana.test", "t", transport=fake.transport, retries=0)
    store = VictoriaLogs(grafana, "vl-uid", SETTINGS.log_fields, '{dataset="smoke"}')
    evidence, overview = evalrun.build_evidence(scenario, grafana, store, NOW, SETTINGS)
    llm = {"url": "http://llm.test/v1", "key": "k", "model": "m"}
    word = (scenario["any"] or [""])[0]
    right = {"summary": f"{scenario['source']} {word}", "systems": [], "ids": [],
             "chain": [{"system": scenario["source"], "kind": "inference", "what": word}], "alternatives": []}
    got = evalrun.ask(evidence, overview, scenario, llm, transport=answering(right))
    assert got["ok"] and got["root"] and got["count"] == 1, got
    wrong = {**right, "chain": [{"system": scenario["alerts"][0][0], "kind": "inference", "what": "x"}], "summary": "x"}
    if scenario["alerts"][0][0] != scenario["source"]:
        assert not evalrun.ask(evidence, overview, scenario, llm, transport=answering(wrong))["ok"]
    invented = {**right, "chain": [{"system": "no-such-system", "kind": "evidence", "what": "x"}]}
    failed = evalrun.ask(evidence, overview, scenario, llm, transport=answering(invented))
    assert not failed["ok"] and "no-such-system" in failed["why"]                          # 幻覺檢查擋下也算沒答對


def test_the_command_line_options_still_parse():
    args = evalrun.build_parser().parse_args(["--set", "heldout", "--backend", "elasticsearch", "--runs", "2", "--only", "h07"])
    assert (args.set, args.backend, args.runs, args.only) == ("heldout", "elasticsearch", 2, "h07")
    assert evalrun.build_parser().parse_args([]).set == "tuning"
