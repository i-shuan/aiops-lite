"""證據層（src/evidence/、logs.py、traces.py）與 graph.py 的壓測與極端邊界。不呼叫 LLM。

日誌與 Trace 用假的 Grafana（tests/conftest.py 的 FakeGrafana：照 LogsQL 條件真的篩資料，但它是 Python 寫的，篩一萬筆比真的
VictoriaLogs 慢）。這裡的耗時上限只是「不會卡死」的防呆，抓的是數量級（演算法退化成平方、正規式回溯），不是效能數字。
對真的 Grafana＋VictoriaLogs／Elasticsearch 跑同樣的最壞情境，數字記在 README 第 13 節。

壓測找到、2026-11-29 修掉的四個坑（測試留著防它們回來）：
  - 中心節點連了超過 20 條關係時，延遲變最多的那一條進不了給 LLM 的 20 條（資料庫在 SQL 先照「最近看到」截 20 條）
  - 指標資料源整個卡住時，每條查詢 × 每個系統都各自重試到逾時（20 個系統、2 條查詢是 120 個請求）
  - 一條 Trace 失敗的 span 比 max_trace_spans 還多時，最底下的源頭（origin）被截掉
  - 證據概況的「其中 N 條有延遲與基線」比前面的「關係邊 M 條」還多
"""
from __future__ import annotations

import json
import random
import time
from datetime import datetime, timedelta, timezone

import httpx
import pytest

from src import evidence as gather
from src import graph, promql, rca, report
from src.config import Settings
from src.db import Database
from src.evidence import logprep, traceprep
from src.grafana import Grafana
from src.grouping import Alert, converge
from src.logs import ERROR_LEVELS, LogFields, VictoriaLogs
from src.main import relations_for
from src.traces import VictoriaTraces
from tests.conftest import FakeGrafana, log_row, recorded_service_graph

NOW = datetime(2026, 11, 29, 3, 0, tzinfo=timezone.utc)
MINIMAL = Settings.from_dict({"grafana": {"url": "http://g", "token": "t"}, "webhook": {"token": "w"}})
QUIET = ["q1", "q2", "q3", "q4", "q5"]
STORM_SYSTEMS = ["noisy-api", *QUIET] + [f"svc-{i:02d}" for i in range(14)]   # 20 個系統


def elapsed_ms(fn, *args, **kwargs):
    started = time.perf_counter()
    result = fn(*args, **kwargs)
    return result, (time.perf_counter() - started) * 1000


def incident(services, minutes_ago=5):
    alerts = [Alert(f"f{i}", "firing", f"r{i}", f"{s} 告警", s, "P2", NOW - timedelta(minutes=minutes_ago), None, {"A": 1})
              for i, s in enumerate(services)]
    [inc] = converge([], alerts, [], [(services[0], s) for s in services[1:]], now=NOW, close_after_seconds=300)
    return inc


def json_safe(value) -> str:
    """給 LLM 的 JSON 不准有 NaN／Infinity（json.dumps 預設會寫出來，那不是合法的 JSON）。"""
    return json.dumps(value, ensure_ascii=False, allow_nan=False)


# ── 1. graph：大拓撲、循環、星狀 ──

def big_graph() -> list[tuple[str, str]]:
    """200 個節點、1000 條邊：svc-000 是星狀中心（呼叫 149 個）、一個 200 節點的大環、一個三節點的小環，其餘隨機。"""
    rng = random.Random(7)
    nodes = [f"svc-{i:03d}" for i in range(200)]
    pairs = {("svc-000", n) for n in nodes[1:150]} | {(nodes[i], nodes[(i + 1) % 200]) for i in range(200)}
    pairs |= {("svc-010", "svc-011"), ("svc-011", "svc-012"), ("svc-012", "svc-010")}
    while len(pairs) < 1000:
        pairs.add(tuple(rng.sample(nodes, 2)))
    return sorted(pairs)


def live_numbers(pairs, slow=None):
    """這段時間 service graph 上每條邊的數字。slow 那一條延遲變成基線的 100 倍，其餘 1 倍。"""
    out = []
    for caller, callee in pairs:
        ratio = 100.0 if (caller, callee) == slow else 1.0
        out.append({"caller": caller, "callee": callee, "requests": 100, "failed": 0, "kind": "", "p95_ms": 50.0 * ratio,
                    "p95_baseline_ms": 50.0, "p95_ratio": ratio, "latency_from": "server"})
    return out


@pytest.mark.parametrize("center", ["svc-000", "svc-010", "svc-150"])   # 星狀中心、在小環裡、只在大環上
def test_relations_on_a_cyclic_star_graph_are_bounded_unique_and_ordered(db_url, center):
    pairs = big_graph()
    database = Database(db_url)
    database.record_calls(pairs, "service_graph", NOW, 30)
    got, ms = elapsed_ms(relations_for, MINIMAL, database, incident([center]), live_numbers(pairs), NOW)
    keys = [(r["caller"], r["callee"], r["source"]) for r in got]
    assert len(got) <= gather.MAX_RELATIONS and len(keys) == len(set(keys))          # 有上限、沒有重複（環不會讓同一條邊出現兩次）
    assert all(r["hops"] in (1, 2) for r in got) and [r["hops"] for r in got] == sorted(r["hops"] for r in got)   # 一跳的在前
    assert all(center in (r["caller"], r["callee"]) for r in got if r["hops"] == 1)
    assert ms < 2000, ms                                                            # 只有兩次有上限的查詢，不會走遍整張圖


def test_prune_takes_a_thousand_rows_without_duplicates_and_sorts_by_growth():
    pairs = big_graph()
    rows = [{"caller": a, "callee": b, "source": "service_graph", "kind": "", "last_seen": "x", "times": 1} for a, b in pairs]
    live = live_numbers(pairs, slow=pairs[500])
    got, ms = elapsed_ms(graph.prune, rows, rows, live, 20)                          # 同一批列同時當一跳與兩跳：重複的要去掉
    assert len(got) == 20 and len({(r["caller"], r["callee"], r["source"]) for r in got}) == 20
    assert (got[0]["caller"], got[0]["callee"], got[0]["p95_ratio"]) == (*pairs[500], 100.0)   # 同一跳裡延遲變最多的排第一
    assert ms < 500, ms


def test_the_slowest_edge_of_a_hub_reaches_the_llm(db_url):
    pairs = big_graph()
    database = Database(db_url)
    database.record_calls(pairs, "service_graph", NOW, 30)
    slow = ("svc-000", "svc-149")                                                    # 星狀中心最後一條，延遲 100 倍
    got = relations_for(MINIMAL, database, incident(["svc-000"]), live_numbers(pairs, slow=slow), NOW)
    assert (got[0]["caller"], got[0]["callee"]) == slow


# ── 1b. 極端數值 ──

def test_a_new_edge_or_all_zero_numbers_never_divide_by_zero_or_leak_nan():
    window = promql.Window(NOW - timedelta(minutes=10), NOW, 30)
    names = [f"{s}_{side}{suffix}" for s in ("p95", "avg") for side in ("server", "client") for suffix in ("", "_baseline")]
    raw = {"requests_baseline": {}, "failed_baseline": {}, **{n: {} for n in names}}
    key = ("api", "db")
    raw["requests_baseline"][key] = 0.0                                              # 事故前一個請求都沒有
    raw["p95_server"][key], raw["avg_server"][key] = 1.2, 0.8
    new_edge = graph.edge_numbers(key, 50, 3, raw, window)
    assert new_edge["rps_baseline"] == 0.0 and "p95_ratio" not in new_edge and "error_rate_baseline_pct" not in new_edge
    raw["p95_server_baseline"][key] = raw["avg_server_baseline"][key] = 0.0
    zero = graph.edge_numbers(key, 0, 0, raw, window)                                 # 事故期間也是 0
    assert "error_rate_pct" not in zero and "p95_ratio" not in zero and "avg_ratio" not in zero
    no_traffic = graph.edge_numbers(key, 0, 0, {k: {} for k in raw}, window)           # 這條邊這段時間完全沒有數字
    assert no_traffic == {"rps": 0.0}
    for row in (new_edge, zero, no_traffic):
        json_safe(row)


@pytest.mark.parametrize("value", ["NaN", "+Inf", "-Inf"])
def test_nan_and_infinite_values_from_the_metrics_database_are_dropped(value):
    """histogram_quantile 在只有 +Inf 桶有資料時回 +Inf；0／0 回 NaN。這種值一律丟掉，不進證據。"""
    real = recorded_service_graph("window_with_traffic")[0]["response"]
    sample = real["data"]["result"][0]
    poisoned = {**real, "data": {**real["data"], "result": [{**sample, "value": [sample["value"][0], value]}]}}
    g = Grafana("http://g", "t", transport=httpx.MockTransport(lambda r: httpx.Response(200, json=poisoned)), retries=0)
    assert g.query_instant("vm", "x", NOW) == []


def test_latency_queries_that_fail_or_come_back_empty_leave_counts_only():
    """延遲那 10 次查詢全部回 422（或空陣列）：每條邊只剩請求數與失敗數，不擋路。降級的細節另見 tests/test_service_graph_latency.py。"""
    counts = recorded_service_graph("with_latency")[:2]
    bad = recorded_service_graph("bad_query")[0]
    empty = {**counts[0]["response"], "data": {**counts[0]["response"]["data"], "result": []}}
    for reply in ((bad["status"], bad["response"]), (200, empty)):
        queue = [*counts]

        def handler(request, reply=reply):
            if queue:
                first = queue.pop(0)
                return httpx.Response(first["status"], json=first["response"])
            return httpx.Response(reply[0], json=reply[1])
        g = Grafana("http://g", "t", transport=httpx.MockTransport(handler), retries=0)
        edges = graph.service_graph(g, "vm", NOW - timedelta(minutes=10), NOW, baseline_minutes=30)
        assert edges and all(set(e) == {"caller", "callee", "requests", "failed", "kind"} or set(e) - {"caller", "callee", "requests", "failed", "kind"}
                             <= {"rps", "rps_baseline", "error_rate_pct", "error_rate_baseline_pct"} for e in edges)
        assert not any("p95_ms" in e or "latency_from" in e for e in edges)
        json_safe(edges)


# ── 2. 日誌前處理：超長訊息、敵意輸入、一萬筆 ──

HOSTILE = {
    "stack trace 2000 frames": "java.lang.IllegalStateException: pool exhausted\n"
                               + "\n".join(f"\tat com.acme.H{i}.invoke(H{i}.java:{i})" for i in range(2000)),
    "nested json 500": json.dumps({"err": [{"id": f"{i:032x}", "ip": f"10.0.{i % 255}.1", "at": "2026-11-29T03:00:00.123Z"} for i in range(500)]}),
    "hex letters, no digits": "abcdef" * 20000,                                       # _LONG_HEX 的 lookahead 要求帶數字
    "digits and dots": ".".join(["1234567890"] * 10000),
    "star runs": "*." * 50000,
}


@pytest.mark.parametrize("name", HOSTILE)
def test_log_pattern_and_number_ranges_stay_linear_on_hostile_input(name):
    message = HOSTILE[name]
    pattern, ms = elapsed_ms(logprep.log_pattern, message)
    assert ms < 1000, (name, ms)                                                     # 沒有回溯卡死
    _ranges, ms = elapsed_ms(logprep.number_ranges, [message, message])
    assert ms < 1000, (name, ms)
    logprep.pattern_words(pattern)


def test_ten_thousand_messages_are_grouped_and_ranged_quickly():
    rng = random.Random(3)
    messages = [f"timeout after {rng.randint(1, 9000)}ms on 10.0.{i % 255}.{i % 9}:5432 req={i}" for i in range(10_000)]
    ranges, ms = elapsed_ms(logprep.number_ranges, messages)
    assert ranges and ms < 3000, ms
    docs = [{"_time": f"2026-11-29T02:5{i % 10}:{i % 60:02d}Z", "_msg": m, "service.name": f"svc-{i % 6}"} for i, m in enumerate(messages)]
    groups, ms = elapsed_ms(logprep.group_by_pattern, docs, "service.name")
    assert len(groups) == 6 and sum(g["count"] for g in groups) == 10_000 and ms < 3000, ms


def storm_logs() -> list[dict]:
    """10,010 筆：noisy-api 9,000 筆同一種錯誤、5 個低頻服務各 2 筆（最早出現）、另外 1,000 筆長 stack trace／巢狀 JSON／UUID 與 IP。"""
    rng = random.Random(3)
    rows = [log_row(NOW - timedelta(seconds=i % 590), "noisy-api", "ERROR", f"upstream timeout after {rng.randint(100, 9000)}ms req={i}")
            for i in range(9000)]
    for j, q in enumerate(QUIET):
        rows += [log_row(NOW - timedelta(minutes=m, seconds=j), q, "ERROR", f"{q} disk write failed on /data{j}") for m in (9, 8)]
    stack = "java.lang.IllegalStateException: pool exhausted " + " ".join(f"at com.acme.H{i}.run(H{i}.java:{i})" for i in range(300))
    for i in range(1000):
        msg = (stack, json.dumps({"err": {"id": f"{rng.getrandbits(128):032x}", "ip": f"10.1.{i % 255}.9"}}),
               f"retry {i} to 10.2.{i % 255}.{i % 7}:8080 trace {rng.getrandbits(64):016x}")[i % 3]
        rows.append(log_row(NOW - timedelta(seconds=(i * 7) % 590), f"svc-{i % 14:02d}", "WARN" if i % 2 else "ERROR", msg,
                            trace_id=f"{rng.getrandbits(128):032x}"))
    return rows


def storm_evidence(fake: FakeGrafana, edges=(), limits=gather.EvidenceLimits()):
    g = Grafana("http://grafana.test", "t", transport=fake.transport, retries=0)
    return gather.collect_evidence(incident(STORM_SYSTEMS), list(edges), g, logs=VictoriaLogs(g, "vl", LogFields()), traces=None,
                                   id_fields=["eqp_id", "lot_id"], now=NOW, limits=limits)


def test_a_service_flooding_nine_thousand_errors_does_not_push_out_the_quiet_ones():
    fake = FakeGrafana(shift=timedelta(0))
    fake.logs, fake.traces = storm_logs(), {}
    evidence, ms = elapsed_ms(storm_evidence, fake)
    assert set(QUIET) <= {e["system"] for e in evidence["error_logs"]}               # 低頻的 5 個都還在（各系統最早的錯誤另外問）
    noisy = [r for r in evidence["error_patterns"] if r["system"] == "noisy-api"]
    assert len(noisy) == 1                                                           # 9,000 筆歸成一種
    assert len(fake.log_queries) <= 10 and ms < 10_000, (len(fake.log_queries), ms)   # 查詢數固定，不隨日誌量變多


# ── 3. 殘缺與故障 ──

def no_trace_case(fake: FakeGrafana):
    """沒有 Trace：只有 service graph 的延遲邊、錯誤與警告、時間窗之前的錯誤、指標。"""
    fake.traces = {}
    fake.logs = [log_row(NOW - timedelta(minutes=4), "mes-api", "ERROR", "track-in failed: timeout waiting mes-db after 5000ms lot=LOT24A0031",
                         lot_id="LOT24A0031"),
                 log_row(NOW - timedelta(minutes=3), "mes-api", "ERROR", "track-in failed: timeout waiting mes-db after 5100ms lot=LOT24A0044",
                         lot_id="LOT24A0044"),
                 log_row(NOW - timedelta(minutes=3), "mes-api", "WARN", "connection pool usage 95% (190/200)"),
                 log_row(NOW - timedelta(hours=3), "mq-broker", "ERROR", "disk usage 97% on /data, refusing publish")]
    edges = [{"caller": "mes-api", "callee": "mes-db", "source": "service_graph", "kind": "database", "last_seen": "x", "times": 9, "hops": 1,
              "requests": 100, "failed": 4, "rps": 0.55, "rps_baseline": 0.011, "error_rate_pct": 4.0, "error_rate_baseline_pct": 0.0,
              "p95_ms": 3111.0, "p95_baseline_ms": 95.0, "p95_ratio": 32.75, "avg_ms": 2000.0, "avg_baseline_ms": 12.55, "avg_ratio": 159.3,
              "latency_from": "server"},
             {"caller": "web-portal", "callee": "mes-api", "source": "service_graph", "kind": "", "last_seen": "x", "times": 9, "hops": 1,
              "requests": 20, "failed": 4, "rps": 0.11, "rps_baseline": 0.011, "error_rate_pct": 20.0, "p95_ms": 5200.0,
              "p95_baseline_ms": 120.0, "p95_ratio": 43.3, "latency_from": "server"}]
    metrics = gather.MetricOptions(datasource_uid="vm", queries=(gather.MetricQuery("messages_ready", 'rabbitmq_queue_messages_ready{service="$service"}'),))
    return incident(["mes-api", "mq-broker", "web-portal"]), edges, metrics


def test_without_any_trace_the_other_packs_still_make_a_complete_evidence_set():
    fake = FakeGrafana(shift=timedelta(0))
    inc, edges, metrics = no_trace_case(fake)
    g = Grafana("http://grafana.test", "t", transport=fake.transport, retries=0)
    ev = gather.collect_evidence(inc, edges, g, logs=VictoriaLogs(g, "vl", LogFields()), traces=None, id_fields=["lot_id"], now=NOW, metrics=metrics)
    assert ev["sources"] == {"logs": "ok", "call_chains": "off", "metrics": "ok"} and ev["call_chains"] == []
    assert [e.get("p95_ratio") for e in ev["edges"]] == [32.75, 43.3]                # 延遲邊原樣進證據
    assert ev["error_patterns"][0]["new"] and ev["warnings"] and ev["timelines"]
    assert any(r.get("minutes_before_window") for r in ev["last_errors"])              # mq-broker 三小時前的錯誤找得到
    assert ev["metrics"] and ev["metrics"][0]["system"] == "mq-broker"
    groups = report.overview(ev, LogFields(), ERROR_LEVELS)
    assert groups["failed"] == [] and [name for name, _key in groups["off"]] == ["呼叫鏈"]
    json_safe(ev)
    assert "【2. 系統上下游關係" in rca.build_prompt(ev, report.overview_text(groups))


def test_logs_timing_out_and_traces_failing_while_the_service_graph_works_is_reported_exactly():
    fake = FakeGrafana(shift=timedelta(0))
    inc, edges, _metrics = no_trace_case(fake)

    def broken(request):
        if "/select/logsql/" in request.url.path:
            raise httpx.ReadTimeout("timed out")
        if "/api/traces" in request.url.path:
            return httpx.Response(500, text="internal error")
        return fake.handle(request)
    g = Grafana("http://grafana.test", "t", transport=httpx.MockTransport(broken), retries=2, retry_backoff_seconds=0.0)
    ev = gather.collect_evidence(inc, edges, g, logs=VictoriaLogs(g, "vl", LogFields()), traces=VictoriaTraces(g, "vt"), id_fields=[], now=NOW)
    assert ev["sources"] == {"logs": "failed", "call_chains": "failed", "metrics": "off"} and len(ev["edges"]) == 2
    groups = report.overview(ev, LogFields(), ERROR_LEVELS)
    assert [name for name, _why in groups["failed"]] == ["日誌", "呼叫鏈"] and groups["missing"] == []
    assert any("關係邊" in line for line in groups["have"])
    assert "日誌查詢失敗" in report.overview_brief(groups) and "呼叫鏈查詢失敗" in report.overview_brief(groups)


def test_a_hanging_metrics_datasource_is_given_up_after_the_first_failure():
    fake = FakeGrafana(shift=timedelta(0))
    attempts = []

    def hanging(request):
        if "/api/v1/query_range" in request.url.path:
            attempts.append(1)
            raise httpx.ReadTimeout("timed out")
        return fake.handle(request)
    g = Grafana("http://grafana.test", "t", transport=httpx.MockTransport(hanging), retries=2, retry_backoff_seconds=0.0)
    metrics = gather.MetricOptions(datasource_uid="vm", queries=(gather.MetricQuery("a", 'x{service="$service"}'),
                                                                 gather.MetricQuery("b", 'y{service="$service"}')))
    ev = gather.collect_evidence(incident(STORM_SYSTEMS), [], g, id_fields=[], now=NOW, metrics=metrics)
    assert ev["sources"]["metrics"] == "failed" and any("其餘 39 條指標查詢這一輪沒有再試" in note for note in ev["notes"])
    assert [name for name, _why in report.overview(ev, LogFields(), ERROR_LEVELS)["failed"]] == ["指標走勢"]
    assert len(attempts) == 3      # 一條查詢重試 3 次就停。修之前是 120 次（2 條查詢 × 20 個系統 × 3 次）：逾時 30 秒時一張事故卡 1 小時


def big_trace(spans: int) -> dict:
    processes = {f"p{i}": {"serviceName": f"svc-{i:02d}"} for i in range(20)}
    items = []
    for i in range(spans):
        tags = [{"key": "error", "value": "true"}, {"key": "otel.status_description", "value": "x" * 2000}] if i % 50 == 49 else []
        refs = [{"refType": "CHILD_OF", "spanID": f"{(i - 1) // 2:016x}", "traceID": "t"}] if i else []
        items.append({"traceID": "t", "spanID": f"{i:016x}", "operationName": f"op{i}", "processID": f"p{i % 20}", "startTime": 1000 + i,
                      "duration": 10, "references": refs, "tags": tags})
    return {"traceID": "t", "spans": items, "processes": processes}


@pytest.mark.parametrize("spans", [500, 5000])
def test_a_huge_trace_is_cut_to_the_span_limit_with_short_errors(spans):
    limits = gather.EvidenceLimits()
    chain, ms = elapsed_ms(traceprep.summarize_trace, big_trace(spans), "t", limits)
    assert len(chain["spans"]) == limits.max_trace_spans and chain["truncated"]
    assert all(len(s.get("error", "")) <= limits.max_message_chars for s in chain["spans"])
    # 入口與失敗的優先留：入口一段，其餘是失敗的（失敗的比上限多時照開始時間取前面的）
    assert sum(1 for s in chain["spans"] if s["status"] == "error") == min(spans // 50, limits.max_trace_spans - 1)
    assert any(s.get("origin") for s in chain["spans"])                               # 源頭的失敗點沒有被截掉
    assert len(json_safe(chain)) < 20_000 and ms < 2000, ms


# ── 4. 最壞情境：20 個系統、一萬筆日誌、1000 條關係 ──

def test_the_worst_case_storm_fits_in_seconds_and_a_bounded_prompt(db_url):
    pairs = [("noisy-api", f"dep-{i:03d}") for i in range(150)] + [(f"svc-{i % 14:02d}", f"dep-{i:03d}") for i in range(850)]
    database = Database(db_url)
    database.record_calls(pairs, "service_graph", NOW, 30)
    fake = FakeGrafana(shift=timedelta(0))
    fake.logs, fake.traces = storm_logs(), {}
    inc = incident(STORM_SYSTEMS)
    started = time.perf_counter()
    edges = relations_for(MINIMAL, database, inc, live_numbers(pairs), NOW)
    g = Grafana("http://grafana.test", "t", transport=fake.transport, retries=0)
    ev = gather.collect_evidence(inc, edges, g, logs=VictoriaLogs(g, "vl", LogFields()), traces=None, id_fields=["eqp_id", "lot_id"], now=NOW)
    prompt = rca.build_prompt(ev, report.overview_text(report.overview(ev, LogFields(), ERROR_LEVELS)))
    ms = (time.perf_counter() - started) * 1000
    limits = gather.EvidenceLimits()
    assert len(ev["edges"]) <= gather.MAX_RELATIONS and len(ev["error_logs"]) <= limits.max_log_samples
    assert len(ev["error_patterns"]) <= limits.max_log_patterns and len(ev["warnings"]) <= limits.max_warn_patterns
    assert all(len(e["message"]) <= limits.max_message_chars for e in ev["error_logs"])
    assert all(len(r["example"]) <= limits.max_message_chars for r in ev["error_patterns"] + ev["warnings"])
    assert len(prompt) < 40_000, len(prompt)                                         # 實測約 1.7 萬字元（約 5 千 token）
    json_safe(ev)
    assert ms < 15_000, ms                                                           # 假的 Grafana 篩一萬筆的時間也算在裡面


def test_the_overview_never_says_more_edges_have_latency_than_it_just_counted():
    fake = FakeGrafana(shift=timedelta(0))
    inc, edges, _metrics = no_trace_case(fake)                                       # 兩條都有延遲；兩端都在告警的只有 web-portal → mes-api
    g = Grafana("http://grafana.test", "t", transport=fake.transport, retries=0)
    ev = gather.collect_evidence(inc, edges, g, logs=VictoriaLogs(g, "vl", LogFields()), traces=None, id_fields=[], now=NOW)
    line = next(h for h in report.overview(ev, LogFields(), ERROR_LEVELS)["have"] if "關係邊" in h)
    counted = int(line.split("關係邊 ")[1].split(" 條")[0])
    timed = int(line.split("其中 ")[1].split(" 條")[0])
    assert timed <= counted, line


def test_the_deepest_failure_survives_when_a_failure_propagates_through_many_spans():
    """60 層的呼叫，每一層都標成失敗（錯誤一路往上傳），只有最底下那一段是源頭。"""
    spans = [{"traceID": "t", "spanID": f"{i:016x}", "operationName": f"op{i}", "processID": "p0", "startTime": 1000 + i, "duration": 10,
              "references": [{"refType": "CHILD_OF", "spanID": f"{i - 1:016x}", "traceID": "t"}] if i else [],
              "tags": [{"key": "error", "value": "true"}]} for i in range(60)]
    chain = traceprep.summarize_trace({"traceID": "t", "spans": spans, "processes": {"p0": {"serviceName": "a"}}}, "t", gather.EvidenceLimits())
    assert [s["span"] for s in chain["spans"] if s.get("origin")] == ["op59"]          # 最底下那一段
    assert chain["spans"][0]["span"] == "op0" and len(chain["spans"]) == gather.EvidenceLimits().max_trace_spans   # 入口也在，總數照上限
