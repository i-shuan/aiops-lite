"""註記上「快速檢視｜Logs｜Metrics｜Traces」的連結：網址全部由程式照設定與事故的時間窗組（不經 LLM、不打任何 API）。
這裡把網址解回來，檢查資料源、查詢與時間窗。Explore 實際打得開、查詢有帶進去，是對 Grafana 13.0.7 開過的（README 第 13 節）。"""
from __future__ import annotations

import html
import json
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qs, urlsplit

from src import report
from src.config import Settings
from src.grafana import Grafana, explore_url
from src.grouping import Alert, converge
from src.main import explore_links

NOW = datetime(2026, 11, 29, 3, 0, tzinfo=timezone.utc)
BASE = {"grafana": {"url": "https://grafana.corp/", "token": "t"}, "webhook": {"token": "w"}}


def settings(**sections) -> Settings:
    return Settings.from_dict({**BASE, **sections})


def incident(*services, closed=False):
    alerts = [Alert(f"f{i}", "firing", f"r{i}", "t", s, "P2", NOW - timedelta(minutes=5), None, {}) for i, s in enumerate(services)]
    [inc] = converge([], alerts, [], [(services[0], s) for s in services[1:]], now=NOW, close_after_seconds=300)
    if closed:
        inc.status, inc.ended_at = "closed", NOW + timedelta(minutes=7)
    return inc


def pane(url: str) -> dict:
    parts = urlsplit(url)
    assert (parts.scheme, parts.netloc, parts.path) == ("https", "grafana.corp", "/explore")
    query = parse_qs(parts.query)
    assert query["schemaVersion"] == ["1"]
    return json.loads(query["panes"][0])["a"]


def links(s: Settings, inc) -> dict[str, dict]:
    return {name: pane(url) for name, url in explore_links(s, Grafana(s.grafana_url, "t"), inc)}


def test_only_configured_sources_get_a_link():
    assert links(settings(), incident("mq-broker")) == {}
    assert set(links(settings(logs={"datasource_uid": "vl"}), incident("mq-broker"))) == {"Logs"}
    full = settings(logs={"datasource_uid": "vl"}, traces={"datasource_uid": "vt"},
                    metrics={"datasource_uid": "vm", "queries": [{"name": "q", "expr": 'up{service="$service"}'}]})
    assert list(links(full, incident("mq-broker"))) == ["Logs", "Metrics", "Traces"]
    no_queries = settings(metrics={"datasource_uid": "vm"})                         # 指標沒有設定查詢：不列
    assert links(no_queries, incident("mq-broker")) == {}


def test_the_time_window_matches_the_evidence_and_an_open_incident_runs_to_now():
    s = settings(logs={"datasource_uid": "vl", "window_padding_minutes": 10})
    start_ms = str(int((NOW - timedelta(minutes=15)).timestamp() * 1000))           # 告警開始前 5 分鐘，再往前 10 分鐘
    assert links(s, incident("mq-broker"))["Logs"]["range"] == {"from": start_ms, "to": "now"}
    closed = links(s, incident("mq-broker", closed=True))["Logs"]["range"]
    assert closed == {"from": start_ms, "to": str(int((NOW + timedelta(minutes=7)).timestamp() * 1000))}


def test_logs_open_victorialogs_or_elasticsearch_with_these_systems():
    vl = links(settings(logs={"datasource_uid": "vl", "extra_filter": '{namespace="factory"}'}), incident("mq-broker", "cim-eap"))["Logs"]
    assert vl["datasource"] == "vl" and vl["queries"] == [{
        "refId": "A", "datasource": {"type": "victoriametrics-logs-datasource", "uid": "vl"},
        "expr": '{namespace="factory"} "service.name":in("cim-eap","mq-broker")', "queryType": "instant"}]   # 事故的系統照名稱排
    es = links(settings(logs={"type": "elasticsearch", "datasource_uid": "es"}), incident("mq-broker", "cim-eap"))["Logs"]
    assert es["queries"][0]["datasource"] == {"type": "elasticsearch", "uid": "es"}
    assert es["queries"][0]["query"] == 'service.name:("cim-eap" OR "mq-broker")'


def test_metrics_put_each_configured_query_per_system_with_the_name_filled_in():
    s = settings(metrics={"datasource_uid": "vm", "queries": [
        {"name": "ready", "expr": 'rabbitmq_queue_messages_ready{service="$service"}', "services": ["mq-broker"]},
        {"name": "cpu", "expr": 'cpu{service="$service"}'}]})
    got = links(s, incident("mq-broker", "cim-eap"))["Metrics"]
    assert [(q["refId"], q["expr"]) for q in got["queries"]] == [
        ("A", 'rabbitmq_queue_messages_ready{service="mq-broker"}'), ("B", 'cpu{service="cim-eap"}'), ("C", 'cpu{service="mq-broker"}')]
    assert all(q["datasource"] == {"type": "prometheus", "uid": "vm"} for q in got["queries"])


def test_traces_open_the_trace_this_analysis_found_or_search_for_failed_ones():
    inc = incident("mes-api", "web-portal")
    vt = settings(traces={"datasource_uid": "vt"})
    assert links(vt, inc)["Traces"]["queries"][0] | {} == {"refId": "A", "datasource": {"type": "jaeger", "uid": "vt"},
                                                         "queryType": "search", "service": "mes-api", "tags": "error=true"}
    inc.trace_id = "11" * 16
    assert links(vt, inc)["Traces"]["queries"][0]["query"] == "11" * 16
    tempo = settings(traces={"type": "tempo", "datasource_uid": "tp"})
    assert links(tempo, inc)["Traces"]["queries"][0] == {"refId": "A", "datasource": {"type": "tempo", "uid": "tp"},
                                                         "queryType": "traceql", "query": "11" * 16}
    inc.trace_id = ""
    assert links(tempo, inc)["Traces"]["queries"][0]["query"] == '{ resource.service.name =~ "mes-api|web-portal" && status = error }'


def test_names_with_quotes_cannot_break_out_of_the_query_or_the_link():
    name = 'a"b<script>'
    got = links(settings(logs={"datasource_uid": "vl"}), incident(name))["Logs"]
    assert got["queries"][0]["expr"] == '"service.name":in("a\\"b<script>")'
    url = explore_url("https://grafana.corp", {"type": "x", "uid": "u"}, [{"expr": name}], NOW, None)
    assert "<" not in url and '"' not in url                                         # 整段編碼過
    line = report.explore_line([("Logs", url)])
    assert line == f'快速檢視｜<a href="{html.escape(url, quote=True)}">Logs</a>'   # 網址裡的 & 在 HTML 屬性裡寫成 &amp;


def test_the_annotation_shows_the_links_after_the_evidence_line_and_no_grades():
    inc = incident("mq-broker")
    inc.summary = "[LLM 推論] mq-broker 磁碟滿"
    inc.chain = [{"source": "mq-broker", "role": "chain", "grade": "direct", "reason": "磁碟滿", "action": "清 /data"},
                 {"source": "mes-db", "role": "alternative", "grade": "inference", "reason": "慢查詢", "action": ""}]
    inc.evidence_brief = "證據｜已有告警 1 筆"
    inc.candidates, inc.evidence_note = report.notes(inc)
    s = settings(logs={"datasource_uid": "vl"}, traces={"datasource_uid": "vt"})
    text = report.render(inc, s.grafana_url, s.tz, explore=explore_links(s, Grafana(s.grafana_url, "t"), inc))["text"].split("<br>")
    assert text[2:4] == ["• mq-broker：磁碟滿 → 建議：清 /data", "• [另一種可能] mes-db：慢查詢"]   # 不印依據等級；沒有建議就不寫
    assert text[4] == "證據｜已有告警 1 筆" and text[5].startswith("快速檢視｜<a href=") and ">Logs</a>｜<a href=" in text[5]
    assert text[5].endswith(">Traces</a>") and "台灣時間" in text[6]
