"""一輪一輪跑 main.process：真實的 Grafana webhook 樣本 + 假的 Grafana（VictoriaLogs、註記）+ SQLite + 假的 LLM。"""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import httpx
import pytest
import sqlalchemy as sa

from src import db as dbmod
from src.grafana import parse_webhook
from src.config import ConfigError, Settings
from src.main import process, split_batch
from tests.conftest import SHIFT, recorded_trace, shifted_trace, webhook

T0 = datetime(2026, 11, 21, 2, 41, 10, tzinfo=timezone.utc)  # 樣本裡第一筆告警（MQ）的 startsAt
# 現行的回答格式。鏈是空的（模型連推測的依據都沒有時可以這樣回）：這裡的測試看的是收斂、退避、註記的版面，
# 有鏈的情況在 test_candidates.py 與 test_next_steps_from_the_llm_reach_the_annotation_and_never_trigger_anything
LLM_ANSWER = {"summary": "mq-broker 佇列積壓可能是源頭，下游 cim-eap 的 T3 逾時集中在機台 EQP-CVD-07",
              "chain": [], "alternatives": [], "actions": [], "systems": ["mq-broker", "cim-eap"], "ids": ["EQP-CVD-07"]}


@pytest.fixture
def world(fake, db_url):
    settings = Settings(grafana_url="http://grafana.test", grafana_token="t", webhook_token="w",
                        database_url=db_url, llm_api_url="http://llm.test/v1", llm_model="m",
                        logs_datasource_uid="vl-uid",
                        close_after_seconds=300, service_graph_datasource_uid="sg-uid")
    # 系統之間的關係不再手寫：這個世界裡 Tempo 的 service graph 看到 cim-eap 呼叫 mq-broker、amhs-mcs 呼叫 cim-eap，而且都有失敗
    fake.service_graph = [("cim-eap", "mq-broker", 6, 4), ("amhs-mcs", "cim-eap", 6, 4)]
    llm_calls = []

    def llm(request: httpx.Request) -> httpx.Response:
        llm_calls.append(json.loads(request.content))
        # 假的 LLM 只引用它真的看到的東西：這張事故沒有 cim-eap 的日誌時（只有 MQ 告警），證據裡不會有那台機台
        seen = "EQP-CVD-07" in llm_calls[-1]["messages"][1]["content"]
        answer = LLM_ANSWER if seen else {**LLM_ANSWER, "summary": "mq-broker 佇列積壓可能是源頭", "ids": []}
        return httpx.Response(200, json={"choices": [{"message": {"content": json.dumps(answer, ensure_ascii=False)}}]})

    class World:
        pass

    w = World()
    w.fake, w.settings, w.llm_calls, w.llm = fake, settings, llm_calls, httpx.MockTransport(llm)

    def receive(*names):  # Webhook 收到時 server 做的事：解析、存進 inbox
        database = dbmod.Database(settings.database_url)
        for name in names:
            database.enqueue(parse_webhook(webhook(name))[0], T0)
        database.close()

    def run(seconds, **kw):
        return process(kw.pop("settings", settings), now=T0 + timedelta(seconds=seconds),
                       grafana_transport=fake.transport, llm_transport=kw.pop("llm", w.llm),
                       outputs_transport=kw.pop("outputs", None))

    w.receive, w.run = receive, run
    return w


def rows(w, table):
    database = dbmod.Database(w.settings.database_url)
    with database.engine.connect() as conn:
        out = [dict(r) for r in conn.execute(sa.select(table)).mappings()]
    database.close()
    return out


def test_cascade_becomes_one_incident_one_llm_call_one_annotation_then_closes(world):
    w = world
    # debounce 視窗內陸續收到三個系統的告警（上游先、下游後）→ 時間到跑一輪
    w.receive("firing_mq", "firing_cim", "firing_amhs")
    first = w.run(64)
    assert first["status"] == "ok" and first["alerts"] == 3 and first["open_incidents"] == 1 and first["errors"] == []
    assert first["needs_followup"] is True
    [inc] = rows(w, dbmod.incidents)
    assert json.loads(inc["services"]) == ["amhs-mcs", "cim-eap", "mq-broker"] and inc["severity"] == "P1"
    assert inc["alert_count"] == 3 and inc["analyzed"] and rows(w, dbmod.inbox) == []
    assert len(w.fake.annotations) == 1 and len(w.llm_calls) == 1  # 三個告警只問一次 LLM、只寫一筆註記
    note = w.fake.annotations[inc["annotation_id"]]
    l1, l2, quick, l3 = note["text"].split("<br>")   # 這個模型回答沒有列可能原因；沒有要補充的證據狀況，接著是快速檢視、最後一行
    assert l1 == "【P1・進行中】受影響系統：amhs-mcs、cim-eap、mq-broker｜收斂告警 3 筆"
    assert l2.startswith("根因分析｜[LLM 推論] ") and "EQP-CVD-07" in l2 and "10:41 ～ 進行中（台灣時間）" in l3
    overview = w.llm_calls[0]["messages"][1]["content"].split("【1.")[0]   # 計數與沒接的來源不印在註記上（2026-12-02），照舊交給 LLM
    assert "已有的證據｜告警 3 筆、這些系統之間的關係邊 2 條、錯誤日誌 " in overview and "沒接呼叫鏈｜" in overview and "沒接指標走勢｜" in overview
    assert quick.startswith('快速檢視｜<a href="') and quick.endswith(">Logs</a>")          # 只接了日誌：只有 Logs 一個連結
    assert inc["evidence_note"] == "" and "【0. 證據概況" in w.llm_calls[0]["messages"][1]["content"]
    assert note["time"] == int(T0.timestamp() * 1000) and "open" in note["tags"]
    prompt = w.llm_calls[0]["messages"][1]["content"]
    assert "MQ queue depth" in prompt and '"upstream": "mq-broker"' in prompt and "EQP-CVD-07" in prompt
    assert '"A": 350' in prompt  # 觸發當下的數值也是證據
    assert prompt.index("mq-broker") < prompt.index("AMHS transfer duration")  # 依開始時間排序：先響的在前

    # 續跑（沒有新 Webhook）：什麼都沒變，不重問 LLM、不重寫註記
    calls = len(w.fake.calls)
    again = w.run(124)
    assert again["alerts"] == 0 and again["open_incidents"] == 1 and len(w.llm_calls) == 1
    assert len(w.fake.calls) == calls

    # 兩個先恢復：事故還在進行中
    w.receive("resolved_amhs", "resolved_cim")
    w.run(190)
    [inc2] = rows(w, dbmod.incidents)
    assert inc2["status"] == "open" and inc2["resolved_at"] is None and len(w.llm_calls) == 1
    # 最後一個也恢復：開始計時，還不結案
    w.receive("resolved_mq")
    w.run(250)
    assert rows(w, dbmod.incidents)[0]["status"] == "open" and rows(w, dbmod.incidents)[0]["resolved_at"] is not None
    assert w.run(540)["open_incidents"] == 1          # 安靜 290 秒：還沒到 300
    last = w.run(550)                                 # 滿 300 秒：結案
    [closed] = rows(w, dbmod.incidents)
    assert closed["status"] == "closed" and last["open_incidents"] == 0 and last["needs_followup"] is False
    # 結案時標籤變了（open → closed）：Grafana 的標籤索引不會跟著更新，所以是「刪掉舊的、建新的」，id 會換，但仍然只有一筆
    assert closed["annotation_id"] != inc["annotation_id"] and list(w.fake.annotations) == [closed["annotation_id"]]
    note = w.fake.annotations[closed["annotation_id"]]
    assert "closed" in note["tags"] and "【P1・已結案】" in note["text"]
    assert "10:41 ～ 2026-11-21 10:42（台灣時間）" in note["text"]  # 結束時間 = 最後一筆告警的 endsAt
    by_tag = lambda tag: w.fake.handle(httpx.Request("GET", "http://x/api/annotations", params={"tags": tag})).json()
    assert by_tag("open") == [] and len(by_tag("closed")) == 1   # 儀表板的「進行中」清單不會再列到這一張
    assert "[LLM 推論]" in note["text"] and len(w.llm_calls) == 1  # 結案不再問 LLM
    assert {r["status"] for r in rows(w, dbmod.rounds)} == {"ok"} and len(rows(w, dbmod.rounds)) == 6


def test_late_alert_joins_the_open_incident_and_is_reanalyzed(world):
    w = world
    w.receive("firing_mq")
    w.run(64)
    w.receive("firing_cim")  # 下游在下一個視窗才響
    w.run(130)
    [inc] = rows(w, dbmod.incidents)
    assert inc["alert_count"] == 2 and json.loads(inc["services"]) == ["cim-eap", "mq-broker"]
    assert len(w.llm_calls) == 2 and len(w.fake.annotations) == 1  # 成員變了：重新分析，註記原地更新


def test_nothing_pending_does_nothing(world):
    out = world.run(0)
    assert out == {"status": "ok", "alerts": 0, "open_incidents": 0, "errors": [], "incidents": [], "needs_followup": False}
    assert world.fake.calls == [] and world.llm_calls == []


def test_llm_outage_falls_back_and_is_retried_on_the_next_round(world):
    w = world

    def down(request):
        raise httpx.ConnectError("llm down")

    w.receive("firing_mq", "firing_cim")
    out = w.run(64, llm=httpx.MockTransport(down))
    [inc] = rows(w, dbmod.incidents)
    assert out["status"] == "degraded" and "未經 LLM 分析" in out["errors"][0] and not inc["analyzed"]
    note = w.fake.annotations[inc["annotation_id"]]["text"]
    assert "根因分析｜[未經分析] LLM 目前連不上（連續失敗 1 次，約 1 分鐘後重試）。以下是程式收集到的證據，沒有經過推論：" in note
    assert "<br>・告警：mq-broker：MQ queue depth；cim-eap：CIM T3 timeout<br>" in note   # 哪些告警響了還在，移到下面第一行
    w.run(124)  # 續跑時 LLM 回來了
    [inc] = rows(w, dbmod.incidents)
    assert inc["analyzed"] and "[LLM 推論]" in w.fake.annotations[inc["annotation_id"]]["text"]
    assert len(w.fake.annotations) == 1


def test_without_llm_settings_the_incident_is_still_written(world):
    w = world
    w.receive("firing_mq")
    out = w.run(64, settings=Settings(**{**w.settings.__dict__, "llm_api_url": "", "llm_model": ""}))
    assert out["status"] == "ok" and w.llm_calls == []
    assert "[未經分析] mq-broker：MQ queue depth" in next(iter(w.fake.annotations.values()))["text"]


def test_annotation_failure_is_retried_next_round_without_duplicates(world, monkeypatch):
    w = world
    monkeypatch.setattr("src.grafana.time.sleep", lambda s: None)
    w.fake.fail.add("/api/annotations")
    w.receive("firing_mq")
    out = w.run(64)
    [inc] = rows(w, dbmod.incidents)
    assert out["status"] == "degraded" and "註記寫入失敗" in out["errors"][-1] and out["needs_followup"]
    assert not inc["annotated"] and inc["annotation_id"] is None and w.fake.annotations == {}
    assert rows(w, dbmod.inbox) == []  # 告警已經收成事故，不會因為註記失敗再處理一次
    w.fake.fail.clear()
    w.run(124)
    [inc] = rows(w, dbmod.incidents)
    assert inc["annotated"] and len(w.fake.annotations) == 1 and inc["alert_count"] == 1


def test_database_failure_fails_the_round_and_keeps_the_alerts(world, monkeypatch):
    w = world
    w.receive("firing_mq")

    def boom(self, *a, **kw):
        raise sa.exc.OperationalError("insert", {}, Exception("db down"))

    monkeypatch.setattr(dbmod.Database, "save_incidents", boom)
    with pytest.raises(sa.exc.OperationalError):
        w.run(64)
    monkeypatch.undo()
    assert len(rows(w, dbmod.inbox)) == 1 and rows(w, dbmod.incidents) == []
    assert rows(w, dbmod.rounds)[0]["status"] == "failed"
    assert w.run(124)["open_incidents"] == 1  # 下一輪照常處理


def test_split_batch_keeps_alerts_that_fired_and_resolved_within_the_window():
    [mq], [mq_done], [cim] = (parse_webhook(webhook(n))[0] for n in ("firing_mq", "resolved_mq", "firing_cim"))
    assert split_batch([mq, cim, mq_done]) == ([mq, cim], [mq_done])
    assert split_batch([mq_done, mq]) == ([mq], [])      # 先恢復又響：現在是響的
    assert split_batch([mq, mq]) == ([mq], [])           # 重複通知


FULL_CONFIG = """
grafana: {url: "https://grafana.corp", token: "glsa_x"}
webhook: {token: "wh-s3cret", port: 9090}
database: {url: "postgresql+psycopg://u:p@db:5432/aiops"}
llm: {url: "https://llm.corp/v1", api_key: "sk-s3cret", model: "m"}
logs:
  datasource_uid: "abc"
  extra_filter: '{namespace="factory"}'
  id_fields: [eqp_id, lot_id]
  fields: {service: app, level: severity}
traces: {datasource_uid: "jaeger-1"}
timezone: Asia/Tokyo
log_level: debug
debounce_seconds: 90
followup_seconds: 30
close_after_seconds: 600
"""
MINIMAL = "grafana: {url: 'http://g', token: 't'}\nwebhook: {token: 'w'}\n"


def config(tmp_path, text):
    f = tmp_path / "config.yaml"
    f.write_text(text, encoding="utf-8")
    return str(f)


def test_every_setting_comes_from_the_one_yaml_file(tmp_path):
    s = Settings.load(config(tmp_path, FULL_CONFIG))
    assert (s.grafana_url, s.grafana_token, s.webhook_token, s.port) == ("https://grafana.corp", "glsa_x", "wh-s3cret", 9090)
    assert s.database_url == "postgresql+psycopg://u:p@db:5432/aiops"
    assert (s.llm_api_url, s.llm_api_key, s.llm_model) == ("https://llm.corp/v1", "sk-s3cret", "m")
    assert (s.logs_datasource_uid, s.logs_filter, s.id_fields) == ("abc", '{namespace="factory"}', ("eqp_id", "lot_id"))
    assert (s.log_fields.service, s.log_fields.level, s.traces_datasource_uid) == ("app", "severity", "jaeger-1")
    assert (s.tz, s.log_level) == ("Asia/Tokyo", "DEBUG")
    assert (s.debounce_seconds, s.followup_seconds, s.close_after_seconds) == (90, 30, 600)


def test_only_the_required_settings_need_to_be_written(tmp_path):
    s = Settings.load(config(tmp_path, MINIMAL))
    assert (s.debounce_seconds, s.followup_seconds, s.close_after_seconds) == (60, 60, 300)
    assert (s.port, s.tz, s.database_url, s.llm_api_url, s.logs_datasource_uid) == (8080, "Asia/Taipei", "sqlite:///aiops-lite.db", "", "")
    assert (s.log_fields.service, s.log_fields.level, s.logs_filter) == ("service.name", "log.level", "") and s.id_fields == ("eqp_id", "lot_id", "carrier_id")


def test_the_example_config_is_valid_and_matches_the_defaults(tmp_path):
    from pathlib import Path
    text = (Path(__file__).resolve().parents[1] / "config.example.yaml").read_text(encoding="utf-8")
    s = Settings.load(config(tmp_path, text.replace('token: ""', 'token: "x"')))
    d = Settings(grafana_url="", grafana_token="", webhook_token="")
    assert (s.log_fields, s.logs_filter, s.id_fields, s.tz) == (d.log_fields, d.logs_filter, d.id_fields, d.tz)
    assert (s.debounce_seconds, s.followup_seconds, s.close_after_seconds) == (60, 60, 300)


def test_config_path_defaults_and_the_single_environment_variable(tmp_path, monkeypatch):
    path = config(tmp_path, MINIMAL)
    monkeypatch.delenv("AIOPS_CONFIG_FILE", raising=False)
    with pytest.raises(ConfigError, match="/etc/aiops/config.yaml"):
        Settings.load()
    monkeypatch.setenv("AIOPS_CONFIG_FILE", path)
    assert Settings.load().grafana_url == "http://g"
    monkeypatch.setenv("GRAFANA_URL", "http://ignored")  # 其他環境變數一律不看
    assert Settings.load().grafana_url == "http://g"


def test_secrets_do_not_appear_when_settings_are_printed(tmp_path):
    shown = repr(Settings.load(config(tmp_path, FULL_CONFIG)))
    for secret in ("glsa_x", "wh-s3cret", "sk-s3cret", "u:p@db"):
        assert secret not in shown


@pytest.mark.parametrize("text, message", [
    ("", "grafana.url、grafana.token、webhook.token"),
    ("grafana: {url: 'http://g'}\nwebhook: {token: 'w'}\n", "grafana.token"),
    (MINIMAL + "grafan: {}\n", "不認得的設定 \\['grafan'\\]"),
    (MINIMAL + "logs: {datasource: x}\n", "logs 有不認得的設定"),
    (MINIMAL + "logs: {fields: {levl: x}}\n", "logs.fields 有不認得的設定"),
    (MINIMAL + "logs: {fields: {service: ''}}\n", "不能是空的"),
    (MINIMAL + "logs: {fields: {message: msg}}\n", "logs.fields 有不認得的設定"),   # 時間與訊息在 VictoriaLogs 固定是 _time、_msg
    (MINIMAL + "logs: {fields: [service]}\n", "logs.fields 要是"),
    (MINIMAL + "logs: {id_fields: []}\n", "id_fields"),
    (MINIMAL + "logs: {id_fields: eqp_id}\n", "id_fields"),
    (MINIMAL + "grafana: [1]\n", "要是一組設定"),
    (MINIMAL + "llm: {api_key: 12345}\n", "要是文字"),
    (MINIMAL + "webhook: {token: w, port: http}\n", "webhook.port"),
    (MINIMAL + "webhook: {token: w, port: 70000}\n", "webhook.port"),
    (MINIMAL + "timezone: Taiwan/Hsinchu\n", "timezone"),
    (MINIMAL + "log_level: LOUD\n", "log_level"),
    (MINIMAL + "debounce_seconds: -1\n", "debounce_seconds"),
    (MINIMAL + "debounce_seconds: 60s\n", "debounce_seconds"),
    (MINIMAL + "debounce_seconds: 1.5\n", "debounce_seconds"),
    (MINIMAL + "debounce_seconds: true\n", "debounce_seconds"),
    (MINIMAL + "debounce_second: 60\n", "不認得的設定"),
    (MINIMAL + "followup_seconds: 0\n", "followup_seconds"),
    (MINIMAL + "edges: [[a, b]]\n", "edges 已經移除"),     # 關係全部由程式學，不能手寫
    (MINIMAL + "edges: []\n", "edges 已經移除"),
    ("- a\n", "最外層要是物件"),
    ("grafana: {url: [x", "不是合法的 YAML"),
])
def test_config_mistakes_are_rejected_at_startup(tmp_path, text, message):
    with pytest.raises(ConfigError, match=message):
        Settings.load(config(tmp_path, text))


def test_next_steps_from_the_llm_reach_the_annotation_and_never_trigger_anything(world):
    """LLM 的建議接在每一條原因後面（2026-11-29 起；原本是底下另一行「下一步建議｜…」）。它只是文字：就算寫了「重啟」，也不會有任何修復請求。"""
    w = world

    def llm(request):
        answer = {**LLM_ANSWER, "ids": [], "summary": "mq-broker 佇列積壓，拖慢 cim-eap",
                  "chain": [{"system": "mq-broker", "kind": "evidence", "what": "它的錯誤日誌寫 consumer lag exceeded",
                             "action": "確認 mq-broker 的 lot.dispatch 佇列有沒有消費者，沒有就重啟消費者"}]}
        return httpx.Response(200, json={"choices": [{"message": {"content": json.dumps(answer, ensure_ascii=False)}}]})
    w.receive("firing_mq", "firing_cim")
    w.run(64, llm=httpx.MockTransport(llm))
    [inc] = rows(w, dbmod.incidents)
    lines = w.fake.annotations[inc["annotation_id"]]["text"].split("<br>")
    assert lines[2] == "• mq-broker：它的錯誤日誌寫 consumer lag exceeded → 建議：確認 mq-broker 的 lot.dispatch 佇列有沒有消費者，沒有就重啟消費者"
    assert lines[3].startswith("快速檢視｜") and not any(l.startswith("下一步建議") for l in lines)
    assert [r for r in rows(w, dbmod.deliveries) if r["channel"] == "remediation"] == []   # 建議不會變成修復請求
    [sent] = [json.loads(r["payload"]) for r in rows(w, dbmod.deliveries) if r["channel"] == "incident_api"]
    # v4：每一步是物件，建議綁在那一步上；等級是代碼（direct／indirect／inference），不是機率
    assert sent["schema"] == "aiops-lite.incident.v5" and "suggestions" not in sent["root_cause"]
    assert sent["root_cause"]["chain"] == [{"system": "mq-broker", "what": "它的錯誤日誌寫 consumer lag exceeded", "grade": "direct",
                                            "action": "確認 mq-broker 的 lot.dispatch 佇列有沒有消費者，沒有就重啟消費者"}]
    assert sent["root_cause"]["alternatives"] == []
    w.run(64 + 61, llm=httpx.MockTransport(lambda r: (_ for _ in ()).throw(httpx.ConnectError("down"))))
    assert rows(w, dbmod.incidents)[0]["candidates"] == inc["candidates"]                # 沒有重新分析的輪次：原因與建議照舊


def test_zero_debounce_is_allowed_but_zero_followup_is_not(tmp_path):
    assert Settings.load(config(tmp_path, MINIMAL + "debounce_seconds: 0\n")).debounce_seconds == 0
    assert Settings.load(config(tmp_path, MINIMAL + "close_after_seconds: 0\n")).close_after_seconds == 0


def test_configured_field_names_and_filter_are_used_for_the_log_queries_and_for_reading_the_rows(world):
    """公司的日誌欄位跟預設不同：查詢條件、讀回來的內容都要照 config.yaml 的欄位名稱；logs.extra_filter 加在每一條查詢前面。"""
    from dataclasses import replace
    from src.logs import LogFields
    w = world
    w.fake.logs = [{"_time": "2026-11-21T02:40:00Z", "_msg": "T3 timeout", "app": "cim-eap", "severity": "ERROR", "namespace": "factory",
                    "eqp_id": "EQP-CVD-07", "lot_id": "LOT24A0031"},
                   {"_time": "2026-11-21T02:40:30Z", "_msg": "other tenant", "app": "cim-eap", "severity": "ERROR", "namespace": "office",
                    "eqp_id": "PRINTER-9"}]
    settings = replace(w.settings, log_fields=LogFields(service="app", level="severity"), logs_filter='{namespace="factory"}')
    w.receive("firing_mq", "firing_cim")
    w.run(64, settings=settings)
    sent = [q["query"] for q in w.fake.log_queries]
    assert len(sent) >= 4 and all(q.startswith('{namespace="factory"} ') for q in sent)
    assert all("service.name" not in q and "log.level" not in q for q in sent) and '"app":in(' in sent[0] and '"severity":in(' in sent[0]
    prompt = w.llm_calls[0]["messages"][1]["content"]
    assert "T3 timeout" in prompt and "EQP-CVD-07" in prompt and "PRINTER-9" not in prompt and "other tenant" not in prompt


# ── LLM 失敗的指數退避 ──

def llm_down():
    attempts = []

    def handler(request):
        attempts.append(request)
        raise httpx.ConnectError("llm down")

    return httpx.MockTransport(handler), attempts


def es_calls(w):   # 名字是沿用的：現在數的是對 VictoriaLogs 的錯誤日誌查詢
    """做了幾次證據收集（每次收集是一次錯誤日誌查詢，後面可能再跟一次關聯時間線的查詢）。"""
    return w.fake.error_searches


def annotation_calls(w):
    return sum(1 for _m, path in w.fake.calls if path.startswith("/api/annotations"))


def test_backoff_doubles_each_failure_and_stops_at_the_cap():
    from src.main import backoff_seconds
    assert [backoff_seconds(n, 60, 1800) for n in range(1, 8)] == [60, 120, 240, 480, 960, 1800, 1800]
    assert backoff_seconds(10_000, 60, 1800) == 1800          # 失敗次數再大也不會溢位
    assert backoff_seconds(1, 5, 5) == 5


def test_llm_outage_backs_off_instead_of_retrying_every_round(world):
    from dataclasses import replace
    w = world
    settings = replace(w.settings, llm_retry_initial_seconds=60, llm_retry_max_seconds=240)
    transport, attempts = llm_down()
    w.receive("firing_mq")
    out = w.run(64, settings=settings, llm=transport)                    # 第 1 次失敗：60 秒後再試
    assert out["status"] == "degraded" and "連續第 1 次" in out["errors"][0] and "60 秒後再試" in out["errors"][0]
    [inc] = rows(w, dbmod.incidents)
    assert inc["llm_failures"] == 1 and inc["analyzed"] is False and inc["llm_next_try"] is not None
    assert len(attempts) == 1 and es_calls(w) == 1
    written = annotation_calls(w)

    for at in (94, 123):                                                   # 退避期間（followup 照常每輪都跑）
        out = w.run(at, settings=settings, llm=transport)
        assert out["status"] == "ok" and out["errors"] == [] and out["open_incidents"] == 1
    assert len(attempts) == 1 and es_calls(w) == 1                          # 沒有再打 LLM、沒有再查 ES
    assert annotation_calls(w) == written                                   # 註記也不重寫

    schedule = [(124, 2, 120), (183, None, None), (243, None, None), (244, 3, 240), (483, None, None), (484, 4, 240)]
    for at, failures, delay in schedule:                                   # 120 → 240 → 封頂 240
        out = w.run(at, settings=settings, llm=transport)
        if failures:
            assert f"連續第 {failures} 次" in out["errors"][0] and f"{delay} 秒後再試" in out["errors"][0]
        else:
            assert out["errors"] == []
    assert len(attempts) == 4 and es_calls(w) == 4                          # 失敗 4 次，ES 跟著只查 4 次
    [inc] = rows(w, dbmod.incidents)
    assert inc["llm_failures"] == 4 and len(w.fake.annotations) == 1


def test_a_successful_retry_ends_the_backoff(world):
    w = world
    transport, attempts = llm_down()
    w.receive("firing_mq")
    w.run(64, llm=transport)
    w.run(100, llm=transport)
    assert len(attempts) == 1
    w.run(124)                                                              # 退避時間到、LLM 回來了
    [inc] = rows(w, dbmod.incidents)
    assert inc["analyzed"] and inc["llm_failures"] == 0 and inc["llm_next_try"] is None and len(w.llm_calls) == 1
    assert "[LLM 推論]" in w.fake.annotations[inc["annotation_id"]]["text"]
    w.run(500)
    assert len(w.llm_calls) == 1                                            # 之後不再問


def test_new_alerts_during_backoff_update_the_fallback_summary_without_calling_anything(world):
    w = world
    transport, attempts = llm_down()
    w.receive("firing_mq")
    w.run(64, llm=transport)
    es_before = es_calls(w)
    w.receive("firing_cim")                                                 # 退避期間下游才響
    out = w.run(90, llm=transport)
    assert out["errors"] == [] and len(attempts) == 1 and es_calls(w) == es_before
    [inc] = rows(w, dbmod.incidents)
    assert inc["alert_count"] == 2 and inc["analyzed"] is False
    note = w.fake.annotations[inc["annotation_id"]]["text"]
    assert "[未經分析] LLM 目前連不上" in note and "<br>・告警：mq-broker：MQ queue depth；cim-eap：CIM T3 timeout<br>" in note
    w.run(124)                                                              # 到時間：帶著完整的成員重新分析
    assert rows(w, dbmod.incidents)[0]["analyzed"] and "CIM T3 timeout" in w.llm_calls[0]["messages"][1]["content"]


def test_an_unconfigured_llm_is_not_a_failure_and_never_backs_off(world):
    from dataclasses import replace
    w = world
    settings = replace(w.settings, llm_api_url="", llm_model="")
    w.receive("firing_mq")
    for at in (64, 124, 184):
        assert w.run(at, settings=settings)["errors"] == []
    [inc] = rows(w, dbmod.incidents)
    assert inc["llm_failures"] == 0 and inc["llm_next_try"] is None and w.llm_calls == []


def test_llm_answers_that_fail_the_check_back_off_too(world):
    w = world
    bad = httpx.MockTransport(lambda r: httpx.Response(200, json={"choices": [{"message": {"content": json.dumps(
        {"summary": "源頭是 erp-core", "systems": ["erp-core"], "ids": []})}}]}))
    w.receive("firing_mq")
    out = w.run(64, llm=bad)
    assert "erp-core" in out["errors"][0] and "連續第 1 次" in out["errors"][0]
    assert rows(w, dbmod.incidents)[0]["llm_failures"] == 1


def test_a_table_created_by_an_older_version_gets_the_new_columns(db_url):
    import sqlalchemy as sa
    engine = sa.create_engine(db_url)
    with engine.begin() as conn:
        conn.execute(sa.text(
            "CREATE TABLE incidents (uid VARCHAR(32) PRIMARY KEY, status VARCHAR(16) NOT NULL, severity VARCHAR(4) NOT NULL, "
            "services TEXT NOT NULL, signals TEXT NOT NULL, started_at TIMESTAMP WITH TIME ZONE NOT NULL, "
            "last_seen_at TIMESTAMP WITH TIME ZONE NOT NULL, ended_at TIMESTAMP WITH TIME ZONE, "
            "resolved_at TIMESTAMP WITH TIME ZONE, alert_count INTEGER NOT NULL, summary TEXT NOT NULL, "
            "analyzed BOOLEAN NOT NULL, annotation_id BIGINT, annotated BOOLEAN NOT NULL, "
            "updated_at TIMESTAMP WITH TIME ZONE NOT NULL)"))
        conn.execute(sa.text(
            "INSERT INTO incidents VALUES ('old1', 'open', 'P1', '[\"mq-broker\"]', '{}', :t, :t, NULL, NULL, 1, 's', :f, NULL, :f, :t)"),
            {"t": T0, "f": False})
    engine.dispose()
    database = dbmod.Database(db_url)                      # 啟動：補欄位
    dbmod.Database(db_url).close()                         # 再啟動一次：可以重複執行
    [inc] = database.open_incidents()
    assert inc.uid == "old1" and inc.llm_failures == 0 and inc.llm_next_try is None
    inc.llm_failures, inc.llm_next_try = 2, T0 + timedelta(seconds=120)
    database.save_incidents([inc], T0)
    assert database.get_incident("old1").llm_failures == 2 and database.get_incident("old1").llm_next_try == inc.llm_next_try
    database.close()


@pytest.mark.parametrize("text, message", [
    ("llm: {retry_initial_seconds: 0}", "llm.retry_initial_seconds"),
    ("llm: {retry_max_seconds: 1.5}", "llm.retry_max_seconds"),
    ("llm: {retry_initial_seconds: 600, retry_max_seconds: 60}", "不能比"),
    ("llm: {retry_initial: 60}", "不認得的設定"),
])
def test_retry_settings_are_validated(tmp_path, text, message):
    with pytest.raises(ConfigError, match=message):
        Settings.load(config(tmp_path, MINIMAL + text + "\n"))


def test_retry_settings_default_and_can_be_changed(tmp_path):
    s = Settings.load(config(tmp_path, MINIMAL))
    assert (s.llm_retry_initial_seconds, s.llm_retry_max_seconds) == (60, 1800)
    s = Settings.load(config(tmp_path, MINIMAL + "llm: {retry_initial_seconds: 30, retry_max_seconds: 600}\n"))
    assert (s.llm_retry_initial_seconds, s.llm_retry_max_seconds) == (30, 600)


def test_llm_temperature_setting_is_optional_and_validated(tmp_path):
    assert Settings.load(config(tmp_path, MINIMAL)).llm.temperature is None
    assert Settings.load(config(tmp_path, MINIMAL + "llm: {temperature: 0}\n")).llm.temperature == 0.0
    assert Settings.load(config(tmp_path, MINIMAL + "llm: {temperature: 0.7}\n")).llm.temperature == 0.7
    for bad in ("-0.1", "3", "hot", "true"):
        with pytest.raises(ConfigError, match="llm.temperature"):
            Settings.load(config(tmp_path, MINIMAL + f"llm: {{temperature: {bad}}}\n"))


def test_configured_temperature_reaches_the_llm_request(world):
    from dataclasses import replace
    w = world
    w.receive("firing_mq")
    from src.rca import LlmOptions
    w.run(64, settings=replace(w.settings, llm=LlmOptions(temperature=0.3)))
    assert w.llm_calls[0]["temperature"] == 0.3


def test_round_with_traces_configured_sends_timelines_and_call_chains_to_the_llm(world):
    from dataclasses import replace
    w = world
    trace = shifted_trace(recorded_trace(), SHIFT)
    trace["processes"]["p1"]["serviceName"] = "cim-eap"   # 錄下來的 Trace 是 web-portal → mes-api；讓其中一段屬於這張事故的系統
    w.fake.traces = {trace["traceID"]: trace}
    w.receive("firing_mq", "firing_cim")
    out = w.run(64, settings=replace(w.settings, traces_datasource_uid="vt-uid"))
    assert out["status"] == "ok" and len(w.llm_calls) == 1
    prompt = w.llm_calls[0]["messages"][1]["content"]
    assert "【5. 關聯時間線" in prompt and "【6. 呼叫鏈" in prompt and "connection refused: mes-db:5432" in prompt
    timelines = len(w.fake.queries('partition by ("lot_id")') + w.fake.queries('partition by ("carrier_id")'))
    assert es_calls(w) == 1 and timelines == 2 and len(w.fake.trace_requests) == 2          # Trace：每個系統搜尋一次
    w.run(124)                                                           # 沒有變化的續跑：不重查日誌與 Trace，也不重問 LLM
    assert es_calls(w) == 1 and len(w.fake.trace_requests) == 2 and len(w.llm_calls) == 1
