"""證據：這張事故手上有什麼。Python 不推理，只把查得到的東西整理好，交給 src/rca.py 去問 LLM。
別的模組一律 `from src import evidence as gather`，用這裡匯出的名稱；子模組的分工：

  collect     對來源發查詢、組成一包證據（collect_evidence）、找失敗的 Trace（recent_error_traces、chain_of）
  logprep     日誌的前處理（純函式）：樣板、數字範圍、計數用的詞、同類歸併
  traceprep   呼叫鏈的前處理（純函式）：summarize_trace、linked_spans、calls_in
  grade       依據等級（純函式）：evidence_grade

證據概況（手上有什麼、缺什麼）的寫法在 src/report.py 的 overview。
這些處理都只是歸類與計數：什麼算異常由 Grafana 規則決定，這裡沒有任何門檻。
"""
from src.evidence.collect import (FIRST_ERRORS_PER_SYSTEM, LAST_ERROR_LOOKBACK_HOURS, MAX_LAST_ERROR_SYSTEMS,
                                  MAX_LINKED_TRACES, MAX_RELATIONS, SERVICE_PLACEHOLDER, TRACE_SEARCH_LIMIT,
                                  EvidenceLimits, MetricOptions, MetricQuery, chain_of, collect_evidence,
                                  recent_error_traces, relation, senders_of, summarize_series)
from src.evidence.grade import DIRECT_EVIDENCE, GRADES, evidence_grade
from src.evidence.logprep import log_pattern, number_ranges, pattern_words, stamp
from src.evidence.traceprep import ERROR_TAG_VALUES, SPAN_ATTRIBUTES, calls_in, linked_spans, summarize_trace


__all__ = ["DIRECT_EVIDENCE", "ERROR_TAG_VALUES", "EvidenceLimits", "FIRST_ERRORS_PER_SYSTEM", "GRADES", "LAST_ERROR_LOOKBACK_HOURS", "MAX_LAST_ERROR_SYSTEMS", "MAX_LINKED_TRACES", "MAX_RELATIONS", "MetricOptions", "MetricQuery", "SERVICE_PLACEHOLDER", "SPAN_ATTRIBUTES", "TRACE_SEARCH_LIMIT", "calls_in", "chain_of", "collect_evidence", "evidence_grade", "linked_spans", "log_pattern", "number_ranges", "pattern_words", "recent_error_traces", "relation", "senders_of", "stamp", "summarize_series", "summarize_trace"]
