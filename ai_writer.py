#!/usr/bin/env python3
"""AI 写手：把第 5 步的报告骨架和弹药库交给 LLM，产出报告正文和候选决策。

设计约束（来自链路既定规则）：
- AI 只填写骨架里 [write] 标记的空位，数字必须原文引用；
- 候选决策由 AI 提出，decided_by 一律标 "draft (ai)"，只有 owner 签字才转正式；
- 任何失败（无 key、超时、格式不对）都返回 None，链路退回"待人工填写"状态，不阻塞。
"""
import csv, io, json, os, urllib.request, urllib.error

BASE_URL = os.environ.get("AI_BASE_URL", "https://api.moonshot.cn/v1").rstrip("/")
API_KEY = os.environ.get("AI_API_KEY", "")
MODEL = os.environ.get("AI_MODEL", "kimi-k2-0905-preview")
TIMEOUT = float(os.environ.get("AI_TIMEOUT", "900"))  # kimi-k3 推理慢，给 15 分钟
LAST_ERROR = ""

RULES = """You are the analyst for a market-insight pipeline. The deterministic engine has prepared everything; you write the report body.

Hard rules:
1. Fill ONLY the slots marked [write] in the skeleton. Keep every other line byte-identical: structure, numbers, grades, gates.
2. Quote every number exactly as shown in the skeleton (each is traced in the analysis log). Never compute new numbers, never invent a source.
3. Respect the Gates block: suppressed measures must never appear in the body as findings.
4. Decide every candidate listed in analysis_record.csv: decision = accepted / rejected, reason = one sentence, decided_by = "draft (ai)". Accepted findings are written into their section in plain words; rejected ones stay out of the report.
5. Remove the "How to use" note, the candidate checkboxes and the gates block from the finished report.
6. Language: Simplified Chinese body text; keep market/brand terms in English as in the data.

Output format (exactly):
1. The finished report in markdown (no code fence).
2. Then a line containing only: ===DECISIONS===
3. Then a JSON array of decisions: [{"id": "...", "decision": "accepted|rejected", "reason": "..."}, ...]"""


def _post_chat(body):
    req = urllib.request.Request(
        BASE_URL + "/chat/completions",
        data=json.dumps(body).encode(),
        headers={"Authorization": "Bearer " + API_KEY, "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
        return json.loads(r.read())["choices"][0]["message"]["content"]


def _chat_stream(messages, on_delta=None):
    """流式读取：每个增量调 on_delta（用于实时预览）。先带 JSON 约束，400 退化裸请求。"""
    bodies = [{"model": MODEL, "messages": messages, "stream": True,
               "temperature": 0.3, "response_format": {"type": "json_object"}},
              {"model": MODEL, "messages": messages, "stream": True}]
    for bi, body in enumerate(bodies):
        try:
            req = urllib.request.Request(
                BASE_URL + "/chat/completions", data=json.dumps(body).encode(),
                headers={"Authorization": "Bearer " + API_KEY, "Content-Type": "application/json"})
            buf = []
            with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
                for line in r:
                    line = line.decode("utf-8", "replace").strip()
                    if not line.startswith("data:"):
                        continue
                    data = line[5:].strip()
                    if data == "[DONE]":
                        break
                    try:
                        delta = json.loads(data)["choices"][0].get("delta", {})
                        chunk = delta.get("content") or ""
                    except Exception:
                        continue
                    if chunk:
                        buf.append(chunk)
                        if on_delta:
                            on_delta("".join(buf))
            return "".join(buf)
        except urllib.error.HTTPError as e:
            if e.code == 400 and bi == 0:
                continue  # 模型不认 response_format，退化裸请求
            raise RuntimeError(f"HTTP {e.code}: {e.read()[:300].decode('utf-8', 'replace')}")
    return ""


def write_report(skeleton_md, pack_md, record_csv, candidates_csv=None, log_csv=None, on_delta=None):
    """返回 dict(report_md=str, record_csv=str, model=str)；任何失败返回 None。
    on_delta(text)：流式回调，收到的是截至目前的全文。"""
    global LAST_ERROR
    LAST_ERROR = ""
    if not API_KEY:
        LAST_ERROR = "AI_API_KEY 未配置"
        return None
    try:
        parts = ["# Report skeleton\n" + skeleton_md,
                 "# Analysis pack (what was prepared)\n" + pack_md,
                 "# Decision candidates (analysis_record.csv)\n" + record_csv]
        if candidates_csv:
            parts.append("# Findings candidates\n" + candidates_csv)
        if log_csv and os.environ.get("AI_WITH_LOG") == "1":
            parts.append("# Analysis log (traced numbers; truncated to first 80 KB)\n" + log_csv[:80000])
        raw = _chat_stream([{"role": "system", "content": RULES},
                            {"role": "user", "content": "\n\n".join(parts)}], on_delta)
        # 解析：===DECISIONS=== 之前是正文，之后是决策 JSON（容忍围栏）
        body, _, dj = raw.partition("===DECISIONS===")
        report = body.strip()
        dj = dj.strip()
        if dj.startswith("```"):
            dj = dj.split("\n", 1)[1] if "\n" in dj else dj[3:]
            dj = dj.rsplit("```", 1)[0]
        decisions = json.loads(dj) if dj.strip() else []
        # 把决策写回 record csv（不动原列结构；没有的列补 reason/decided_by 由调用方保证存在）
        rows = list(csv.DictReader(io.StringIO(record_csv)))
        by_id = {d["id"]: d for d in decisions}
        for r in rows:
            d = by_id.get(r.get("id"))
            if d:
                r["decision"] = d.get("decision", "")
                r["reason"] = d.get("reason", "")
                r["decided_by"] = "draft (ai)"
        buf = io.StringIO()
        w = csv.DictWriter(buf, fieldnames=rows[0].keys() if rows else ["id", "decision", "reason", "report_section", "decided_by"])
        w.writeheader()
        w.writerows(rows)
        return {"report_md": report, "record_csv": buf.getvalue(), "model": MODEL}
    except Exception as e:
        LAST_ERROR = f"{type(e).__name__}: {e}"
        return None


def ping():
    """最小调用验证 key/网络/模型。返回 (ok, 详情)。"""
    if not API_KEY:
        return False, "AI_API_KEY 未配置"
    try:
        req = urllib.request.Request(
            BASE_URL + "/chat/completions",
            data=json.dumps({"model": MODEL, "messages": [{"role": "user", "content": "reply with ok"}], "max_tokens": 5}).encode(),
            headers={"Authorization": "Bearer " + API_KEY, "Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=30).read()
        return True, f"{MODEL} @ {BASE_URL} 可用"
    except urllib.error.HTTPError as e:
        return False, f"HTTP {e.code}: {e.read()[:200].decode('utf-8', 'replace')}"
    except Exception as e:
        return False, f"{type(e).__name__}: {e}"

