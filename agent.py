# 市场链路调度 Agent（Railway 单文件服务）+ 上传门户
import base64, csv, hashlib, io, os, re, json, secrets, threading, time, zipfile
import httpx
from fastapi import FastAPI, File, UploadFile, Form, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse, Response, StreamingResponse

app = FastAPI(title="mi-orchestrator", version="3.2.0")

# 门户口令：设置了 PORTAL_PASSWORD 就对除 /health 外的所有路径启用 HTTP Basic 认证（用户名 PORTAL_USER，默认 admin）
PORTAL_USER = os.environ.get("PORTAL_USER", "admin")
PORTAL_PASSWORD = os.environ.get("PORTAL_PASSWORD", "")


@app.middleware("http")
async def _auth(request: Request, call_next):
    if PORTAL_PASSWORD and request.url.path != "/health":
        ok = False
        h = request.headers.get("authorization", "")
        if h.lower().startswith("basic "):
            try:
                u, _, pw = base64.b64decode(h[6:]).decode("utf-8").partition(":")
                ok = secrets.compare_digest(u.encode(), PORTAL_USER.encode()) and \
                    secrets.compare_digest(pw.encode(), PORTAL_PASSWORD.encode())
            except Exception:
                ok = False
        if not ok:
            return Response("authentication required", status_code=401,
                            headers={"WWW-Authenticate": 'Basic realm="mi-orchestrator"'})
    return await call_next(request)


SERVICES = {k: os.environ.get(f"{k.upper()}_URL", "").rstrip("/")
            for k in ("cleanse", "filter", "analyze", "aggregate", "report", "connector")}
TIMEOUT = httpx.Timeout(600.0, connect=30.0)
LOGS = {}
ALLOWED_EXT = (".txt", ".csv", ".xlsx")
STEPS = ("cleanse", "filter", "analyze", "aggregate", "report", "connector")
# 调度记录落盘（挂了 Volume 就能跨重启保留；目录不可写则只留内存）
DATA_DIR = os.environ.get("ORCH_DATA_DIR", "/data/orchestrator")
try:
    os.makedirs(DATA_DIR, exist_ok=True)
except OSError:
    DATA_DIR = ""
PORTAL = open(os.path.join(os.path.dirname(__file__), "portal.html"), encoding="utf-8").read()


def _ext_ok(upload, label, allowed=ALLOWED_EXT):
    if upload and upload.filename and not upload.filename.lower().endswith(allowed):
        raise HTTPException(400, f"{label} 仅支持 {' / '.join(e[1:] for e in allowed)}，收到: {upload.filename}")


def _rid(run_id):
    """run_id 会成为各步骤服务磁盘上的目录名，只放行安全字符。"""
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,99}", run_id or "") or ".." in run_id:
        raise HTTPException(400, "run_id 只能用字母、数字、'.'、'-'、'_'（不超过 100 个字符）")
    return run_id


def _fname(name, default):
    return os.path.basename((name or default).replace("\\", "/")) or default


def _csv_rows(data):
    """.csv / .txt 解码并切成行（自动识别编码与分隔符）。"""
    for enc in ("utf-8-sig", "utf-16", "gb18030", "latin-1"):
        try:
            text = data.decode(enc)
            break
        except UnicodeError:
            continue
    head = text[:20000]
    try:
        dialect = csv.Sniffer().sniff(head, delimiters=",\t;|")
    except csv.Error:
        dialect = csv.excel_tab if "\t" in head.split("\n", 1)[0] else csv.excel
    return [[c if c != "" else None for c in row] for row in csv.reader(io.StringIO(text, newline=""), dialect)]


def _xlsx_bytes(sheets):
    """[(sheet 名, 行列表)] → xlsx 字节。"""
    from openpyxl import Workbook
    wb = Workbook(write_only=True)
    for title, rows in sheets:
        ws = wb.create_sheet(title[:31])
        for row in rows:
            ws.append(row)
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _as_xlsx(name, data):
    """清洗引擎只读 Excel：.csv / .txt 关键词导出在这里转成 .xlsx 再下发（单元格保持原文，交给引擎解析）。"""
    name = _fname(name, "keywords.xlsx")
    if name.lower().endswith(".xlsx"):
        return name, data
    rows = _csv_rows(data)
    if len(rows) < 2:
        raise HTTPException(400, f"{name} 里没有数据行（需要表头 + 至少一行）")
    return os.path.splitext(name)[0] + ".xlsx", _xlsx_bytes([("Sheet1", rows)])


# ---------------------------------------------------------------------------------
# 文件归类：一批文件里哪些是关键词导出、哪些是 Google Trends 导出（按表头判断，不靠文件名）
# ---------------------------------------------------------------------------------
G_TIME = ("time", "day", "week", "month", "date")
G_REGION = ("region", "subregion", "city", "metro", "dma")
G_RELATED = ("query", "topic")
G_LABEL = {"time_series": "时间序列", "region": "地区分布", "query": "相关查询", "topic": "相关主题", "workbook": "整本工作簿"}


def _name_month(name):
    """文件名里的 YYYYMM（与清洗引擎 C13 同一条规则）→ 'YYYY-MM'；没有则 None。"""
    m = re.search(r"(20\d{2})(0[1-9]|1[0-2])(?!\d)", os.path.basename(name or ""))
    return f"{m.group(1)}-{m.group(2)}" if m else None


def _period(raw, kw_name):
    """period 容错：2026_12 / 2026/12 / 2026.12 / 202612 / 2026年12月 都按 2026-12；留空则取文件名里的 YYYYMM。"""
    raw = (raw or "").strip()
    if not raw:
        p = _name_month(kw_name)
        if not p:
            raise HTTPException(400, f"period 没填，文件名 {kw_name} 里也没有 YYYYMM：请填 period（如 2026-12）")
        return p
    m = re.fullmatch(r"(20\d{2})\s*[-_/.年 ]?\s*(0?[1-9]|1[0-2])\s*月?", raw)
    if not m:
        raise HTTPException(400, f"period 要写成 YYYY-MM（如 2026-12），收到: {raw}")
    return f"{m.group(1)}-{int(m.group(2)):02d}"


def _read_table(name, data, limit=None):
    """读第一张表：返回 (行列表, sheet 名列表)。limit 只读前几行（归类时用）。"""
    if name.lower().endswith(".xlsx"):
        from openpyxl import load_workbook
        try:
            wb = load_workbook(io.BytesIO(data), read_only=True, data_only=True)
        except Exception as e:
            raise HTTPException(400, f"{name} 不是可读的 xlsx 工作簿: {type(e).__name__}")
        try:
            rows = []
            for row in wb.worksheets[0].iter_rows(values_only=True):
                rows.append(list(row))
                if limit and len(rows) >= limit:
                    break
            return rows, list(wb.sheetnames)
        finally:
            wb.close()
    rows = _csv_rows(data)
    return (rows[:limit] if limit else rows), ["Sheet1"]


def _header_at(rows):
    """表头 = 前几行里第一个至少两格有内容的行（旧版 Google 导出表头前有说明行）。"""
    for i, r in enumerate(rows[:6]):
        if sum(1 for c in r if c is not None and str(c).strip()) >= 2:
            return i
    return None


def _sniff(name, data):
    """一份文件是什么：keywords（关键词导出）/ google（Google Trends 导出）/ unknown。"""
    name = _fname(name, "upload")
    rows, sheets = _read_table(name, data, limit=8)
    info = {"file": name, "kind": "unknown", "period_from_name": _name_month(name)}
    hi = _header_at(rows)
    if hi is None:
        info["note"] = "没读到表头"
        return info
    head = [str(c).strip() if c is not None else "" for c in rows[hi]]
    h0 = head[0].lower()
    if "Keyword" in head and "Monthly Searches" in head:
        info["kind"] = "keywords"
    elif len(sheets) > 1 and any("time" in s.lower() for s in sheets):
        info.update(kind="google", table="workbook", period_from_name=None)
    elif h0 in G_TIME or h0 in G_REGION or h0 in G_RELATED:
        table = "time_series" if h0 in G_TIME else "region" if h0 in G_REGION else h0
        info.update(kind="google", table=table, period_from_name=None)
        if table in ("time_series", "region") and len(head) > 1:
            info["term"] = head[1]
        if table in G_RELATED:
            low = name.lower()
            info["rank"] = "rising" if "rising" in low else "top" if "top" in low else ""
    else:
        info["note"] = "表头既不像关键词导出，也不像 Google Trends 导出；按关键词文件处理"
    if info["kind"] == "google":
        info["label"] = G_LABEL[info["table"]]
    return info


def _window(name):
    """Google 导出文件名里的 地区 + 起止日期（同一次拉取的各张表靠它配对）。"""
    m = re.search(r"_([A-Za-z]{2}(?:-[A-Za-z0-9]+)?)_(\d{8})-\d{4}_(\d{8})-\d{4}", name)
    return (m.group(1).upper(), m.group(2), m.group(3)) if m else None


def _cell(v):
    """csv 里的数字串写成数字（'<1'、百分号、日期等原样留给引擎解析）。"""
    if isinstance(v, str) and re.fullmatch(r"-?\d+(\.\d+)?", v.strip()):
        return float(v) if "." in v else int(v)
    return v


def _google_pulls(files):
    """把一批 Google Trends 导出拼成清洗引擎要的工作簿：一次拉取 = 一本（time_series 表 + 该次拉取的地区 / 相关查询 / 相关主题表）。
    返回 ([(文件名, xlsx 字节)], 说明)。没有 time_series 的表引擎用不上，列进 ignored。"""
    pulls, loose, ignored, seen = [], [], [], set()
    for name, data in files:
        name = _fname(name, "google")
        h = hashlib.sha1(data).hexdigest()
        if h in seen:
            ignored.append({"file": name, "reason": "与本批另一个文件内容完全相同"})
            continue
        seen.add(h)
        info = _sniff(name, data)
        if info["kind"] != "google":
            ignored.append({"file": name, "reason": "不是 Google Trends 导出"})
            continue
        if info["table"] == "workbook":
            pulls.append({"file": name, "bytes": data, "window": _window(name), "term": None, "tables": ["workbook"]})
            continue
        rows, _ = _read_table(name, data)
        hi = _header_at(rows)
        rows = [[_cell(c) for c in r] for r in rows[hi:] if any(c is not None and str(c).strip() for c in r)]
        if len(rows) < 2:
            ignored.append({"file": name, "reason": "没有数据行"})
            continue
        if info["table"] == "time_series":
            pulls.append({"file": os.path.splitext(name)[0] + ".xlsx", "window": _window(name), "term": info.get("term"),
                          "sheets": [("time_series", rows)], "tables": ["time_series"], "sources": [name]})
        else:
            sheet = "by_region" if info["table"] == "region" else \
                f"{info.get('rank') or 'related'}_{'queries' if info['table'] == 'query' else 'topics'}"
            loose.append((name, sheet, rows))
    for name, sheet, rows in loose:
        open_pulls = [p for p in pulls if "sheets" in p]
        target = next((p for p in open_pulls if p["window"] and p["window"] == _window(name)), None) or \
            (open_pulls[0] if open_pulls else None)
        if not target:
            ignored.append({"file": name, "reason": "本批没有 time_series 文件：单独的地区 / 相关表引擎用不上"})
            continue
        used, title, k = {t for t, _ in target["sheets"]}, sheet, 2
        while title in used:
            title, k = f"{sheet}_{k}", k + 1
        target["sheets"].append((title, rows))
        target["tables"].append(title)
        target["sources"].append(name)
    out = [(p["file"], p["bytes"] if "bytes" in p else _xlsx_bytes(p["sheets"])) for p in pulls]
    report = {"pulls": [{"file": p["file"], "term": p["term"], "tables": p["tables"], "from": p.get("sources", [p["file"]])}
                        for p in pulls], "ignored": ignored}
    return out, report


def _merge_keyword_exports(items):
    """一次拉取的分页导出（卖家精灵每 ~2000 行拆一个文件）合并为一个工作簿：
    首文件表头为准，其余按列名对齐（缺的列留空）；追加 source_file 列保留血统（引擎 C02 会把它列为 unknown 列丢弃，trace 里可见）。"""
    from openpyxl import load_workbook
    headers, rows, per_file = None, [], []
    for name, data in items:
        name, data = _as_xlsx(name, data)
        wb = load_workbook(io.BytesIO(data), read_only=True, data_only=True)
        ws = wb[wb.sheetnames[0]]
        it = ws.iter_rows(values_only=True)
        try:
            hdr = [str(c).strip() if c is not None else "" for c in next(it)]
        except StopIteration:
            wb.close()
            raise HTTPException(400, f"{name} 是空的（没有表头）")
        if headers is None:
            headers = hdr
        pos = {h: i for i, h in enumerate(hdr)}
        n = 0
        for r in it:
            if all(v is None for v in r):
                continue
            rows.append([r[pos[h]] if h in pos and pos[h] < len(r) else None for h in headers] + [name])
            n += 1
        per_file.append((name, n))
        wb.close()
    base = os.path.splitext(_fname(items[0][0], "keywords.xlsx"))[0]
    merged_name = f"{base}__merged{len(items)}files.xlsx"
    return merged_name, _xlsx_bytes([("Sheet1", [headers + ["source_file"]] + rows)]), per_file


def _intake(keywords, period, trends):
    """/run 与 /run_chain 共用：关键词文件（一份或同一次拉取的多个分页）转/并 xlsx、period 定值、Google 文件拼成拉取工作簿。"""
    items = [(f.filename, f.file.read()) for f in keywords if f and f.filename]
    if not items:
        raise HTTPException(400, "没有关键词文件")
    for n, raw in items:
        info = _sniff(n or "keywords.xlsx", raw)
        if info["kind"] == "google":
            raise HTTPException(400, f"{info['file']} 是 Google Trends 导出（{info['label']}），不是关键词导出："
                                     "把它和关键词导出一起上传即可（门户会自动归类；API 里放进 trends 字段）")
    merged_files = None
    if len(items) == 1:
        kw_name, kw_bytes = _as_xlsx(items[0][0], items[0][1])
    else:
        # 分页守卫：文件名里带了月份就必须全部一致，否则不是同一次拉取，拒绝合并
        months = {m for m in (_name_month(n) for n, _ in items) if m}
        if len(months) > 1:
            raise HTTPException(400, "这些关键词文件月份不一致（" + "、".join(sorted(months)) +
                                     "），不像同一次拉取的分页，已拒绝合并：请分开上传")
        kw_name, kw_bytes, merged_files = _merge_keyword_exports(items)
    g = [(t.filename, t.file.read()) for t in (trends or []) if t and t.filename]
    for n, _ in g:
        if not n.lower().endswith(ALLOWED_EXT):
            raise HTTPException(400, f"trends 仅支持 {' / '.join(e[1:] for e in ALLOWED_EXT)}，收到: {n}")
    pulls, report = _google_pulls(g) if g else ([], None)
    return kw_name, kw_bytes, _period(period, kw_name), pulls, report, merged_files


def _post(client, step, path, **kw):
    """调一步；连不上 / 超时给出可读的 502，而不是裸 500。"""
    try:
        return client.post(f"{_need(step)}{path}", **kw)
    except httpx.TimeoutException:
        raise HTTPException(504, f"{step} 超时（>{int(TIMEOUT.read)}s）未返回")
    except httpx.HTTPError as e:
        raise HTTPException(502, f"{step} 服务连不上（检查 {step.upper()}_URL 与该服务是否在线）: {type(e).__name__}: {e}")


def _json(resp, step):
    try:
        return resp.json()
    except ValueError:
        raise HTTPException(502, f"{step} 返回的不是 JSON（HTTP {resp.status_code}）: {resp.text[:800]}")


def _remember(run_id, rec):
    LOGS[run_id] = rec
    if DATA_DIR:
        try:
            with open(os.path.join(DATA_DIR, f"{run_id}.json"), "w", encoding="utf-8") as f:
                json.dump(rec, f, ensure_ascii=False, indent=2)
        except OSError:
            pass
    return rec


def _need(name):
    url = SERVICES.get(name)
    if not url:
        raise HTTPException(500, f"环境变量 {name.upper()}_URL 未配置")
    return url


def _check(resp, step):
    if resp.status_code != 200:
        raise HTTPException(502, f"{step} HTTP {resp.status_code}: {resp.text[:800]}")
    j = _json(resp, step)
    status = j.get("status")
    if status and status != "complete":
        raise HTTPException(422, f"{step} stopped: {j.get('tail', j)}"[:1500])
    return j


def _download(client, base, run_id):
    try:
        r = client.get(f"{base}/runs/{run_id}/download")
    except httpx.HTTPError as e:
        raise HTTPException(502, f"download {run_id} from {base}: {type(e).__name__}: {e}")
    if r.status_code != 200:
        raise HTTPException(502, f"download {run_id} from {base}: HTTP {r.status_code}")
    return r.content


def _reviews(digest):
    return [dict(file=r.get("review_file"), rows=r.get("rows"), needs_review=r.get("needs_review"))
            for r in digest.get("reviews", [])]


def run_pipeline(run_id, keywords_bytes, keywords_name, period, country, platform,
                 market, seed, definition_bytes, definition_name, pulls=(), google=None):
    rec = {"run_id": run_id, "keywords_file": keywords_name, "period": period, "steps": [],
           "started": time.strftime("%Y-%m-%d %H:%M:%S")}
    if google:
        rec["google"] = google
    with httpx.Client(timeout=TIMEOUT) as c:
        r = _post(c, "cleanse", "/run",
                   files=[("keywords", (keywords_name, keywords_bytes))] + [("trends", (n, b)) for n, b in pulls],
                   data={"run_id": run_id, "period": period, "country": country, "platform": platform})
        d = _check(r, "cleanse")
        if pulls and "trends_combined.csv" not in {f.get("file") for f in d.get("files", [])}:
            # 旧版 cleanse 服务不认 trends 字段，会悄悄丢掉：明说，不装作用上了
            rec["google"]["warning"] = "cleanse 产物里没有 trends_combined.csv：Google 数据没有进入本次运行（cleanse 服务需要更新到支持 trends 的版本）"
        rec["steps"].append({"step": "cleanse", "status": d.get("status"), "reviews": _reviews(d)})
        z = _download(c, SERVICES["cleanse"], run_id)

        data = {"run_id": run_id}
        files = {"step1": ("step1.zip", z)}
        if definition_bytes:
            files["definition"] = (definition_name, definition_bytes)
        else:
            data.update({"market": market, "seed": seed})
        r = _post(c, "filter", "/run", files=files, data=data)
        d = _check(r, "filter")
        rec["steps"].append({"step": "filter", "status": d.get("status"),
                             "registry": d.get("registry"), "reviews": _reviews(d)})
        z2 = _download(c, SERVICES["filter"], run_id)

        if not definition_bytes:
            with zipfile.ZipFile(io.BytesIO(z2)) as zf:
                cand = [n for n in zf.namelist()
                        if n.endswith(".xlsx") and os.path.basename(n).lower().startswith("definition")]
                if not cand:
                    raise HTTPException(422, "filter 产物里没找到 definition 工作簿（filter 服务需要更新到带 definition 的版本）；"
                                             "或直接上传 definition 文件")
                definition_name, definition_bytes = cand[0], zf.read(cand[0])

        r = _post(c, "analyze", "/run",
                   files={"step2": ("step2.zip", z2),
                          "definition": (definition_name, definition_bytes)},
                   data={"run_id": run_id})
        d = _check(r, "analyze")
        rec["steps"].append({"step": "analyze", "status": d.get("status"), "reviews": _reviews(d)})
        z3 = _download(c, SERVICES["analyze"], run_id)

        r = _post(c, "aggregate", "/run", files={"step3": ("step3.zip", z3)},
                   data={"run_id": run_id})
        d = _check(r, "aggregate")
        rec["steps"].append({"step": "aggregate", "status": d.get("status"), "reviews": _reviews(d)})
        z4 = _download(c, SERVICES["aggregate"], run_id)

        r = _post(c, "report", "/base", files={"step4": ("step4.zip", z4)},
                   data={"run_id": run_id})
        d = _check(r, "report base")
        rec["steps"].append({"step": "report_base", "status": d.get("status"), "reviews": _reviews(d)})
        z5 = _download(c, SERVICES["report"], run_id)

        with zipfile.ZipFile(io.BytesIO(z5)) as zf:
            names = {os.path.basename(n): n for n in zf.namelist()
                     if "/5_analysis/" in n.replace("\\", "/") or n.startswith("5_analysis/")}
            def grab(base_name):
                n = names.get(base_name)
                return (base_name, zf.read(n)) if n else None
            report = grab("report_skeleton.md") or grab("report.md")
            log = grab("analysis_log.csv")
            record = grab("analysis_record.csv")
            candidates = grab("findings_candidates.csv")
            pack = grab("analysis_pack.md")
        if not report or not log:
            raise HTTPException(422, "report 产物缺少 report_skeleton.md/report.md 或 analysis_log.csv")

        # AI 写手：默认跑完不自动写（数据先由人复核）；门户确认后走 POST /runs/{run_id}/write_report。
        # 设环境变量 AI_AUTO=1 可恢复"跑完自动写"。
        ai = None
        ai_err = ""
        if os.environ.get("AI_AUTO", "") != "1":
            rec["ai_writer"] = {"status": "awaiting_confirm",
                                "note": "链路已跑完，数据待人复核；确认后点门户上的「生成 AI 报告」"}
        try:
            if os.environ.get("AI_AUTO", "") != "1":
                raise RuntimeError("awaiting confirm")
            import ai_writer
            ai = ai_writer.write_report(
                report[1].decode("utf-8", "replace"),
                (pack[1].decode("utf-8", "replace") if pack else ""),
                (record[1].decode("utf-8", "replace") if record else "id,decision,reason,report_section,decided_by\n"),
                (candidates[1].decode("utf-8", "replace") if candidates else None),
                log[1].decode("utf-8", "replace"))
            ai_err = getattr(ai_writer, "LAST_ERROR", "")
        except Exception as e:
            ai = None
            ai_err = f"{type(e).__name__}: {e}"
        if rec.get("ai_writer", {}).get("status") == "awaiting_confirm":
            pass  # 人工确认制：本轮不写稿
        elif ai:
            report = ("report.md", ai["report_md"].encode("utf-8"))
            record = ("analysis_record.csv", ai["record_csv"].encode("utf-8"))
            rec["ai_writer"] = {"status": "written", "model": ai["model"],
                                "note": "决策全部为 draft (ai)，owner 签字后才可交付"}
            if DATA_DIR:
                try:
                    with open(os.path.join(DATA_DIR, f"{run_id}_report_draft.md"), "w", encoding="utf-8") as f:
                        f.write(ai["report_md"])
                except OSError:
                    pass
        else:
            rec["ai_writer"] = {"status": "skipped",
                                "note": "未配置 AI_API_KEY 或调用失败，报告待人工填写" + (f"；错误：{ai_err}" if ai_err else "")}

        files = {"report": report, "log": log}
        if record:
            files["record"] = record
        if candidates:
            files["candidates"] = candidates
        r = _post(c, "report", "/check", files=files, data={"strict": "true"})
        if r.status_code != 200:
            raise HTTPException(502, f"report check HTTP {r.status_code}: {r.text[:800]}")
        j = _json(r, "report check")
        rec["check"] = {"passed": j.get("passed"), "strict": True,
                        "output": (j.get("output") or "")[:2000]}

    # 步骤服务只在私网里，链接一律走本服务的转发口（浏览器可直接点开）
    rec["summaries"] = {s: f"/runs/{run_id}/{s}/summary" for s in
                        ("cleanse", "filter", "analyze", "aggregate", "report") if SERVICES.get(s)}
    rec["final_zip"] = f"/runs/{run_id}/report/download"
    rec["verdict"] = ("OK：严格校验通过，可交付" if rec["check"]["passed"] else
                      "链路已跑完，报告尚不可交付：骨架待填写、候选决策待 owner 签名（明细见 check.output）")
    return _remember(run_id, rec)


@app.get("/runs/{run_id}/ai_report", response_class=PlainTextResponse)
def ai_report(run_id: str):
    p = os.path.join(DATA_DIR or "", f"{run_id}_report_draft.md")
    if not DATA_DIR or not os.path.exists(p):
        raise HTTPException(404, "no ai report draft (AI writer not run or failed)")
    return open(p, encoding="utf-8").read()


@app.get("/ai_ping")
def ai_ping():
    """验证 AI 配置：不动链路，直接试一次最小调用。"""
    import ai_writer
    ok, detail = ai_writer.ping()
    return {"ok": ok, "detail": detail, "model": ai_writer.MODEL, "base_url": ai_writer.BASE_URL}


def _report_materials(run_id):
    """从 report 服务拉回最终累积 zip，取写报告所需的材料。"""
    base = SERVICES.get("report")
    if not base:
        raise HTTPException(500, "REPORT_URL 未配置")
    with httpx.Client(timeout=TIMEOUT) as c:
        z = _download(c, base, run_id)
    with zipfile.ZipFile(io.BytesIO(z)) as zf:
        names = {os.path.basename(n): n for n in zf.namelist()
                 if "/5_analysis/" in n.replace("\\", "/") or n.startswith("5_analysis/")}
        def grab(b):
            n = names.get(b)
            return zf.read(n) if n else None
        return {k: grab(k) for k in ("report_skeleton.md", "report.md", "analysis_pack.md",
                                     "analysis_record.csv", "findings_candidates.csv", "analysis_log.csv")}


WRITER_JOBS = {}


def _write_report_job(run_id):
    """后台写稿：任何异常都落进 WRITER_JOBS，不让请求吊死。"""
    try:
        import ai_writer
        m = _report_materials(run_id)
        skeleton = m.get("report_skeleton.md") or m.get("report.md")
        log = m.get("analysis_log.csv")
        if not skeleton or not log:
            WRITER_JOBS[run_id] = {"status": "failed", "detail": "找不到该运行的报告材料（run_id 不存在或第 5 步未跑）"}
            return
        live_path = os.path.join(DATA_DIR, f"{run_id}_report_live.md") if DATA_DIR else None

        def _on_delta(text):
            visible = text.partition("===DECISIONS===")[0]
            WRITER_JOBS[run_id] = {"status": "running", "chars": len(visible)}
            if live_path:
                try:
                    with open(live_path, "w", encoding="utf-8") as f:
                        f.write(visible)
                except OSError:
                    pass

        ai = ai_writer.write_report(
            skeleton.decode("utf-8", "replace"),
            (m.get("analysis_pack.md") or b"").decode("utf-8", "replace"),
            (m.get("analysis_record.csv") or b"id,decision,reason,report_section,decided_by\n").decode("utf-8", "replace"),
            (m.get("findings_candidates.csv") or b"").decode("utf-8", "replace") or None,
            log.decode("utf-8", "replace"), on_delta=_on_delta)
        if not ai:
            WRITER_JOBS[run_id] = {"status": "failed", "detail": "AI 写稿失败：" + (ai_writer.LAST_ERROR or "未知原因")}
            return
        if DATA_DIR:
            try:
                with open(os.path.join(DATA_DIR, f"{run_id}_report_draft.md"), "w", encoding="utf-8") as f:
                    f.write(ai["report_md"])
                with open(os.path.join(DATA_DIR, f"{run_id}_record_draft.csv"), "w", encoding="utf-8") as f:
                    f.write(ai["record_csv"])
            except OSError:
                pass
        check = None
        try:
            with httpx.Client(timeout=TIMEOUT) as c:
                files = {"report": ("report.md", ai["report_md"].encode("utf-8")),
                         "log": ("analysis_log.csv", log),
                         "record": ("analysis_record.csv", ai["record_csv"].encode("utf-8"))}
                if m.get("findings_candidates.csv"):
                    files["candidates"] = ("findings_candidates.csv", m["findings_candidates.csv"])
                r = _post(c, "report", "/check", files=files, data={"strict": "true"})
                if r.status_code == 200:
                    check = _json(r, "report check")
        except Exception:
            check = None
        WRITER_JOBS[run_id] = {"status": "written", "model": ai["model"],
                               "report_url": f"/runs/{run_id}/report",
                               "note": "决策全部为 draft (ai)，owner 签字后才可交付",
                               "check": {"passed": (check or {}).get("passed"),
                                         "output": ((check or {}).get("output") or "")[:2000]}}
    except Exception as e:
        WRITER_JOBS[run_id] = {"status": "failed", "detail": f"{type(e).__name__}: {e}"[:400]}


@app.post("/runs/{run_id}/write_report")
def write_report(run_id: str):
    """启动后台写稿（立即返回）。状态走 GET 同名接口轮询。"""
    _rid(run_id)
    cur = WRITER_JOBS.get(run_id, {})
    if cur.get("status") == "running":
        return {"status": "running"}
    if cur.get("status") == "written":
        return cur
    WRITER_JOBS[run_id] = {"status": "running"}
    threading.Thread(target=_write_report_job, args=(run_id,), daemon=True).start()
    return {"status": "running"}


@app.get("/runs/{run_id}/write_report")
def write_report_status(run_id: str):
    _rid(run_id)
    j = WRITER_JOBS.get(run_id)
    if not j and DATA_DIR and os.path.exists(os.path.join(DATA_DIR, f"{run_id}_report_draft.md")):
        return {"status": "written", "report_url": f"/runs/{run_id}/report", "note": "（重启前生成的草稿）"}
    return j or {"status": "idle"}


def _md_html(md):
    """极简 Markdown 渲染（标题/加粗/列表/表格），不引外部依赖。"""
    import html as _h
    def inline(t):
        return re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", _h.escape(t))
    out, in_table, tag = [], False, "td"
    for line in md.splitlines():
        st = line.strip()
        if st.startswith("|") and st.endswith("|"):
            cells = [inline(c.strip()) for c in st.strip("|").split("|")]
            if all(set(c) <= set(":- ") for c in cells):
                continue
            if not in_table:
                out.append("<table>"); in_table, tag = True, "th"
            out.append("<tr>" + "".join(f"<{tag}>{c}</{tag}>" for c in cells) + "</tr>")
            tag = "td"
            continue
        if in_table:
            out.append("</table>"); in_table = False
        if st.startswith("### "):
            out.append(f"<h3>{inline(st[4:])}</h3>")
        elif st.startswith("## "):
            out.append(f"<h2>{inline(st[3:])}</h2>")
        elif st.startswith("# "):
            out.append(f"<h1>{inline(st[2:])}</h1>")
        elif st.startswith("- "):
            out.append(f"<li>{inline(st[2:])}</li>")
        elif st:
            out.append(f"<p>{inline(st)}</p>")
    if in_table:
        out.append("</table>")
    return "\n".join(out)


@app.get("/runs/{run_id}/report_live", response_class=PlainTextResponse)
def report_live(run_id: str):
    """写稿过程中的实时 markdown（边写边出）。"""
    _rid(run_id)
    p = os.path.join(DATA_DIR or "", f"{run_id}_report_live.md")
    if not DATA_DIR or not os.path.exists(p):
        return ""
    return open(p, encoding="utf-8").read()


@app.get("/runs/{run_id}/report", response_class=HTMLResponse)
def report_page(run_id: str):
    """AI 报告草稿的阅读页面（排版后的 HTML，不是 JSON）。"""
    _rid(run_id)
    p = os.path.join(DATA_DIR or "", f"{run_id}_report_draft.md")
    if not DATA_DIR or not os.path.exists(p):
        raise HTTPException(404, "还没有报告草稿：先在门户点「生成 AI 报告」")
    body = _md_html(open(p, encoding="utf-8").read())
    return ("<!doctype html><meta charset='utf-8'><title>报告草稿 " + run_id + "</title>"
            "<style>body{max-width:860px;margin:40px auto;padding:0 20px;font-family:-apple-system,'PingFang SC','Microsoft YaHei',sans-serif;line-height:1.7;color:#1c1c1e}"
            "table{border-collapse:collapse;margin:12px 0}td,th{border:1px solid #ccc;padding:4px 10px;font-size:14px}"
            "li{margin:4px 0}.bar{background:#fff8e6;border:1px solid #f0c36d;padding:10px 14px;border-radius:8px;font-size:13px;margin-bottom:24px}</style>"
            f"<div class='bar'>AI 草稿（决策全部为 draft，owner 签字后才可交付）· run_id: {run_id} · "
            f"<a href='/runs/{run_id}/ai_report'>下载 Markdown</a></div>" + body)


@app.get("/", response_class=HTMLResponse)
def portal():
    return PORTAL


@app.get("/health")
def health():
    return {"status": "ok", "configured": {k: bool(v) for k, v in SERVICES.items()}}


@app.get("/runs/{run_id}")
def get_run(run_id: str):
    _rid(run_id)
    if run_id in LOGS:
        return LOGS[run_id]
    p = os.path.join(DATA_DIR, f"{run_id}.json") if DATA_DIR else ""
    if p and os.path.exists(p):
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    raise HTTPException(404, "没有这个 run 的调度记录")


@app.get("/runs/{run_id}/{step}/summary", response_class=PlainTextResponse)
def step_summary(run_id: str, step: str):
    return _proxy(run_id, step, "summary")


@app.get("/runs/{run_id}/{step}/digest")
def step_digest(run_id: str, step: str):
    return _proxy(run_id, step, "digest")


@app.get("/runs/{run_id}/{step}/download")
def step_download(run_id: str, step: str):
    return _proxy(run_id, step, "download")


def _proxy(run_id, step, what):
    """把私网里步骤服务的 summary / digest / 累积 zip 转发给浏览器。"""
    _rid(run_id)
    if step not in STEPS:
        raise HTTPException(404, f"没有这个步骤: {step}")
    url = f"{_need(step)}/runs/{run_id}/{what}"
    client = httpx.Client(timeout=TIMEOUT)
    try:
        r = client.send(client.build_request("GET", url), stream=True)
    except httpx.HTTPError as e:
        client.close()
        raise HTTPException(502, f"{step} 服务连不上: {type(e).__name__}: {e}")
    if r.status_code != 200:
        r.close(); client.close()
        raise HTTPException(404 if r.status_code == 404 else 502,
                            f"{step} 没有 {run_id} 的 {what}（HTTP {r.status_code}；未挂 Volume 时服务重启后产物即清）")

    def body():
        try:
            yield from r.iter_bytes()
        finally:
            r.close(); client.close()
    headers = {}
    if what == "download":
        headers["Content-Disposition"] = r.headers.get("content-disposition") or f'attachment; filename="{run_id}_{step}.zip"'
    return StreamingResponse(body(), media_type=r.headers.get("content-type", "application/octet-stream"), headers=headers)


@app.post("/inspect")
def inspect(file: UploadFile):
    """门户选完文件就问一下：这份是关键词导出还是 Google Trends 导出、文件名里有没有月份。"""
    _ext_ok(file, "file")
    return _sniff(file.filename, file.file.read())


@app.post("/run")
def run(keywords: list[UploadFile] = File(...), run_id: str = Form(...), period: str = Form(""),
        country: str = Form(...), platform: str = Form(...),
        market: str = Form(""), seed: str = Form(""), definition: UploadFile | None = None,
        trends: list[UploadFile] | None = File(None)):
    _rid(run_id); _ext_ok(definition, "definition", (".xlsx",))
    for _k in keywords:
        _ext_ok(_k, "keywords")
    if definition and not definition.filename:
        definition = None
    if not definition and not market:
        raise HTTPException(400, "给 definition 文件，或给已注册 market（+seed）")
    kw_name, kw_bytes, period, pulls, google, merged_files = _intake(keywords, period, trends)
    rec = run_pipeline(run_id, kw_bytes, kw_name, period, country, platform,
                        market, seed,
                        definition.file.read() if definition else None,
                        _fname(definition.filename, "definition.xlsx") if definition else None,
                        pulls, google)
    if merged_files:
        rec["merged_keyword_files"] = [{"file": n, "rows": r} for n, r in merged_files]
        _remember(run_id, rec)
    return rec


@app.post("/run_chain")
def run_chain(keywords: list[UploadFile] = File(...), run_id: str = Form(...), period: str = Form(""),
              country: str = Form(...), platform: str = Form(...),
              market: str = Form(""), seed: str = Form(""), definition: UploadFile | None = None,
              resume: bool = Form(False), allow_shard: bool = Form(False),
              trends: list[UploadFile] | None = File(None)):
    _rid(run_id); _ext_ok(definition, "definition", (".xlsx",))
    for _k in keywords:
        _ext_ok(_k, "keywords")
    if definition and not definition.filename:
        definition = None
    if not definition and not market:
        raise HTTPException(400, "给 definition 文件，或给已注册 market（+seed）")
    kw_name, kw_bytes, period, pulls, google, merged_files = _intake(keywords, period, trends)
    data = {"run_id": run_id, "period": period, "country": country, "platform": platform,
            "resume": str(resume).lower(), "allow_shard": str(allow_shard).lower()}
    files = [("keywords", (kw_name, kw_bytes))] + [("trends", (n, b)) for n, b in pulls]
    if definition:
        files.append(("definition", (_fname(definition.filename, "definition.xlsx"), definition.file.read())))
    else:
        data.update({"market": market, "seed": seed})
    with httpx.Client(timeout=TIMEOUT) as c:
        r = _post(c, "connector", "/run_chain", files=files, data=data)
    if r.status_code != 200:
        raise HTTPException(502, f"connector HTTP {r.status_code}: {r.text[:1200]}")
    result = _json(r, "connector")
    ok = bool(result.get("ok", True)) if isinstance(result, dict) else False
    rec = {"run_id": run_id, "via": "connector", "keywords_file": kw_name, "period": period, "ok": ok, "result": result}
    if google:
        rec["google"] = google
    if ok:
        rec["summary"] = f"/runs/{run_id}/connector/summary"
        rec["final_zip"] = f"/runs/{run_id}/connector/download"
    else:
        rec["verdict"] = "链路未跑完：" + str(result.get("error") or f"停在 {result.get('stopped_at', '?')}"
                                        if isinstance(result, dict) else result)[:600]
    _remember(run_id, rec)
    # 链路被拦下 / 中途停下不是成功：用 422 返回，门户与脚本都能据此判红
    return rec if ok else JSONResponse(rec, status_code=422)
