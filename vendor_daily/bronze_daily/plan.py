"""Read-only historical join. Candidates are separate from released and verified units."""

import datetime as dt, re, json, csv, gzip, collections, html
from pathlib import Path
from .catalog import catalog, FM, OFF, ALIAS
from .adapters import SETS
from .access import require, BACK, FREE

FLOOR = dt.date(2026, 10, 1)


def sessions(end, calendars):
    open_dates = set()
    closed = set()
    for year in range(FLOOR.year, end.year + 1):
        o = calendars[year]
        require(
            o.get("stat") == "ok"
            and o.get("queryYear") == year
            and o["total"] == len(o["data"]) > 0,
            "CALENDAR_UNVERIFIED",
        )
        for d, name, note in o["data"]:
            date = dt.date.fromisoformat(d)
            require(date.year == year, "CALENDAR_YEAR")
            msg = name + " " + note
            if any(v in msg for v in ["開始交易", "最後交易", "補行交易", "照常交易"]):
                open_dates.add(date)
            elif any(
                v in msg
                for v in ["放假", "補假", "休市", "無交易", "停止交易", "不交易"]
            ):
                closed.add(date)
            else:
                raise ValueError("UNKNOWN_CALENDAR_EVENT")
    require(not open_dates & closed, "CALENDAR_CONFLICT")
    dates = [FLOOR + dt.timedelta(days=i) for i in range((end - FLOOR).days + 1)]
    return [
        x.isoformat()
        for x in dates
        if x in open_dates or (x.weekday() < 5 and x not in closed)
    ]


def monthly(end):
    point = dt.date(2026, 9, 1)
    out = []
    while point < end.replace(day=1):
        out.append(str(point)[:7])
        point = (point + dt.timedelta(days=32)).replace(day=1)
    return out


def releases(page, asof):
    out = {}
    for tr in re.findall(
        r"<tr\b[^>]*>(.*?)</tr>", page.decode("utf-8-sig"), re.S | re.I
    ):
        txt = html.unescape(re.sub("<[^>]+>", " ", tr))
        m = re.search(
            r"(\d{3})-(\d\d)-(\d\d)\s+(\d{3})年(\d{1,2})月份景氣概況新聞稿", txt
        )
        if not m:
            continue
        y, m, d, yr, month = map(int, m.groups())
        day = dt.date(1911 + y, m, d)
        period = str(dt.date(1911 + yr, month, 1))[:7]
        if day <= asof:
            out[period] = max(out.get(period, ""), str(day))
    require(out, "NO_RELEASE")
    return out


from .access import sha, encode, TZ, stamp
from .adapters import DAILY, date8, route
from .stock import PIN, pinned, rows
import calendar, io, zipfile, urllib.parse, http.client

CONTROL = "R3_Control_Evidence_20261217.zip"
PIN[CONTROL] = "e0cf6d542fef0ce86329c001ed2e8c14d3964654da1b920c3ea41f838686193c"
from .policy import PROFILE as RULES, DOWNLOADS, REPAIRS, GENERATIONS

CONFIG = dict(
    version=RULES,
    start=str(FLOOR),
    tz="Asia/Taipei",
    raw_authorized=False,
    source_threads=5,
    per_provider_seconds=1.5,
    drive_max_rps=24,
    attempts=DOWNLOADS,
    repair_attempts=REPAIRS,
    generations=GENERATIONS,
    max_jobs=12,
    max_hours=24,
    idle_rounds=2,
    max_job_seconds=4600,
    checkpoint_count=25,
    checkpoint_seconds=60,
    max_response_bytes=20000000,
    scope="listed,OTC,macro,existing EOD derivatives",
)


def releases_from_table(s, raw, m):
    v = json.loads(raw)
    require(v["stat"].lower() == "ok", "CALENDAR_RESPONSE")
    t = v if s == "TWSE" else v["tables"][0]
    require(
        t["fields"][0].strip() == "日期" and t["date"][:6] == m.replace("-", ""),
        "CALENDAR_MONTH",
    )
    a = [date8(r[0].strip().rstrip("*＊")) for r in t["data"]]
    require(a == sorted(set(a)) and all(x[:7] == m for x in a), "CALENDAR_DAYS")
    if "totalCount" in t:
        require(int(t["totalCount"]) == len(a), "PAGINATION")
    return a


def calendars(blob, cutoff, online=False):
    z = zipfile.ZipFile(io.BytesIO(blob))
    dates = json.loads(z.read("dates.json"))
    for line in z.read("SHA256SUMS").decode().splitlines():
        digest, n = line.split()
        require(sha(z.read(n)) == digest, "METADATA_HASH")
    asof = dt.datetime.fromisoformat(cutoff).astimezone(TZ)
    end = asof.date() - dt.timedelta(days=int(asof.hour < 21))
    c = {
        "TWSE": [],
        "TPEx": [],
        "TAIFEX": [],
        "log": [],
        "unknown": [],
        "cutoff": cutoff,
        "evidence": sha(blob),
    }
    for s, paths in [
        ("TWSE", ["tws10", "twse", "tws12"]),
        ("TPEx", ["tpx10", "tpx11", "tpx12"]),
    ]:
        for i, path in enumerate(paths):
            c[s].extend(releases_from_table(s, z.read(path + ".raw"), f"2026-{10 + i}"))
        c[s] = [t for t in c[s] if t <= str(end)]
    proof = dates["taifex"]
    require(
        "115年10月23日" in z.read("taifex_notice.raw").decode()
        and z.read("txpdf.raw").startswith(b"%PDF"),
        "FUTURES_NOTICE",
    )
    for n in range(1 + (min(end, dt.date(2026, 12, 31)) - FLOOR).days):
        d = FLOOR + dt.timedelta(days=n)
        if d.weekday() < 5 and str(d) not in proof["holidays"] + proof["exceptional"]:
            c["TAIFEX"].append(str(d))
    if end.year > 2026:
        c["unknown"].append(["TAIFEX", "REQUIRE_NEW_EXCHANGE_CALENDAR"])
    c["NDC"] = releases(z.read("ndc-news.html"), end)
    if online:

        def get(url):
            u = urllib.parse.urlsplit(url)
            conn = http.client.HTTPSConnection(u.netloc, timeout=25)
            row = dict(url=url, at=stamp(), category="CONTROL")
            c["log"].append(row)
            try:
                conn.request(
                    "GET", u.path + "?" + u.query, headers={"User-Agent": "Mozilla/5.0"}
                )
                r = conn.getresponse()
                b = r.read(2000001)
                row.update(http=r.status, bytes=len(b), sha256=sha(b))
                require(r.status == 200 and len(b) < 2000001, "METADATA_HTTP")
                return b
            finally:
                conn.close()

        try:
            news = releases(
                get(
                    "https://www.ndc.gov.tw/news9_1.aspx?n=257d28e6c2dcc0f8&sms=ec9205f763e2a607"
                ),
                end,
            )
            c["NDC"].update(news)
        except Exception:
            c["unknown"].append(["NDC", "NEWS_REFRESH_PENDING"])
        m = dt.date.fromisoformat(dates["observed_through"])
        if end > m:
            m = m.replace(day=1)
            while m <= end:
                for s, url in [
                    (
                        "TWSE",
                        "https://www.twse.com.tw/rwd/zh/afterTrading/FMTQIK?date="
                        + m.strftime("%Y%m%d"),
                    ),
                    (
                        "TPEx",
                        "https://www.tpex.org.tw/www/zh-tw/afterTrading/tradingIndex?date="
                        + urllib.parse.quote(m.strftime("%Y/%m/%d"), safe=""),
                    ),
                ]:
                    if s == "TPEx":
                        url = (
                            url.split("=")[0]
                            + "="
                            + urllib.parse.quote(m.strftime("%Y/%m/%d"), safe="")
                        )
                    try:
                        a = releases_from_table(
                            s, get(url + "&response=json"), str(m)[:7]
                        )
                        require(
                            {x for x in c[s] if x[:7] == str(m)[:7]} <= set(a),
                            "CALENDAR_REVISION",
                        )
                        c[s] = sorted(set(c[s]) | {x for x in a if x <= str(end)})
                    except Exception:
                        c["unknown"].append([s, str(m), "MONTH_UNCONFIRMED"])
                m = (m + dt.timedelta(days=32)).replace(day=1)
    c["end"] = str(end)
    return c


def disposition(s, k, f):
    if (
        f in ("CATALOG_ONLY", "FORM_ALIAS")
        or k.startswith("tick_")
        or re.search("TimeAndSales|warrant|minute|intraday|emerging", k, re.I)
    ):
        return "EXCLUDED_BY_SCOPE"
    if s == "TPEx" and k in ("prices", "institutional"):
        return "WARRANT_FILTER_REQUIRED"
    if (
        s in DAILY
        and f == "TRADING_DAY"
        or s == "MOPS"
        and f == "MONTHLY_REPORT"
        or s == "TAIFEX"
        and k in ("fut", "opt")
    ):
        return "OFFICIAL"
    if s == BACK and k == "TaiwanStockPER":
        return "CONDITIONAL"
    if s == BACK and k in SETS:
        return "MIXED_PRODUCT_REVIEW"
    if s == FREE:
        return "DERIVED"
    if s == "TDCC" and k == "distribution" or s == "NDC":
        return "HISTORICAL_SNAPSHOT_UNAVAILABLE"
    return "RELEASE_OR_UNIVERSE_UNKNOWN"


def registry():
    out = []
    for s, k, f in catalog():
        names = (
            FM[k][2]
            if s == BACK
            else {
                "TAIFEX": ["date", "contract", "expiry", "session"]
                + (["strike", "call_put"] if k == "opt" else []),
                "TDCC": ["as_of", "security", "level"],
                "NDC": ["series", "period", "vintage"],
                "MOPS": ["period", "issuer", "market", "version"],
            }.get(s, ["market", "period", "security"])
        )
        policy = disposition(s, k, f)
        out.append(
            dict(
                source=s,
                dataset=k,
                frequency=f,
                policy=policy,
                native_keys=names,
                mode=FM[k][1] if s == BACK else f,
                parser=RULES,
                units="original, require field-level proof",
                aliases=ALIAS.get(k[5:]) if k.startswith("form_") else None,
                release="native publication or confirmed session",
                revision="append; independent version required",
                universe="historical membership and applicable fields pending",
                contract=[s, k],
                required_fields="native schema and applicability review",
                version=RULES,
            )
        )
    return out


def periods(s, k, f, c):
    end = dt.date.fromisoformat(c["end"])
    m = monthly(end)
    markets = c.get(s) if s in DAILY else sorted(set(c["TWSE"]) | set(c["TPEx"]))
    if f == "TRADING_DAY":
        return markets
    if f in ("FUTURES_SESSION", "FORM_DISCOVERY", "PUBLISHED_LINK"):
        return c["TAIFEX"]
    if f in ("WEEKLY", "WEEKLY_OFFICIAL"):
        weeks = {dt.date.fromisoformat(t).isocalendar()[:2]: t for t in markets}
        return [
            v
            for v in weeks.values()
            if dt.date.fromisoformat(v)
            + dt.timedelta(days=4 - dt.date.fromisoformat(v).weekday())
            < end
        ]
    if f in ("MONTHLY", "MONTHLY_REPORT", "MONTHLY_REVISION"):
        return m
    if f in ("FILING_BY_COMPANY", "FILING"):
        return [v for v in m if v.endswith(("-03", "-06", "-09", "-12"))]
    if f in ("EVENT", "EVENT_MONTH", "SERIES", "CALENDAR"):
        return [t for t in m + [str(end)[:7]] if t >= "2026-10"]
    if f == "ANNUAL_ARCHIVE":
        return [str(y) for y in range(2026, end.year + 1)]
    return [str(end)]


def query_window(t, f):
    if len(t) == 10:
        return t, t
    if len(t) == 4:
        return t + "-01-01", t + "-12-31"
    y, m = map(int, t.split("-"))
    first = m - 2 if f in ("FILING", "FILING_BY_COMPANY") else m
    return f"{y}-{first:02}-01", f"{t}-{calendar.monthrange(y, m)[1]:02}"


def gap_fields(required, official, backer):
    if required is None:
        return "UNKNOWN", []
    gaps = sorted(set(required) - set(official) - set(backer))
    return ("NEEDED" if gaps else "NOT_NEEDED"), gaps


def version_action(previous, new_hash, authority):
    if not previous:
        return "NEW"
    if new_hash in previous:
        return "REUSED"
    return (
        "REPAIRED"
        if authority
        and authority.get("published_at")
        and authority.get("supersedes") in previous
        and authority.get("source_version")
        and authority.get("evidence_sha")
        else "CONFLICT"
    )
