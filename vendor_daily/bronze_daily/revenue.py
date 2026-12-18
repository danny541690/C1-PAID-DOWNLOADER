"""Monthly revenue is a market-period-partition report. Never pool two editions."""

import re, html, datetime as dt
from .access import require, sha, encode

MARKETS = {"sii": "上市公司", "otc": "上櫃公司"}
HEAD = [
    "公司代號",
    "公司名稱",
    "當月營收",
    "上月營收",
    "去年當月營收",
    "上月比較增減(%)",
    "去年同月增減(%)",
    "當月累計營收",
    "去年累計營收",
    "前期比較增減(%)",
    "備註",
]


def text(s):
    return re.sub(r"\s", "", html.unescape(re.sub("<[^>]*>", " ", s)))


def monthly(k, period, source, part=""):
    require(k in MARKETS and part in ("", "1"), "PARTITION")
    y, m = map(int, period.split("-"))
    plain = text(source)
    require(
        re.match(
            rf"{MARKETS[k]}{y - 1911}年0?{m}月份\(累計與當月\)營業收入統計表", plain
        )
        and "單位：千元" in plain
        and "".join(HEAD[:-1]) in plain
        and source.strip().lower().endswith("</html>"),
        "MONTH_OR_SCHEMA",
    )
    dates = set(re.findall(r"出表日期：([0-9]{3}/[0-9]{1,2}/[0-9]{1,2})", plain))
    require(len(dates) == 1, "ISSUE_DATE")
    a, b, c = map(int, dates.pop().split("/"))
    issue = dt.date(a + 1911, b, c)
    require(str(issue)[:7] > period, "ISSUE_PERIOD")
    rows = {}
    for tr in re.findall(r"<tr\b[^>]*>(.*?)</tr>", source, re.S | re.I):
        cells = [text(v) for v in re.findall(r"<td\b[^>]*>(.*?)</td>", tr, re.S | re.I)]
        # Subtotals contain th headers and 8 or 9 td cells.
        if len(cells) != 11 and (not cells or "<th" in tr.lower()):
            continue
        require(
            len(cells) == 11
            and re.fullmatch("[0-9]{4,6}", cells[0])
            and cells[1]
            and cells[0] not in rows,
            "MOPS_ISSUER",
        )
        for n in (2, 3, 4, 7, 8):
            require(
                re.fullmatch(r"-?(?:[0-9]{1,3}(?:,[0-9]{3})+|[0-9]+)", cells[n]),
                "MOPS_VALUE",
            )
        rows[cells[0]] = cells
    require(rows, "NO_ROWS")
    return dict(
        period=period,
        partition=part or "0",
        rows=len(rows),
        issued=str(issue),
        fields=HEAD,
        unit="TWD_1000",
        content_sha=sha(encode(sorted(rows.values()))),
        issuers={key: sha(encode(row)) for key, row in rows.items()},
    )
