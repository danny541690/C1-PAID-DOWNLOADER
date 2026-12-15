import hashlib
import io
import json
import unittest
import zipfile

from bronzeqa.refetch import is_allowed_url, refetch


def meta(data, source="TPEx", name="OTC_DAILY_QUOTES_05.json", kind="plain"):
    return dict(source=source, stored_sha256=hashlib.sha256(data).hexdigest(), stored_bytes=len(data),
                relative_path=f"2024/{source}/2024-06/{name}", folder_period="2024-06", archive_kind=kind)


def quote(date="20240605", price="10"):
    return json.dumps({"stat": "ok", "date": date, "tables": [{"fields": ["代號", "收盤"],
                                                              "data": [["4201", price]]}]}).encode()


URL = "https://www.tpex.org.tw/www/zh-tw/afterTrading/dailyQuotes?date=2024%2F06%2F05&response=json"


def archive(url=URL, count=1):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("file.json", quote())
        r = dict(file="file.json", source="TPEx", period="2024-06-05", month="2024-06", url=url,
                 sha256=hashlib.sha256(quote()).hexdigest(), category="prices", bytes=len(quote()))
        z.writestr("manifest.json", json.dumps({"units": [r] * count}))
    raw = buf.getvalue()
    return meta(raw, name="OFFICIAL.zip", kind="zip"), raw


class TestRefetch(unittest.TestCase):
    def test_exact(self):
        log = []
        result, payload = refetch(meta(quote()), lambda url: log.append(url) or quote())
        self.assertEqual(log, [URL])
        self.assertEqual(result["status"], "EXACT")
        self.assertEqual(payload, quote())

    def test_new_version(self):
        result, _ = refetch(meta(quote()), lambda u: quote(price="20"))
        self.assertEqual(result["status"], "CANDIDATE")

    def test_obsolete_ambiguous_or_auth(self):
        called = []
        for source in ("TWSE", "NDC", "TAIFEX", "TDCC", "FinMind_Backer", "unknown"):
            r, _ = refetch(meta(quote(), source), lambda u: called.append(u))
            self.assertEqual(r["status"], "REVIEW")
        self.assertEqual(called, [])

    def test_invalid_document(self):
        for raw in [quote("20240606"), b"<html>", b"{}", b'{"stat":"ok","date":"20240605","data":[]}',
                    b'{"date":1,"date":2}']:
            result, data = refetch(meta(quote()), lambda u: raw)
            self.assertIn(result["status"], ["REVIEW", "ERROR"])
            self.assertFalse(data)

    def test_mops_html(self):
        raw = "<table><td>113年06月營業收入</td><td>2330</td></table>".encode("cp950")
        r, _ = refetch(meta(raw, "MOPS", "MONTHLY_REVENUE_sii.html"), lambda u: raw)
        self.assertEqual(r["status"], "EXACT")
        self.assertTrue(r["source_url"].endswith("/sii/t21sc03_113_6_0.html"))

    def test_single_member_not_whole_zip(self):
        spec, data = archive()
        r, body = refetch(spec, lambda u: quote(), data)
        self.assertEqual(r["status"], "CANDIDATE")
        self.assertEqual(r["scope"], "ZIP_MEMBER_ONLY")
        self.assertTrue(r["member_sha_match"])
        self.assertEqual(body, quote())

    def test_no_blind_get(self):
        called = []
        for spec, data in [archive(count=2), archive(url=URL + "&token=bad"),
                           archive(url=URL.replace("05&", "04&")), (archive()[0], b"bad")]:
            r, _ = refetch(spec, lambda u: called.append(u), data)
            self.assertEqual(r["status"], "REVIEW")
        self.assertEqual(called, [])

    def test_host_filter(self):
        self.assertTrue(is_allowed_url(URL))
        for s in [URL + "&date=2024%2F06%2F05", URL + "&token=bad", URL + "#redirect", URL.replace("https:", "http:"),
                  URL.replace(".tw/", ".tw.bad/"), URL.replace(".tw/", ".tw@bad/"), URL.replace("05&", "41&")]:
            self.assertFalse(is_allowed_url(s))

    def test_redact(self):
        def fail(url):
            raise IOError("private-token")
        result, data = refetch(meta(quote()), fail)
        self.assertEqual(result["status"], "ERROR")
        self.assertNotIn("private-token", json.dumps(result))
        self.assertFalse(data)
