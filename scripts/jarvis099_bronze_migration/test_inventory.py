import json
import unittest

from drive import FOLDER
from inventory import scan, reconcile, ambiguous, _row
from transfer import make_intent


def node(name, key, mime=FOLDER, parent="root"):
    return dict(id=key, name=name, mimeType=mime, size="30", version="2",
                modifiedTime="time", parents=[parent], md5Checksum="same")


class Pages:
    def __init__(self, pages):
        self.pages = pages
        self.seen = []

    def page(self, query, token):
        key = query.split("'")[1], token
        self.seen.append(key)
        return self.pages[key]


class InventoryTests(unittest.TestCase):
    def test_save_restart_empty_page_shared_queue(self):
        folders = [node(str(1800 + i), "y" + str(i)) for i in range(28)]
        pages = {("root", None): ([], "abc"), ("root", "abc"): (folders, None)}
        pages.update({(f["id"], None): ([node("FinMind_Backer", "l" + f["id"])], None)
                      for f in folders})
        pages.update({("l" + f["id"], None): ([node("a.json.gz", "f" + f["id"], "binary")], None)
                      for f in folders})
        d, state, rows, chunks = Pages(pages), {}, [], []

        def save(batch, snapshot):
            rows.extend(batch)
            chunks.append(json.loads(json.dumps(snapshot)))

        scan(d, "root", "source", state, save, lambda: bool(chunks))
        self.assertFalse(chunks[0]["done"])
        self.assertEqual(chunks[0]["pages"], 25)
        resume = json.loads(json.dumps(chunks[0]))
        scan(d, "root", "source", resume, save, lambda: False)
        scan(d, "root", "source", resume, save, lambda: False)
        self.assertTrue(resume["done"])
        self.assertEqual(len(d.seen), len(set(d.seen)))
        self.assertEqual(len(d.seen), len(pages))
        self.assertEqual(sum(r["category"] == "original" for r in rows), 28)
        self.assertEqual(resume["count"], len(rows))
        self.assertFalse(ambiguous(rows))
        with self.assertRaises(ValueError):
            scan(d, "root", "target", resume, save, lambda: False)

    def test_pagination_cycle(self):
        d = Pages({("root", None): ([], "a"), ("root", "a"): ([], "b"),
                   ("root", "b"): ([], "a")})
        with self.assertRaises(ValueError):
            scan(d, "root", "source", {}, lambda *_: None, lambda: False)
        self.assertEqual(len(d.seen), 3)

    def test_target_excludes_only_top_level_admin(self):
        pages = {("root", None): ([node("00_Shared_Data", "s"), node("01_GitHub", "g"),
                                    node("2001", "year")], None),
                 ("year", None): ([node("01_GitHub", "child")], None),
                 ("child", None): ([], None)}
        state = {}
        scan(Pages(pages), "root", "target_final", state, lambda *_: None, lambda: False)
        self.assertEqual(state["pages"], 3)

    def test_failed_publication_cannot_mark_done(self):
        state = {}

        def fail(*_):
            raise RuntimeError("offline")

        with self.assertRaises(RuntimeError):
            scan(Pages({("root", None): ([], None)}), "root", "source", state, fail, lambda: False)
        self.assertFalse(state.get("done"))

    def test_classification(self):
        for name, category in (("tick.csv", "original"), ("bars.html", "original"),
                               ("src_01.json", "original"), ("raw_delta.zip", "original"),
                               ("ledger.csv", "control"), ("manifest.json", "sidecar"),
                               ("test.zip", "pilot"), ("../x.zip", "unknown"),
                               ("notes.odd", "unknown")):
            row = _row(node(name, "i", "binary"), "1981/other/01", False)
            self.assertEqual(row["category"], category)
            self.assertEqual(row["quality"], "UNKNOWN")
        shortcut = node("archive.zip", "link", "application/vnd.google-apps.shortcut")
        self.assertEqual(_row(shortcut, "1981/Z", False)["category"], "unknown")
        for prefix, category in (("GitHub_Daily_Update", "daily"), ("_PILOT_01", "pilot")):
            self.assertEqual(_row(node("x.zip", "i", "binary"), prefix, False)["category"], category)

    def test_block_duplicated_folders_and_their_children(self):
        rows = [_row(node("x", key), "1981", False) for key in ("1", "2")]
        rows.append(_row(node("x.zip", "3", "binary"), "1981/x", False))
        rows.append(_row(node("x.zip", "4", "binary"), "1981/other", False))
        self.assertEqual(ambiguous(rows), {"1", "2", "3"})

    def test_two_way_reconciliation(self):
        src = _row(node("x.zip", "a", "binary"), "1981/source", False)
        dst = dict(src, id="b", parents=["dst"])
        receipt = dict(make_intent(src, "dst"), state="VERIFIED", target_id="b", target=dst)
        receipts = {"a": receipt}
        self.assertFalse(any(reconcile([src], [dst], [src], receipts).values()))
        issues = reconcile([src], [dst, dict(dst, id="c")],
                           [dict(src, version="3"), dict(src, id="delta", path="added")], receipts)
        self.assertEqual(issues["delta"], ["delta"])
        self.assertEqual(issues["source_changed"], ["a"])
        self.assertTrue(issues["duplicates"] and issues["extra"] and issues["conflicts"])
        issues = reconcile([src], [], [src], {})
        self.assertEqual(issues["missing"], ["a"])
        self.assertEqual(issues["hold"], ["a"])
        issues = reconcile([src], [dict(dst, md5Checksum="changed")], [src], receipts)
        self.assertEqual(issues["conflicts"], ["a"])
        src.pop("md5Checksum")
        dst.pop("md5Checksum")
        streamed = dict(make_intent(src, "dst"), state="VERIFIED", target_id="b",
                        target=dict(dst, streamSha256="proof"), grade="STREAM_SHA256_SIZE")
        self.assertFalse(any(reconcile([src], [dst], [src], {"a": streamed}).values()))
        issues = reconcile([src], [dict(dst, version="4")], [src], {"a": streamed})
        self.assertEqual(issues["conflicts"], ["a"])
