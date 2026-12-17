"""Drive-only Bronze inventory. Parse physical observations independently of request windows."""

import csv, gzip, io, json, re, time, zipfile, collections, datetime as dt
from concurrent.futures import ThreadPoolExecutor
from .access import (
    one,
    private,
    readback,
    put,
    locate,
    sha,
    safe,
    require,
    encode,
    stamp,
    Drive,
    BACK,
    FREE,
    FOLDER,
)
from .adapters import validate, SETS, DAILY, date8, decode
from .pilot import folder
from .catalog import FM

RULE = "stock-r3.1"
SOURCE = (*DAILY, "MOPS", "TAIFEX", "TDCC", "NDC", BACK, FREE)
FLOOR = "2026-10-01"
PIN = {
    "Daily001_Inventory_20261216.zip": "7907b2b93408ade44d0640c379e41eff4cc73a043c2284201ec3dce39f7e7b44",
    "INDEX-49839415115.csv.gz": "fd6b907477d9c77fb92c29ae4fc6aa18be27bd54e542cffb1985fdec68f60282",
    "PILOT-49838028701.json": "4fbdc29a2161604cd7cd76078a1e87c7adc029810efac30c01a1ecaa7640a683",
    "JARVIS_099_Update_Resume_Evidence_20261217.zip": "7fc76541fab6852ada6aa9d7d3993b97788952989791e3989d425d1b1f00172c",
}


def pack(x):
    return gzip.compress(encode(x), compresslevel=3, mtime=0)


def unpack(b):
    return json.loads(gzip.decompress(b))


def rows(b):
    return csv.DictReader(io.TextIOWrapper(io.BytesIO(b), encoding="utf-8-sig"))


def pinned(d, p, n):
    m = one(d, p, n)
    require(m["sha256Checksum"] == PIN[n], "INPUT_DRIFT")
    return readback(d, m)


def inputs(d, p):
    index = {
        r["id"]: r
        for r in rows(gzip.decompress(pinned(d, p, "INDEX-49839415115.csv.gz")))
    }
    z = zipfile.ZipFile(
        io.BytesIO(pinned(d, p, "JARVIS_099_Update_Resume_Evidence_20261217.zip"))
    )
    outstanding = list(rows(z.read("checkpoint_audit/remaining_content_evidence.csv")))
    known = list(rows(z.read("prior_checkpoint/output/files.csv")))
    pilot = {
        r["file"]: r
        for r in json.loads(pinned(d, p, "PILOT-49838028701.json"))["rows"]
        if r.get("file")
    }
    require(len(pilot) == 28, "PILOT_DRIFT")
    groups = {}
    for r in outstanding:
        groups.setdefault(r["file_id"], []).append(r["group"])
    for r in known:
        groups.setdefault(r["file"], []).append("observed")
    inv = zipfile.ZipFile(io.BytesIO(pinned(d, p, "Daily001_Inventory_20261216.zip")))
    key = "delivery/Reconciled.csv.gz"
    payload = inv.read(key)
    require(
        sha(payload) == json.loads(inv.read("receipt.json"))["sha256"][key],
        "BAD_MANIFEST",
    )
    historic = {}
    for r in rows(gzip.decompress(payload)):
        i = r["destination_id"]
        if not i or (
            i not in groups and r["through_date"] < FLOOR and r["folder"] < "2026-08"
        ):
            continue
        historic[i] = r
    for r in outstanding:
        require(historic[r["file_id"]]["sha256"] == r["sha256"], "OVERLAP_HASH")
    return index, historic, pilot, groups


def tree(d, root, history, cutoff):
    months = set(
        (r["source"], r["folder"])
        for r in history.values()
        if re.fullmatch(r"\d{4}-\d{2}", r["folder"])
    )
    day = dt.date(2026, 8, 1)
    while str(day) <= cutoff:
        months.update((s, str(day)[:7]) for s in SOURCE)
        day = (day + dt.timedelta(days=32)).replace(day=1)
    dirs = {(): root}
    errors = []
    metas = {}

    def descend(path):
        if path in dirs:
            return dirs[path]
        par = descend(path[:-1])
        if not par:
            return None
        a = d.children(par, path[-1])
        if not a:
            return None
        require(
            len(a) == 1
            and private(a[0])["parents"] == [par]
            and a[0]["mimeType"] == FOLDER,
            "DUPLICATE_DIRECTORY",
        )
        dirs[path] = a[0]["id"]
        return dirs[path]

    def walk(p):
        seen = set()
        for r in d.children(p):
            require(private(r)["parents"] == [p], "PARENT_DRIFT")
            if r["name"] in seen:
                errors.append(["COLLISION", r["id"]])
            seen.add(r["name"])
            if r["mimeType"] == FOLDER:
                yield from walk(r["id"])
            else:
                yield r

    pending = {}
    with ThreadPoolExecutor(8) as pool:
        for s, m in sorted(months):
            try:
                p = descend((m[:4], s, m))
                if p:
                    pending[s, m] = pool.submit(lambda par: list(walk(par)), p)
            except Exception as e:
                errors.append([s, m, safe(e)])
        for (s, m), j in pending.items():
            try:
                for r in j.result():
                    if m < "2026-08" and r["id"] not in history:
                        continue
                    require(r["id"] not in metas, "DUPLICATE_ID")
                    metas[r["id"]] = dict(
                        source=s,
                        month=m,
                        **{
                            k: r.get(k)
                            for k in (
                                "name",
                                "id",
                                "parents",
                                "version",
                                "sha256Checksum",
                                "size",
                                "modifiedTime",
                                "ownedByMe",
                                "shared",
                                "trashed",
                            )
                        },
                    )
            except Exception as e:
                errors.append([s, m, safe(e)])
    return metas, errors


def fm_data(k, b):
    if b.startswith(b"\x1f\x8b"):
        with gzip.GzipFile(fileobj=io.BytesIO(b)) as f:
            b = f.read(160000001)
    require(len(b) <= 160000000, "EXPANSION")
    j = json.loads(b)
    require(j.get("status") == 200 and isinstance(j.get("data"), list), "FM_RESPONSE")
    require(j["data"], "NO_ROWS")
    result = {}
    names = FM.get(k, [None, None, ["date"]])[2]
    for idx, r in enumerate(j["data"], 1):
        t = r.get("date")
        require(type(t) == str and str(dt.date.fromisoformat(t)) == t, "ROW_DATE")
        if t < FLOOR:
            continue
        a = result.setdefault(t, [[], set(), 0])
        a[0].append(idx)
        key = tuple(str(r.get(f, "")) for f in names)
        a[2] += int(not all(key) or key in a[1])
        a[1].add(key)
    return b, result


def parse(m, b, pilot=None):
    s, n = m["source"], m["name"]
    obs = []
    errs = []

    def add(k, t, num, kind, member="", digest=None, **extra):
        obs.append(
            dict(
                dataset=k,
                period=t,
                rows=num,
                kind=kind,
                member=member,
                sha256=digest or sha(b),
                **extra,
            )
        )

    if pilot:
        k = pilot["dataset"]
        v = validate(s, k, pilot["requested"], b)
        require(v["period"] == pilot["period"], "PILOT_PERIOD")
        add(k, v["period"], v["rows"], "PILOT", requested=pilot["requested"])
    elif n.startswith("R3_"):
        # Check the name against the content hash AND a registered logical request.
        from .plan import registry
        from .transfer import logical, admissible

        k, t, tag, digest, ext = re.fullmatch(
            r"R3_([A-Za-z0-9_]+)_([0-9]{4}-[0-9]{2}(?:-[0-9]{2})?)_([a-f0-9]{16})_([a-f0-9]{64})\.(json|html|csv)",
            n,
        ).groups()
        require(
            digest == sha(b)
            and t[:7] == m["month"]
            and ext == {"MOPS": "html", "TAIFEX": "csv"}.get(s, "json"),
            "FILE_IDENTITY",
        )
        matched = [
            dict(r, scope=part, period=t)
            for r in registry()
            if (r["source"], r["dataset"]) == (s, k)
            for part in (
                ("", "1")
                if s == "MOPS"
                else ("", "EW", "EW_EX_FIXED")
                if s == "TPEx"
                else ("",)
            )
            if logical(dict(r, scope=part, period=t))[:16] == tag
        ]
        require(len(matched) == 1, "REQUEST_IDENTITY")
        v = admissible(b, matched[0])
        add(k, t, v["rows"], "R3_READBACK", scope=matched[0]["scope"], proof=v)
    elif s in (BACK, FREE):
        k, scope, a, end = n.split("__")[:4]
        raw, days = fm_data(k, b)
        if scope == "MARKET_DAY" and (a != end or set(days) != {a}):
            errs.append(["", "CROSS_PERIOD_REVIEW", a, end])
            scope = "CROSS_PERIOD"
        digest = sha(b)
        for t, (idx, keys, dups) in days.items():
            if k in SETS and scope == "MARKET_DAY":
                validate(s, k, t, raw)
            add(
                k,
                t,
                len(idx),
                scope,
                digest=digest,
                first=idx[0],
                last=idx[-1],
                indices=idx if len(idx) != idx[-1] - idx[0] + 1 else None,
                key_sha=sha(encode(sorted(keys))),
                key_review=dups,
            )
    elif s in DAILY or s == "MOPS":
        z = zipfile.ZipFile(io.BytesIO(b))
        require(
            len(z.namelist()) == len(set(z.namelist()))
            and sum(x.file_size for x in z.infolist()) < 300000000,
            "ZIP_SCOPE",
        )
        j = json.loads(z.read("manifest.json"))
        units = j.get("units", [j])
        for f in z.namelist():
            if f.endswith(("manifest.json", "/")):
                continue
            try:
                raw = z.read(f)
                h = sha(raw)
                if s == "MOPS":
                    if not f.startswith("revenue_"):
                        continue
                    k = f.split("_")[1]
                    y, mo = re.search(r"(\d{3})年\s*(\d+)月份", decode(raw)).groups()
                    t = f"{int(y) + 1911}-{int(mo):02}"
                    from .adapters import route

                    u = [
                        r
                        for r in units
                        if r.get("sha256") == h and int(r.get("bytes", 0)) == len(raw)
                    ]
                    require(len(u) == 1, "MEMBER_DIGEST")
                    parts = [
                        part
                        for part in ("", "1")
                        if u[0]["url"] == route(s, k, t, part)[0]
                    ]
                    require(len(parts) == 1, "PARTITION")
                    v = validate(s, k, t, raw, parts[0])
                    add(
                        k,
                        t,
                        v["rows"],
                        "ARCHIVE",
                        f,
                        h,
                        scope=parts[0],
                        issued=v["issued"],
                        content_sha=v["content_sha"],
                    )
                    continue
                else:
                    a = [
                        u for u in units if u.get("sha256", u.get("member_sha256")) == h
                    ]
                    if len(a) != 1:
                        a = [u for u in units if u.get("unit_id") and u["unit_id"] in f]
                    require(
                        len(a) == 1
                        and a[0].get("sha256", a[0].get("member_sha256")) == h,
                        "MEMBER_HASH",
                    )
                    u = a[0]
                    k = (
                        u.get("category")
                        or re.sub("_[0-9]{8}$", "", u.get("name", ""))
                        or ("prices" if s == "TPEx" else "prices_indices")
                    )
                    if k not in [x[0] for x in DAILY[s]]:
                        errs.append([f, "OTHER_RULE", k])
                        continue
                    t = u.get("period") or u.get("date") or u.get("trade_date", "")
                v = validate(s, k, t, raw)
                add(k, t, v["rows"], "ARCHIVE", f, h)
            except Exception as e:
                errs.append([f, safe(e)])
        if len(z.namelist()) == 1 and not obs:
            errs.append(["", "MANIFEST_ONLY"])
    elif s == "TAIFEX" and (n.startswith("MARKET_") or "DailyMarketReport" in n):
        k = "opt" if "options" in n or "ReportOpt" in n else "fut"
        if b.strip().startswith(b"["):
            a = json.loads(b)
            require(a and all(r.get("Contract") for r in a), "CONTRACT")
            c = collections.Counter(date8(r["Date"]) for r in a)
        else:
            a = csv.reader(io.StringIO(decode(b)))
            h = next(a)
            require("日期" in h[0] and ("履約價" in "".join(h)) == (k == "opt"), "FORM")
            c = collections.Counter()
            for r in a:
                if not r:
                    continue
                require(len(r) >= 8 and r[1].strip(), "WIDTH")
                c[date8(r[0])] += 1
        for t, num in c.items():
            add(k, t, num, "CONTRACT_ROWS")
    elif s == "TDCC" and n.startswith("distribution_"):
        y, mo, day = re.search(
            r"資料日期：\s*(\d+)年(\d+)月(\d+)日", decode(b)
        ).groups()
        add("distribution", f"{int(y) + 1911}-{int(mo):02}-{int(day):02}", 1, "PARTIAL")
    elif s == "TDCC":
        r = json.loads(b)[0]
        t = date8(r.get("資料日期") or r["\ufeff資料日期"])
        v = validate(s, "distribution", t, b)
        add("distribution", t, v["rows"], "SNAPSHOT")
    elif s == "NDC":
        add("business", json.loads(b)["month"], 1, "SERIES")
    else:
        errs.append(["", "NO_PARSER"])
    return obs, errs


def inspect(d, m, pilot):
    out = dict(
        id=m["id"],
        version=m["version"],
        sha=m["sha256Checksum"],
        source=m["source"],
        rule=RULE,
        observed=[],
        errors=[],
    )
    try:
        require(int(m["size"]) <= 100000000, "FILE_LIMIT")
        data = readback(d, m)
        out["bytes"] = len(data)
        out["observed"], out["errors"] = parse(m, data, pilot)
    except Exception as e:
        out["errors"] = [["", safe(e)]]
    return out


def inventory(d, root, p, info):
    index, hist, pilots, groups = inputs(d, p)
    metas, errors = tree(d, root, hist, info["time"][:10])
    for i, r in pilots.items():
        try:
            m = private(d.get(i))
            require(
                m["parents"] == [r["folder"]]
                and m["sha256Checksum"] == r["sha256"]
                and int(m["size"]) == r["bytes"],
                "PILOT_HASH",
            )
            metas[i] = dict(m, source=r["source"], month=r["period"][:7])
        except Exception as e:
            errors.append([r["source"], i, safe(e)])
    for i, r in hist.items():
        m = metas.get(i)
        if not m or (
            m["source"],
            m["month"],
            m["name"],
            m["sha256Checksum"],
            int(m["size"]),
        ) != (
            r["source"],
            r["folder"],
            r["path"].split("/")[-1],
            r["sha256"],
            int(r["size"]),
        ):
            errors.append([r["source"], r["folder"], "CHANGED_OR_ABSENT", i])
    for i, r in index.items():
        if i not in metas or metas[i]["version"] != r["version"]:
            errors.append([r["source"], i, "INDEX_CHANGED"])
    return metas, errors, pilots, groups


def rank(m, groups, pilots):
    i, s, n = m["id"], m["source"], m["name"]
    a = groups.get(i, [])
    if any("cached_after" in x for x in a):
        return 0
    if "other_subset_of_earlier" in a:
        return 1
    if i in pilots:
        return 2
    if "observed" in a:
        return 3
    if a:
        return 4 if "earlier_folder_overlap" not in a else 5
    if m["month"] >= "2026-10" and (
        s in DAILY
        or s == "MOPS"
        or s == "TAIFEX"
        and (n.startswith("MARKET_") or "DailyMarketReport" in n)
        or s in (BACK, FREE)
        and "__MARKET_DAY__" in n
        or s == "TDCC"
        and n.startswith("1-5_")
    ):
        return 6
    return 99


def cache_scan(info):
    start = time.monotonic()
    d = Drive()
    root, p = locate(d)
    base = folder(d, p, "R3_STOCK")
    metas, errors, pilots, groups = inventory(d, root, p, info)
    sub = folder(d, base, "scan-" + info["run"])
    candidates = sorted(
        (rank(m, groups, pilots), i)
        for i, m in metas.items()
        if rank(m, groups, pilots) < 99
    )
    info.update(
        rule=RULE,
        inventory=len(metas),
        issues=len(errors),
        targets=len(candidates),
        source_http=0,
        raw_authorized=False,
    )
    put(
        d,
        sub,
        "INDEX.json.gz",
        pack(dict(info=info, files=metas, errors=errors, targets=candidates)),
        "application/gzip",
    )
    print("PRIVATE_INVENTORY_RECORDED", flush=True)
    parts = []
    good = 0
    with ThreadPoolExecutor(10) as pool:
        for off in range(0, len(candidates), 25):
            if time.monotonic() - start > 4600:
                break
            batch = candidates[off : off + 25]
            data = list(
                pool.map(lambda x: inspect(d, metas[x[1]], pilots.get(x[1])), batch)
            )
            good += sum(bool(a["observed"]) for a in data)
            n = f"chunk-{off:06}.json.gz"
            b = pack(data)
            parts.append(
                dict(
                    id=put(d, sub, n, b, "application/gzip"),
                    name=n,
                    sha=sha(b),
                    count=len(data),
                )
            )
            if off % 500 == 0:
                print("READBACK_CHECKPOINT", flush=True)
    put(
        d,
        sub,
        "SCAN.json",
        encode(
            dict(
                info,
                parts=parts,
                observations_with_rows=good,
                finished=stamp(),
                metrics=d.metrics(),
            )
        ),
    )
    print("PRIVATE_SCAN_RECORDED")
    return 0


PRIOR = "R3_Prior_Content_20261217.json.gz"
PIN[PRIOR] = "001fa1df27a2d89b03357aa482de6eb0166f381506dbadf21863b7326a044bb9"
SEED = "49943035831"
SEED_SHA = "dd903db17ee677d9499f94d4196f45fcaddf703a"


def seed(d, p, metas):
    from .state import load, unique

    base = one(d, one(d, p, "R3_STOCK")["id"], "scan-" + SEED)["id"]
    prior = unpack(pinned(d, p, PRIOR))
    listing = unique(d, base)
    require(
        prior["snapshot"] == listing["INDEX.json.gz"]["sha256Checksum"], "SEED_DRIFT"
    )
    index = unpack(readback(d, listing["INDEX.json.gz"]))
    require(
        listing["SCAN.json"]["sha256Checksum"]
        == "9e754c71426b21824a96b3977fcf9f57a2162b553cb9bbfa2e0d1de38d184648",
        "SEED_MANIFEST_DRIFT",
    )
    manifest = load(d, base, "SCAN.json")
    require(
        manifest["run"] == SEED
        and manifest["commit"] == SEED_SHA
        and not index["errors"],
        "BAD_SEED",
    )
    actual = {}
    cached = {}
    review = {}

    def part(r):
        m = listing[r["name"]]
        require(m["id"] == r["id"] and m["sha256Checksum"] == r["sha"], "PART_HASH")
        a = unpack(readback(d, m))
        require(len(a) == r["count"], "PART_COUNT")
        return a

    with ThreadPoolExecutor(12) as pool:
        for a in pool.map(part, manifest["parts"]):
            for v in a:
                i = v["id"]
                require(i not in actual and v["rule"] == RULE, "CACHE_DUPLICATE")
                actual[i] = v
    require(set(actual) == {i for _, i in index["targets"]}, "CACHE_NOT_COMPLETE")
    for i, v in actual.items():
        m = metas.get(i)
        if (
            m
            and m["version"] == v["version"]
            and m["sha256Checksum"] == v["sha"]
            and m["parents"] == index["files"][i]["parents"]
            and m["name"] == index["files"][i]["name"]
        ):
            if (
                m["source"] != "MOPS"
                and not any(e[1] == "WRONG_PERIOD" for e in v["errors"])
                and "bytes" in v
            ):
                cached[i] = v
    for i, r in prior["records"].items():
        m = metas.get(i)
        if (
            m
            and m["version"] == r["version"]
            and m["sha256Checksum"] == r["observed_sha256"]
            and m["parents"] == index["files"][i]["parents"]
        ):
            review[i] = r
    return cached, review


def extra(m, v):
    if not v:
        return True
    s = m["source"]
    n = m["name"]
    if s == "MOPS" and m["month"] >= "2026-09" and n.endswith(".zip"):
        return True
    if (
        s == BACK
        and v["dataset"] in SETS
        and v["status"] != "PASS"
        and (v.get("date_max") or "") >= FLOOR
    ):
        return True
    if (
        s == "TDCC"
        and n.startswith("distribution_")
        and v["status"] != "PASS"
        and m["month"] >= "2026-10"
    ):
        return True
    return False


def scan_after_seed(d, root, p, sub, info, deadline):
    from .state import unique, record, load

    ls = unique(d, sub)
    if "CURRENT_STOCK.json.gz" in ls:
        setup = load(d, sub, "CURRENT_STOCK.json.gz")
        metas, errors, pilots, groups = [
            setup[k] for k in ("files", "errors", "pilots", "groups")
        ]
    else:
        metas, errors, pilots, groups = inventory(d, root, p, info)
        setup = dict(files=metas, errors=errors, pilots=pilots, groups=groups)
        record(d, sub, "CURRENT_STOCK.json.gz", setup)
    cached, prior = seed(d, p, metas)
    targets = sorted(
        i for i, m in metas.items() if i not in cached and extra(m, prior.get(i))
    )
    chunks = []
    done = 0

    def batch(start):
        selected = targets[start : start + 25]
        n = f"reparse-{start:06}.gz"
        if n in ls:
            values = unpack(readback(d, ls[n]))
        else:
            values = list(
                pool.map(lambda i: inspect(d, metas[i], pilots.get(i)), selected)
            )
            record(d, sub, n + ".gz" if not n.endswith(".gz") else n, values)
        require([r["id"] for r in values] == selected, "REPARSE_INDEX")
        return values

    with ThreadPoolExecutor(24) as pool, ThreadPoolExecutor(3) as writes:
        for off in range(0, len(targets), 75):
            if time.monotonic() > deadline:
                return None, done
            for a in writes.map(batch, range(off, min(off + 75, len(targets)), 25)):
                for r in a:
                    cached[r["id"]] = r
                done += len(a)
            d.faster()
    return (setup, cached, prior), done
