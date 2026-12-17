"""Pinned lineage. Read the original QA and Daily trees without updating their state."""

from .qa007_store import *
from .qa007_checks import identify, PRIORITY, BACK, PRICE
from . import inventory as inv, qa005 as five, qa006 as six, baseline
from .storage import unbox, bind_inputs
from .qa005 import lines, rows, unzip
import csv
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

DOC = "b80a78dbe44180907e39a45af8fa7af4ab470c07eab2269c82ebce7d3fcc74c4"
GATE = "54ce872eee153d8a207d86b887be97e12ccaa17c54f09afb283f5922760a8ea8"
HISTORY = "6c0e45a821b52f62bd760db3a8f17b836c5facc457229d455c9525c251ec8d8d"
SIX = "faa6b7c1bc74234e4ada4b6b1639954825e5a61b307be1766eaf5f33c669adec"
PILOT = "4fbdc29a2161604cd7cd76078a1e87c7adc029810efac30c01a1ecaa7640a683"


def immutable(d, tasks, project):
    child(d, project, "CODEX_JARVIS_099_QA007_R2_20261217.md", DOC)
    old = child(d, project, "JARVIS_099_QA007_Evidence.zip", HISTORY)
    need(len(unbox(old)["attachment_sha256"]) == 16, "KIT")
    gate = unzip(child(d, project, "QA007_R2_Gate_Evidence_20261217.zip", GATE))
    for x in gate.read("SHA256SUMS").decode().splitlines():
        need(sha(gate.read(x[66:])) == x[:64], "GATE_SHA")
    q3 = descend(d, tasks, "FD-BRONZE-QA-003", "audit-" + five.PRIOR)
    q4 = descend(d, tasks, "FD-BRONZE-QA-004", "repairs-" + five.BASE)
    q5 = descend(d, tasks, "FD-BRONZE-QA-005")
    q6 = descend(d, tasks, "FD-BRONZE-QA-006")
    for p, n, h in [
        (q3, "FINAL.zip", five.A),
        (q4, "HANDOVER-49713512418-1.zip", five.B),
        (q5, "QA005_RUN_" + six.BASE + ".zip", six.C),
    ]:
        need(d.get(one(d, p, n))["sha256Checksum"] == h, "UPSTREAM_DRIFT")
    final = child(d, q6, "QA006_RUN_" + BASE + ".zip", SIX)
    need(six.confirm(final, BASE)["run"] == "49825660360", "UPSTREAM_RUN")
    tasks4 = unzip(child(d, q4, "HANDOVER-49713512418-1.zip", five.B))
    isolated = list(lines(tasks4, "verified_replacements.jsonl.gz"))
    need(len(isolated) == len({i["key"] for i in isolated}) == 148, "ISOLATION")
    z = unzip(old)
    w = list(rows(z, "mismatch_492.csv"))
    days = list(rows(z, "tpex_262.csv"))
    need(
        len(w) == 492
        and len(days) == 262
        and {x["target"] for x in w} == {i["day"] for i in days},
        "MISMATCH",
    )
    ids = set()
    types = Counter()
    from .repair_ledger import ticket_id
    from itertools import zip_longest

    for x, y in zip_longest(
        lines(z, "linked_queue.jsonl.gz"), lines(unzip(final), "next_round.jsonl.gz")
    ):
        need(
            x
            and y
            and x["ticket"] == ticket_id(x["batch"], x["kind"], x["key"])
            and x["ticket"] not in ids,
            "TICKET",
        )
        need(
            all(
                x[k] == y[k]
                for k in ("batch", "kind", "ticket", "key", "attempts", "action")
            ),
            "CARRY",
        )
        ids.add(x["ticket"])
        types[x["kind"]] += 1
    need(types == dict(file=141902, market=338, history=7106, daily=5), "QUEUE")
    return z, gate, w, days, isolated, unzip(final)


def daily(d, tasks):
    p = descend(d, tasks, "FD-BRONZE-DAILY-001")
    runs = descend(d, p, "R3_RUNS")
    head = json.loads(child(d, runs, "CURRENT.json"))
    need(not head["active"], "DAILY_ACTIVE")
    last = head["latest"]
    folder = last["folder"]

    def get(m):
        return read(d, folder, d.get(m["id"]), m["sha256"])

    cp = json.loads(get(last))
    receipt = json.loads(get(last["report"]))
    need(
        cp["report"] == last["report"]
        and cp["raw_authorized"] is False
        and not receipt["raw_authorized"],
        "DAILY_LINK",
    )
    with ThreadPoolExecutor(4) as pool:
        docs = dict(
            zip(
                [a["name"] for a in receipt["attachments"]],
                pool.map(get, receipt["attachments"]),
            )
        )
    master = unpack(docs["MASTER.json.gz"])
    need(master["summary"] == receipt["summary"], "MASTER_MISMATCH")
    lanes = []
    for n, h in master["register"].items():
        need(sha(docs[n]) == h, "LANE_SHA")
        if re.match("B0[1-8]_", n):
            lanes += unpack(docs[n])
    keys = {x["key"] for x in lanes}
    need(
        len(keys) == len(lanes) == len(master["entries"])
        and keys
        == set(unpack(docs["B09.json.gz"]))
        == set(unpack(docs["B10.json.gz"])),
        "LANE_KEYS",
    )
    need(
        sorted(lanes, key=lambda x: x["key"])
        == sorted(master["entries"], key=lambda x: x["key"]),
        "LANE_CONFLICT",
    )
    reg = unpack(docs["REGISTER.json.gz"])
    cal = next(a for a in master["input_attachments"] if a["name"] == "CALENDARS.json")
    parent = d.get(folder)["parents"][0]
    calendar = json.loads(read(d, parent, d.get(cal["id"]), cal["sha256"]))
    pilot = json.loads(child(d, p, "PILOT-49838028701.json", PILOT))
    need(not pilot["production"], "PILOT_SCOPE")
    pil = {r["file"]: r for r in pilot["rows"] if r.get("file")}
    need(len(pil) == 28, "PILOT_COUNT")
    return dict(
        head=digest(head),
        run=last["run"],
        revision=head["revision"],
        master=sha(docs["MASTER.json.gz"]),
        after=master["summary"]["classification_after"],
        units=lanes,
        register=reg,
        calendar=calendar,
        pilot=pil,
    )


def source_scope(d, cp, state):
    tasks, inputs = bind_inputs(d, cp)
    idx = inv.inventory(inputs["manifest"], state, cp)
    mapping = {
        r["file_id"]: r["destination_file_id"]
        for r in rows(
            unzip(inputs["manifest"]),
            "inventory/bronze_source_destination_manifest.csv.gz",
        )
        if r["destination_file_id"]
    }
    if len(mapping) != 205076 or digest(mapping) != baseline.MAPPING_SHA256:
        folder = descend(d, tasks, "FD-BRONZE-QA-003", "audit-" + five.PRIOR)
        z = unzip(child(d, folder, "FINAL.zip", five.A))
        mapping = {
            r["file_id"]: r["destination"]
            for r in lines(z, "file_gate.jsonl.gz")
            if r["destination"]
        }
    need(
        len(mapping) == 205076 and digest(mapping) == baseline.MAPPING_SHA256, "FREEZE"
    )
    return idx, mapping


def scope(idx, mapping, live, reg, wrong):
    work = inv.plan(idx, mapping, live)
    prio = {v["file_id"] for v in wrong}
    alternates = {k for v in wrong for k in v["candidate_file_ids"].split("|") if k}
    for x in work:
        identify(x, reg)
        x["priority"] = x["file_id"] in prio or x["file_id"] in alternates
    need(
        len(work) == len({x["task_key"] for x in work})
        and len(live) == sum(bool(x["live"]) for x in work),
        "OCCURRENCE_LOSS",
    )

    def rank(x):
        f = x["file_id"]
        ds = x["dataset"]
        p = (
            0
            if f in prio
            else (
                1
                if f in alternates
                else (
                    2
                    if x["scope"] == "delta"
                    else (
                        3
                        if x["folder_period"] == "2025-12" and x["source"] == "TPEx"
                        else (
                            4
                            if ds in PRIORITY
                            else (
                                5
                                if x["source"] in ("TWSE", "TPEx") or ds == PRICE
                                else 6
                            )
                        )
                    )
                )
            )
        )
        return p, x["source"], x["folder_period"], x["task_key"]

    return sorted(work, key=rank)


def expected(daily, work, until):
    # Distinguish known official session dates from unknown security/session applicability.
    cal = daily["calendar"]
    groups = {}
    for x in daily["units"]:
        groups.setdefault((x["source"], x["dataset"]), set()).add(x["period"])
    for x in work:
        groups.setdefault((x["source"], x["dataset"]), set())
    for k in six.KEYS:
        groups.setdefault((BACK, k), set())
    partitions = []
    for (s, k), periods in sorted(groups.items()):
        partitions.append(
            dict(
                provider=s,
                dataset=k,
                candidate_dimensions=six.KEYS.get(k) if s == BACK else None,
                tracked=sorted(str(t) for t in periods if t),
                use="postclose_or_lower_frequency",
                version=POLICY["release"],
                contract_key=digest([s, k, POLICY["release"], SIX, GATE]),
                business_key=[
                    "dataset",
                    "historical_market",
                    "permanent_id",
                    "period",
                    "session",
                    "dimensions",
                    "purpose",
                    "schema",
                ],
                dimensions=(
                    six.KEYS.get(k, ["unknown", []])[1]
                    if s == BACK
                    else {
                        "TAIFEX": [
                            "contract",
                            "expiry",
                            "strike_if_option",
                            "put_call_if_option",
                            "session",
                        ],
                        "TDCC": ["security_id", "level", "publication_week"],
                        "NDC": ["series", "as_of", "publication_date"],
                        "MOPS": ["issuer", "filing", "revision", "announcement"],
                    }.get(s, ["security_id", "market", "session"])
                ),
                requires_announcement=s in ("MOPS", "TDCC", "NDC"),
                no_paid=True,
                market_requests="PROOF_REQUIRED",
                expected=None,
                identity="HISTORICAL_INTERVALS_UNPROVEN",
                units="NATIVE_UNCONFIRMED",
                vintage="REVIEW",
                official_dates=(
                    cal.get(s, [])
                    if s in ("TWSE", "TPEx", "TAIFEX")
                    and k in ("prices_indices", "prices", "institutional", "fut", "opt")
                    else []
                ),
                decision="HOLD",
                raw_authorized=False,
            )
        )
    return dict(
        groups=partitions,
        cutoff=until,
        fixed=[POLICY["since"], POLICY["fixed_end"]],
        calendar=digest(cal),
        enrollment="No sealed independent business key registry in reviewed inputs",
        population=None,
        required=[
            "identity_intervals",
            "publication_vintages",
            "session",
            "units",
            "fields",
            "historical_scope",
            "source",
            "as_of",
            "purpose",
        ],
        allow_paid=False,
        raw_authorized=False,
    )
