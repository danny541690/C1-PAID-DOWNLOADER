"""Read-only materialization, historical replay, and a finite native-gap manifest."""

from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from calendar import monthrange
from datetime import date
from io import BytesIO
from zipfile import ZipFile
import json
import re

from . import r123_requests, r123_supplemental, r125_controller as previous, r125_index as files, r125_reconcile, r125_sources as sources
from . import r125_p2_rules as rules
from .integration_pilot import digest, encode
from .r122_intake import require
from .v2_registry import NATIVE_KEYS

CHUNK = 40
KNOWN_MARKET_DAY = {sources.FX, sources.DV, sources.WEIGHTS}
FORBIDDEN = {"REALTIME", "MINUTE", "HOUR", "TICK"}


def manifest_hash(plan):
    return digest(encode(plan))


def raw_member(archive, name, info, default_source):
    data = archive.read(name)
    require(digest(data) == info["sha256"], "P2_ARCHIVED_WITNESS_SHA")
    return {"data":data,"sha256":info["sha256"],"source":info.get("source",default_source),
            "url":info.get("url"),"member":name,"observed_at":info.get("retrieved_utc") or info.get("acquired"),
            "release_version":info.get("published_date") or info.get("http_last_modified") or info["sha256"]}


def official_originals(drive, anchors, baseline):
    books = {}
    release = previous.read(drive, anchors["r125_release"])
    inherited = previous.read(drive, release["inputs"]["r124_original_approval"])
    matrix = previous.read(drive,inherited["inputs"]["sources"])
    axes = previous.read(drive,release["inputs"]["axes"])
    catalog = previous.read(drive,inherited["inputs"]["shards"])
    recipes = ((anchors["r123_public"],anchors["r123_archive"],"public_sources"),
               (anchors["r123_supplement_index"],anchors["r123_supplement_archive"],"sources"),
               (inherited["inputs"]["sources"],inherited["inputs"]["source_archive"],"sources"))
    for index, binding, label in recipes:
        index_rows = previous.read(drive,index)[label]
        with ZipFile(BytesIO(previous.exact_bytes(drive,binding))) as archive:
            members = set(archive.namelist())
            for key, info in index_rows.items():
                member = info.get("member",key)
                if member in members:
                    books[key] = raw_member(archive,member,info,"UNCATALOGUED_PUBLISHER") | {"archive":binding}
    for ref in baseline["evidence"]["public_snapshots"]:
        for meta, data in previous.originals_from_snapshots(drive,[ref]):
            if data and meta["status"]=="RECEIVED":
                for key in meta["keys"]:
                    books[key] = {"data":data,"archive":ref,"sha256":meta["sha256"],"source":meta["source"],
                                  "url":meta["url"],"observed_at":meta["retrieved_utc"],"release_version":meta["sha256"]}
    supplement = anchors["public_p2"]
    with ZipFile(BytesIO(previous.exact_bytes(drive,supplement))) as archive:
        for meta in json.loads(archive.read("INDEX.json")):
            if meta["status"] == 200:
                key = meta["id"]
                books[key] = raw_member(archive,key+".raw",meta,meta.get("publisher")) | {"archive":supplement}
    return books, matrix, axes, {x["dataset"]:x for x in catalog["rows"]}, release


def evidence_ref(books, key):
    if item := books.get(key):
        return {k:v for k,v in item.items() if k != "data"} | {"source_key":key}
    return None


def read_catalog(drive, baseline, b10):
    by_ds = defaultdict(list)
    reqs, accepts = set(), set()

    def add(x):
        require(x["request_id"] not in reqs and x["receipt_id"] not in accepts and x["files"],"P2_DUPLICATE_ACCEPTED_RECEIPT")
        reqs.add(x["request_id"])
        accepts.add(x["receipt_id"])
        by_ds[x["dataset"]].append(x)

    for ref in baseline["evidence"]["receipt_shards"]:
        with ZipFile(BytesIO(previous.exact_bytes(drive,ref))) as zipfile:
            for name in zipfile.namelist():
                with zipfile.open(name) as file:
                    for line in file:
                        add(json.loads(line))
    for ref in b10.values():
        for item in previous.read(drive,ref)["receipts"].values():
            add(files.original_row(item["dataset"],item["files"][0]["params"],item,"0.98 R12.5"))
    require(len(reqs)==len(accepts)==baseline["inherited_receipts"]+baseline["new_receipts"],"P2_CATALOG_BASELINE_TOTAL")
    return by_ds


def candidate_reads(by_ds, cases, past_windows, matrix):
    linked = {row["receipt_id"] for row in cases if row.get("receipt_id")}
    linked.update(item["receipt_id"] for row in cases for item in (row.get("current_evidence"),row.get("previous_readback"))
                  if isinstance(item,dict) and item.get("receipt_id"))
    linked.update(x["receipt_id"] for x in past_windows if x.get("receipt_id") and x.get("dataset") in rules.SETTLEMENT|{rules.STOCK})
    linked.update(v["native_source_first_last"]["first_receipt_id"] for row in cases if
                  (v:=row.get("evidence")) and (v.get("native_source_first_last") or {}).get("first_receipt_id"))
    roster = {}
    for name, entries in by_ds.items():
        ordered=sorted((r for r in entries if r["row_count"]),key=lambda x:(x["actual_start"] or "9999",x["request_id"]))
        edge={r["receipt_id"] for r in ordered[:1]+ordered[-1:]}
        for x in entries:
            if name in rules.RISKS or x["receipt_id"] in linked|edge:
                roster[x["receipt_id"]]=x
    for name in rules.SETTLEMENT:
        products = {g["product"] for g in matrix["settlement_groups"] if g["dataset"] == name} | {"TX","TXO"}
        for x in by_ds.get(name, ()):
            if x.get("entity") in products and x["row_count"]:
                roster[x["receipt_id"]] = x
    return sorted(roster.values(), key=lambda x:(x["dataset"] not in rules.RISKS,x["dataset"], x["receipt_id"]))


def native_key_fields(dataset, row, recipe):
    if dataset == sources.BI:
        return ("date",)
    if dataset in rules.SETTLEMENT:
        return ("date", "contract_month")
    preferred = NATIVE_KEYS.get(dataset) or tuple((recipe.get("normal") or [{}])[0].get("contract",{}).get("key_fields",()))
    if not preferred or any(k not in row for k in preferred):
        return ()
    return preferred


def inspect(drive, entry, recipe):
    from .drive_retry import recovery_policy

    with recovery_policy():
        try:
            rows=files.read_native(drive,entry)
        except (OSError,ValueError,RuntimeError,EOFError) as exc:
            return {"status":"UNREADABLE","error":type(exc).__name__,"receipt":entry}
    observed=sorted({r["date"] for r in rows if isinstance(r.get("date"),str)})
    if entry["dataset"] in rules.SETTLEMENT:
        keys=r123_requests.keyset(rows,entry["dataset"],entry.get("entity"))
    else:
        keys=set()
        for row in rows:
            names=native_key_fields(entry["dataset"],row,recipe)
            if names and all(row[k] is not None and str(row[k]) for k in names):
                keys.add(tuple(str(row[k]) for k in names))
    freq=rules.typed_case({"dataset":entry["dataset"],"kind":"empty","query":entry["query"]})[1].meaning
    mode = "MARKET_DAY" if entry["dataset"] in KNOWN_MARKET_DAY else "EVENT_RANGE" if entry["dataset"] in rules.SETTLEMENT or freq=="CENTRAL_BANK_POLICY_EVENT" else None
    return {"status":"DUAL_SHA_VERIFIED","receipt":entry,"rows":len(rows),"keys":sorted(keys),"native_dates":observed,
            "key_fields":list(native_key_fields(entry["dataset"],rows[0],recipe)) if rows else [],
            "query_shape":files.query_shape(entry,observed,mode=mode)}


def scan_batch(drive, items, contract_recipes):
    with ThreadPoolExecutor(max_workers=8) as pool:
        return list(pool.map(lambda x: inspect(drive,x,contract_recipes[x["dataset"]]),items))


def scope_calendar(books, axes, wide):
    active = defaultdict(dict)
    for row in axes["issuer_intervals"]:
        if row["market"] in {"TWSE","TPEx"}:
            active[row["id"]].setdefault(row["market"],[]).append((row["start"],row["end_exclusive"]))
    intervals = defaultdict(dict)
    for w in wide.values():
        for day in w["expected_session_days"]:
            intervals[w["entity"]][day]=sorted({venue for venue, ranges in active[w["entity"]].items()
                                                   if any(start<=day<end for start,end in ranges)})
    official_seen = defaultdict(set)
    closed = defaultdict(set)
    official_full = defaultdict(set)
    failures = []
    for name,item in books.items():
        if name.startswith(("institutional_TWSE_","institutional_TPEx_")):
            _,market,day = name.split("_")
            try:
                members = r125_reconcile.native_issuers(item["data"],market,day)
            except (ValueError,TypeError):
                members = None
            if members is not None:
                official_seen[market].add(day)
                official_full[market].add(day)
        if name.startswith("twse_calendar_"):
            doc = json.loads(item["data"])
            requested = int(name.rsplit("_",1)[1])+1911
            if not str(doc.get("date", "")).startswith(str(requested)):
                failures.append({"key":name,"expected_year":requested,"actual_date":doc.get("date"),"cause":"PUBLISHER_RETURNED_DIFFERENT_YEAR"})
                continue
            for row in doc.get("data",()):
                for cell in row:
                    if (match := re.fullmatch(r"(\d{1,2})月(\d{1,2})日",str(cell))) and any("休市" in str(col) for col in row):
                        closed["TWSE"].add(str(date(requested,int(match[1]),int(match[2]))))
    return {"issuer_venue_days":dict(intervals),"market_days":{k:sorted(v) for k,v in official_seen.items()},
            "full_institutional_days":{k:sorted(v) for k,v in official_full.items()},
            "closed_days":{k:sorted(v) for k,v in closed.items()},"calendar_source_discrepancies":failures}


def raw_scope_sources(books, matrix, cases, observations, recipes):
    by_receipt = {o["receipt"]["receipt_id"]:o for o in observations}
    by_ds = defaultdict(list)
    for o in observations:
        by_ds[o["receipt"]["dataset"]].append(o)
    output = {}
    for row in cases:
        ident = row["case_id"]
        _,scope=rules.typed_case(row)
        ds=scope.dataset
        trace={"sources":[],"proof_state":"AWAITING_SCOPE"}
        entity = scope.entity
        local=by_receipt.get(row.get("receipt_id"))
        if local is not None and local["status"]=="UNREADABLE":
            output[ident] = trace|{"proof_state":"UNREADABLE","receipt":local["receipt"],"error":local["error"]}
            continue
        supplement=row.get("supplemental") or {}
        archive=row.get("evidence") or {}
        source_key=supplement.get("source_key") or archive.get("source_key")
        if source_key in books and scope.start == scope.end and scope.start is not None:
            publisher=books[source_key]
            trace["sources"].append(evidence_ref(books,source_key))
            if ds == rules.LENDING:
                doc=json.loads(publisher["data"])
                # Full month bounds and delivery format are required before an absence can be interpreted.
                params=doc.get("params",{})
                month=scope.start[:7]
                data=doc.get("data",())
                y,m=map(int,month.split("-"))
                dates=[re.fullmatch(r"(\d{2,3})年(\d{2})月(\d{2})日",str(t[0])) for t in data if isinstance(t,list) and len(t)==9]
                if doc.get("stat")=="OK" and doc.get("fields",[])[:2]==["成交日期","證券代號名稱"] and params.get("startDate")==f"{y}{m:02d}01" and (
                        params.get("endDate")==f"{y}{m:02d}{monthrange(y,m)[1]:02d}" and data and len(dates)==len(data) and
                        all(s and int(s[1])+1911==y and int(s[2])==m for s in dates) and
                        not set(doc)&{"nextPage", "nextPageToken", "hasMore", "truncated"}):
                    roster={str(date(y,m,int(s[3]))) for s in dates}
                    if scope.start not in roster:
                        trace.update(proof_state="COMPLETE_TWSE_MONTH_NEGATIVE",provider_venue_bound=False,monthly_rows=len(data))
            if ds == rules.FEE:
                table=r123_supplemental.monthly_fee_table(publisher["data"],scope.start[:7])
                if (daily:=table.get(scope.start)):
                    trace["publisher_rows"]=daily
                    if daily==[["-","-","-","-"]]:
                        trace.update(proof_state="EXPLICIT_PUBLISHER_NO_TRANSACTION",provider_venue_bound=False)
                    elif any(r[2]!="-" and r[3]=="-" for r in daily):
                        trace.update(proof_state="PUBLISHED_VOLUME_WITHOUT_RATE")
        normal=recipes.get(ds,{}).get("normal",[])
        if row.get("reason")=="HISTORICAL_SNAPSHOTS_EXIST_ONLY_IN_ARCHIVE" and normal and all(
                p["mode"]=="SNAPSHOT" and not {"start_date","end_date"}&set(p["contract"]["allowed_parameters"]) for p in normal):
            trace.update(proof_state="SNAPSHOT_CONTRACT_WITHOUT_AS_OF",contract_sha256=digest(encode(normal)))
        if scope.meaning=="HISTORICAL_STOCK_TRADE":
            stock = matrix["stock_case_truth"].get(ident,{})
            stock_keys = {tuple(k) for k in stock.get("keys",())}
            native={tuple(k) for scan in by_ds.get(ds,()) if scan["status"]=="DUAL_SHA_VERIFIED" and scan["receipt"].get("entity")==entity
                    for k in scan["keys"] if len(k)==2 and scope.start<=k[0]<=scope.end and k[1]==entity}
            authority= [evidence_ref(books,k) for k in stock.get("sources",())]
            trace.update(official_keys=sorted(stock_keys),native_keys=sorted(native&stock_keys),
                         complete=bool(stock.get("complete") and authority and all(authority)))
            trace["sources"].extend(ref for ref in authority if ref)
            if stock.get("complete") and stock.get("sources") and not stock_keys and all(authority):
                proof=[]
                for key in stock["sources"]:
                    box=json.loads(books[key]["data"])
                    table=(box.get("tables") or [{}])[0]
                    entries=table.get("data",[])
                    if box.get("stat")!="ok" or not table.get("subtitle","").startswith(entity) or table.get("totalCount")!=len(entries):
                        continue
                    selected=[]
                    for item in entries:
                        stamp=r123_supplemental.observation_date(item[0])
                        if scope.start<=stamp<=scope.end:
                            selected.append(item)
                    if selected and all(len(item)>=7 and item[1].replace(",","").isdigit() and int(item[1].replace(",",""))==0 and
                                        all(value.strip() in {"-","--"} for value in item[3:7]) for item in selected):
                        proof.extend(r123_supplemental.observation_date(item[0]) for item in selected)
                if proof and set(proof) == set(files.days(scope.start,scope.end)):
                    trace.update(proof_state="EXPLICIT_NO_TRADE_PRICE",no_trade_fields_verified=True,no_trade_days=sorted(proof))
        if ds == "CrudeOilPrices" and row.get("reason")=="AUTHORIZED_NATIVE_ID_UNIVERSE_REQUIRES_SOURCE_INDEX":
            allowed={i for p in normal for i in p.get("identities",())}
            shown={o["receipt"].get("entity") for o in by_ds.get(ds,()) if o["status"]=="DUAL_SHA_VERIFIED" and o["keys"]}
            if allowed and allowed<=shown:
                trace.update(proof_state="EXACT_AUTHORIZED_UNIVERSE",native_ids=sorted(allowed),contract_sha256=digest(encode(normal)))
        if row.get("reason")=="ARCHIVE_PRECEDES_DOCUMENTED_CUTOFF":
            floor=archive.get("publisher_boundary",{}).get("finmind_documented_start") or []
            first=archive.get("native_source_first_last") or {}
            eligible=by_receipt.get(first.get("first_receipt_id"))
            if floor and eligible and eligible["status"]=="DUAL_SHA_VERIFIED" and eligible["native_dates"] and min(eligible["native_dates"])<min(floor):
                trace.update(proof_state="EXACT_EARLIER_NATIVE_CAPTURE",observed=min(eligible["native_dates"]),documented=min(floor),
                             receipt=eligible["receipt"])
        if row.get("r123_state")=="BEFORE_PRODUCT_LISTING" and ds=="TaiwanOptionOpenInterestLargeTraders" and entity=="TXO":
            key="TAIFEXHistory.html"
            item=books.get(key)
            if item and scope.end and scope.end < "2001-12-24":
                content=re.sub(r"<[^>]*>"," ",item["data"].decode("utf-8","replace"))
                if re.search(r"(?:90|2001)\s*[/.年]\s*12\s*[/.月]\s*24[^\n]{0,120}(?:臺指選擇權|台指選擇權)",content):
                    trace.update(proof_state="VERIFIED_PRELISTING_LIMITATION",listing_date="2001-12-24",
                                 negative_predicate="BEFORE_OFFICIAL_PRODUCT_LAUNCH")
                    trace["sources"].append(evidence_ref(books,key))
        output[ident]=trace
    return output


def contract_windows(specs, scans, recorded, limit):
    """Compute missing native keys across any qualified contract. Scope and negative cache precede allocation."""
    actual = defaultdict(set)
    queried_empty = set()
    for row in scans:
        if row["status"] != "DUAL_SHA_VERIFIED":
            continue
        entry=row["receipt"]
        actual[entry["dataset"],entry.get("entity")].update(map(tuple,row["keys"]))
        if not row["rows"]:
            queried_empty.add(digest(encode(entry["query"])))
    unique = {}
    for proposal in specs:
        qsha = digest(encode(proposal["parameters"]))
        if qsha in unique:
            require(digest(encode(proposal))==digest(encode(unique[qsha])),"P2_PROVIDER_QUERY_WITH_CONFLICTING_PROOF")
        else:
            unique[qsha]=proposal
    plan, attempts_left = [], limit
    for qsha,proposal in unique.items():
        ds,contract = proposal["dataset"],proposal["contract"]
        expected = set(map(tuple,proposal["expected_keys"]))
        missing = expected - actual[ds,proposal.get("symbol")]
        policy={k:proposal[k] for k in ("dataset","parameters","symbol","start","end","mode","source_ref","seed_ref")}
        version = digest(encode(contract))
        ident = digest(encode([rules.RULE, policy, version, sorted(missing)]))
        known_empty=qsha in queried_empty or qsha in recorded.get("empty_parameter_hashes",())
        spent=recorded.get("attempts",{}).get(ident,0)
        # Old legal empty requests become new work only if a new positive native provider witness exists for the same key.
        condition="NO_EXPECTED_NATIVE_GAP" if not missing else "REUSE_EXACT_EMPTY_NO_NEW_PROVIDER_EVIDENCE" if known_empty and not proposal.get("new_positive_provider_proof") else None
        if spent>=3:
            condition="TECHNICAL_BLOCKED_RETRY_EXHAUSTED"
        if not condition and attempts_left<3-spent:
            condition="STOPPED_BY_BUDGET"
        enabled=condition is None
        if enabled:
            attempts_left-=3-spent
        plan.append(policy|{"plan_version":rules.RULE,"contract_version":version,"task_id":ident,
                            "request_identity":qsha,"missing_keys":sorted(missing),"expected_keys":sorted(expected),
                            "admission":"DISPATCHABLE" if enabled else condition,"attempt_limit":3,"prior_attempts":spent})
    return plan


def canary_specs(books, scans, recipes):
    probe = "bot_20261126"
    day = "2026-11-26"
    source = books.get(probe)
    if not source or not any(len(row)>=6 and row[0].startswith("2026/11/26") and "USD" in row[1]
                             for row in sources.TableHTML(source["data"]).rows):
        return []
    validated = [r for r in scans if r["receipt"]["dataset"]==sources.FX and r["status"]=="DUAL_SHA_VERIFIED" and
                 r["query_shape"]=="LEGAL_SINGLE_DAY" and r["native_dates"]==["2026-11-27"] and r["keys"]]
    plan=recipes[sources.FX]["normal"][0]
    if not validated or not plan["interval"][0]<=day<=plan["interval"][1] or plan["mode"] in FORBIDDEN:
        return []
    return [{"dataset":sources.FX,"symbol":None,"start":day,"end":day,"mode":"MARKET_DAY", "contract":plan["contract"],
             "parameters":{"dataset":sources.FX,"start_date":day,"end_date":day}, "expected_keys":[(day,"USD")],
             "source_ref":evidence_ref(books,probe),"seed_ref":validated[0]["receipt"]["files"][0],
             "proof_scope":"PUBLISHER_DATE_AND_CURRENCY_ACTIVITY_PLUS_BACKER_MARKET_DAY_CONTRACT"}]


def rerun_b11(catalog, scans, matrix, books, graph, decisions):
    positives = defaultdict(set)
    problem_shapes = defaultdict(Counter)
    for row in scans:
        ref=row["receipt"]
        if row["status"]=="DUAL_SHA_VERIFIED" and row["query_shape"] not in {"RETURNED_OUTSIDE_QUERY_BOUNDS"}:
            positives[ref["dataset"],ref.get("entity")].update(map(tuple,row["keys"]))
            problem_shapes[ref["dataset"]][row["query_shape"]]+=1
    by_decision={r["case_id"]:r for r in decisions}
    month_source=books.get("ndc_monthly_native",{}).get("data")
    months={(d,) for d in r125_reconcile.ndc_months(month_source)}
    keys_by_dataset=defaultdict(set)
    for (ds, _), keys in positives.items():
        keys_by_dataset[ds].update(keys)
    result=[]
    for ds,r in sorted(catalog.items()):
        c=keys_by_dataset[ds]
        associated=graph["dataset_cases"][ds]
        rule={"dataset":ds,"rule":rules.RULE,"native_grain":r.get("grain"),
              "contract_sha256":digest(encode(r)),"registered_modes":sorted({p["mode"] for p in r["normal"]}),
              "case_ids":associated,"open_cases":sum(not by_decision[i]["closed"] for i in associated),
              "archive_readback_classes":dict(problem_shapes[ds]), "values_and_pit_separate":True,
              "scope":"BRONZE_NATIVE_KEYS","native_historical_certification":"UNKNOWN","partitions":[]}
        if ds==sources.BI and months:
            rule["partitions"]=[{"scope":"CURRENT_NDC_REVISED_MONTHLY_FILE","from":min(months)[0],"through":max(months)[0],
                                 "certificate":"REVISED_OFFICIAL_KEYSET_COVERED" if months<=c else "REVISED_MONTHS_HAVE_GAPS",
                                 "evidence":evidence_ref(books,"ndc_monthly_native"),
                                 "sets":rules.coverage_set(months,c&months,c,set(),a_complete=True)}]
        for g in matrix["settlement_groups"]:
            if g["dataset"]!=ds:
                continue
            a={tuple(k) for k in g["keys"]}
            observed=positives[ds,g["product"]]
            rule["partitions"].append({"scope":g["product"],"certificate":"PUBLISHER_KEYS_COVERED" if a and a<=observed else "PROVIDER_NATIVE_KEYS_UNPROVEN",
                                       "sets":rules.coverage_set(a,observed,observed,set(),a_complete=True)})
        if ds==rules.STOCK:
            for group in matrix["stock_groups"]:
                a={tuple(k) for k in group["keys"]}
                evidence=[evidence_ref(books,key) for key in sorted(set(group["source_for_day"].values()))]
                if not a or not evidence or not all(evidence):
                    continue
                captured=positives[ds,group["issuer"]]&a
                rule["partitions"].append({"scope":group["stock_scope_id"],"certificate":"TPEx_PUBLISHER_WINDOW_REPLAYED",
                                           "sets":rules.coverage_set(a,captured,captured,a,a_complete=True),"source":evidence})
        rule["core_and_extended"]={}
        for era,wanted in (("core_since_2000",lambda d:d>="2000-01-01"),("extension_before_2000",lambda d:d<"2000-01-01")):
            era_positives={k for k in c if re.fullmatch(r"\d{4}-\d{2}-\d{2}",k[0]) and wanted(k[0])}
            authority={k for k in months if wanted(k[0])} if ds==sources.BI else set()
            rule["core_and_extended"][era]=rules.coverage_set(authority,era_positives,era_positives,set(),a_complete=bool(authority))
        result.append(rule)
    require(len(result)==70,"P2_REASSESSED_DATASET_ROSTER")
    return result
