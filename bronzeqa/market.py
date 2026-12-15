"""In-process evidence-only cross checks for unadjusted Taiwan daily prices.

The archive/HTML readers adapt QA-002 Round 2 parser/extract.py. Never treat a
four-digit symbol as definitive proof of identity or a missing row as proof
of a missing trade. Input observations are transient. Only exceptions,
fingerprints and counts survive reconcile(). Never serialize inspect_market()
directly to a durable receipt.
"""
from collections import Counter
from contextlib import closing
from datetime import date
from decimal import Decimal as D
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit, parse_qs
import csv
import gzip
import hashlib
import html
import io
import json
import re
import sqlite3
import zipfile
import zlib

FIELDS='open high low close volume amount trades'.split()
FM_FIELDS='open max min close Trading_Volume Trading_money Trading_turnover'.split()
MANAGED='管理股票'
OTC='上櫃股票行情'
TW_FIELDS='證券代號 證券名稱 開盤價 最高價 最低價 收盤價 成交股數 成交金額 成交筆數'.split()
OTC_FIELDS='代號 名稱 開盤 最高 最低 收盤 成交股數 成交金額(元) 成交筆數'.split()
CSV_FIELDS='代號 名稱 收盤 漲跌 開盤 最高 最低 均價 成交股數 成交金額(元) 成交筆數'.split()
HTML_FIELDS='股票代號 證券名稱 收盤價 漲跌 開盤價 最高價 最低價 均價 成交股數 成交金額(元) 成交筆數'.split()
MAXRAW=64*1024*1024
MISSING={'','--','---','----','-----','------','None','-','除權','除息','除權息','N/A','X','—','*','─'}
NUMERIC=re.compile(r'-?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?')
IDENT=re.compile(r'[1-9]\d{3}')
SUFFIX=re.compile(r'[1-9]\d{3}[A-Z][0-9]?')
TAGS=re.compile(r'<[^>]*>')
FORMAT_DATE=re.compile(r'(\d{4})[-/]?(\d\d)[-/]?(\d\d)')
HTML_LINE=re.compile(r'<tr\b[^>]*>(.*?)</tr>',re.I|re.S)
HTML_CELL=re.compile(r'<td\b[^>]*>(.*?)</td>',re.I|re.S)


def sha(b):return hashlib.sha256(b).hexdigest()


def check(ok,why):
    if not ok:raise ValueError(why)


def no_dups(pairs):
    result=dict(pairs)
    check(len(pairs)==len(result),'duplicate JSON field')
    return result


def load(b):
    return json.loads(b,object_pairs_hook=no_dups,parse_float=D,parse_constant=lambda x:check(False,'non-finite'))


def day(x):
    p=FORMAT_DATE.fullmatch(str(x))
    check(p,'unrecognized daily date '+str(x)[:20])
    return date(*map(int,p.groups())).isoformat()


def roc(y,m,d):
    y=int(y); return date(y+1911 if y<1911 else y,int(m),int(d)).isoformat()


def kind(s,t):
    if t=='post_managed_section':return 'section_unknown'
    if t=='二類股票':return 'secondary'
    if t==MANAGED:return 'managed'
    if s.startswith('91'):return 'tdr'
    if IDENT.fullmatch(s):return 'common4'
    if SUFFIX.fullmatch(s):return 'suffix'
    return 'other'


def num(x):
    if x is None:return ''
    if type(x) in (D,int):
        if not x:return '0'
        check(len(str(x))<=48 and -15<=D(x).adjusted()<=30,'numeric range')
        check(x>=0,'negative numeric value')
        return str(x)
    v=str(x)
    if '<' in v:v=html.unescape(TAGS.sub('',v))
    v=v.strip().lstrip('⊕⊙▲▼△▽+').strip()
    if v in MISSING:return ''
    if v.startswith('.'):v='0'+v
    check(len(v)<=48 and NUMERIC.fullmatch(v),'invalid numeric display '+repr(v[:40]))
    n=D(v.replace(',',''))
    check(n>=0,'negative display')
    return str(n)


def oracle(s):
    """Oracle pagination without closing cells. Require headers, date and the
    complete 13 values in each quote. Keep uncertain post-section rows apart."""
    expected='代號 證券名稱 收盤價 漲跌 開盤價 最高價 最低價 均價 成交股數 成交金額 成交筆數 最後委買價 最後委賣價'.split()
    dt=None; headers=0; table=OTC
    s=re.sub(r'<script\b.*?</script>','',s,flags=re.I|re.S)
    check(OTC in s and '證券櫃檯買賣中心' in s,'Oracle TPEx missing report title')
    for tr in re.split(r'<tr\b[^>]*>',s,flags=re.I)[1:]:
        cells=[''.join(html.unescape(TAGS.sub('',c)).split()) for c in re.split(r'<td\b[^>]*>',tr,flags=re.I)[1:]]
        row=[c for c in cells if c]
        if not row:
            if table==MANAGED and re.search('colspan=40',tr,re.I):table='post_managed_section'
            continue
        if any('資料日期' in part for part in row):
            value=re.search(r'資料日期[:：]?(\d{6,7})',''.join(row))
            check(value,'TPEx Oracle date')
            v=value[1]
            reported=roc(v[:-4],v[-4:-2],v[-2:])
            check(not dt or dt==reported,'conflicting page dates')
            dt=reported
            continue
        if row[0]=='代號':
            check(row[:11]==expected[:11] and len(row)>=11,'Oracle header changed')
            headers+=1
            continue
        if MANAGED in row[0]:table=MANAGED;continue
        if '二類股票' in row[0]:table='二類股票';continue
        if row[0][:1].isdigit():
            check(headers and dt and len(row)==13,'Oracle TPEx data width/date '+str(len(row)))
            yield dt,table,row[0],row[1],[row[i] for i in (4,5,6,2,8,9,10)]



def exchange(b,market):
    bb=b.lstrip(b' \t\n\r\xef\xbb\xbf')
    if bb.startswith(b'{'):
        v=load(bb)
        check(str(v.get('stat','OK')).lower() in ('ok','success'),'exchange JSON status')
        dt=day(v['date']); found=False
        for t in v['tables']:
            title=t.get('title','').strip()
            h=[f.strip() for f in t.get('fields',[])]
            if market=='TWSE' and '每日收盤行情' in title and '證券代號' in h:
                names=TW_FIELDS
            elif market=='TPEx' and title in (OTC,MANAGED):
                names=OTC_FIELDS
            else:continue
            if title!=MANAGED:found=True
            check(all(h.count(n)==1 for n in names),'exchange JSON header')
            idx=[h.index(n) for n in names]
            if t.get('date') and str(t['date']).isdigit() and len(str(t['date']))==8:
                check(day(t['date'])==dt,'exchange table date mismatch')
            if t.get('totalCount') is not None:
                check(int(t['totalCount'])==len(t.get('data',[])),'exchange JSON table truncated')
            for r in t.get('data',[]):
                check(len(r)==len(h),'exchange JSON width')
                yield dt,title,str(r[idx[0]]).strip(),str(r[idx[1]]).strip(),[r[i] for i in idx[2:]]
        check(found,'no daily quote table')
        return
    check(market=='TPEx','unexpected non-JSON exchange format')
    try:s=bb.decode('utf-8-sig')
    except UnicodeDecodeError:s=bb.decode('cp950')
    # RSTA3104 has 17 header elements but 19 data cells. The two marker
    # cells beside close and change do not contain the numeric quote.
    table=OTC
    if bb[:128].lower().find(b'<html')>=0:
        if '資料日期' in s and '交易日期' not in s:
            yield from oracle(s)
            return
        d=re.search(r'交易日期[:：]\s*([0-9]+)年([0-9]+)月([0-9]+)日',s)
        check(d and OTC in s,'TPEx HTML date or market')
        dt=roc(*d.groups())
        for j,tr in enumerate(HTML_LINE.findall(s)):
            row=[''.join(html.unescape(TAGS.sub('',v)).split()) for v in HTML_CELL.findall(tr)]
            if j==0:
                check(row[:11]==HTML_FIELDS,'TPEx HTML header')
                cols=re.findall(r'<td\b([^>]*)>',tr,re.I)
                spans=[2 if re.search(r'colspan\s*=\s*[\x22\x27]?2',c,re.I) else 1 for c in cols]
                check(len(cols)==17 and spans[3]==2 and sum(spans)==16+spans[2]+1,'HTML header span')
                width=sum(spans)
                offsets=(6,7,8,3,10,11,12) if width==19 else (5,6,7,2,9,10,11)
                continue
            if len(row)==1 and MANAGED in row[0]:table=MANAGED;continue
            if len(row)==1 and '二類股票' in row[0]:table='二類股票';continue
            if not row or not row[0][:1].isdigit():continue
            check(len(row)==width,'TPEx HTML column count '+str(len(row)))
            yield dt,table,row[0],row[1],[row[i] for i in offsets]
        return
    lines=s.splitlines()
    check(len(lines)>2 and OTC in lines[0],'TPEx CSV title')
    d=re.fullmatch(r'資料日期[:：]\s*([0-9]+)/([0-9]+)/([0-9]+)',lines[1].strip())
    check(d,'TPEx CSV date')
    dt=roc(*d.groups())
    rows=csv.reader(lines[2:])
    check([x.strip() for x in next(rows)[:11]]==CSV_FIELDS,'TPEx CSV header')
    for r in rows:
        if not r:continue
        code=r[0].strip()
        if code in (MANAGED,'二類股票'):table=code;continue
        if not code[:1].isdigit():continue
        check(len(r)>=11,'TPEx CSV width')
        yield dt,table,code,r[1].strip(),[r[i] for i in (4,5,6,2,8,9,10)]


def expectation(x,m,f):
    dates=[]
    for v in (x.get('period'),x.get('date'),f.get('date'),f.get('month')):
        if not v:continue
        if re.fullmatch(r'\d{4}-\d\d',str(v)):dates.append(str(v))
        elif FORMAT_DATE.fullmatch(str(v)):dates.append(day(v))
        else:check(False,'unsupported expected date '+str(v)[:20])
    u=x.get('url','')
    if u:
        parts=urlsplit(u)
        host=parts.hostname or ''
        domain=m.lower()+('.org.tw' if m=='TPEx' else '.com.tw')
        check(host==domain or host.endswith('.'+domain),'exchange URL host mismatch')
        for q in parse_qs(parts.query).get('date',[]):
            if FORMAT_DATE.fullmatch(q):dates.append(day(q))
    return dates

WATCH = {'TWSE', 'TPEx', 'FinMind_Backer'}
EXACT = 'shares_TWD'
SMALL = 'thousand_shares_thousand_TWD'
CLOSE = 'close_only'
PRICE_CATEGORIES = {'prices', 'prices_indices'}
MAX_EXPANDED = 256 * 1024 * 1024
MAX_ROWS = 180000
FM_TITLE = re.compile(
    r'TaiwanStockPrice__(MARKET_DAY|ENTITY_RANGE|[A-Za-z0-9]+)__'
    r'(\d{4}-\d\d-\d\d)__(\d{4}-\d\d-\d\d)(?:__|\.)'
)


def _provider(blob, title):
    manifest = FM_TITLE.match(title)
    check(manifest is not None, 'unverified provider range')
    mode, begin, end = manifest.groups()
    begin, end = day(begin), day(end)
    check(begin <= end and (mode != 'MARKET_DAY' or begin == end), 'date')
    if blob.startswith(b'\x1f\x8b'):
        with gzip.GzipFile(fileobj=io.BytesIO(blob)) as f:
            blob = f.read(MAXRAW + 1)
    check(len(blob) <= MAXRAW, 'size')
    obj = load(blob)
    check(obj.get('status') == 200 and obj.get('msg') == 'success', 'api')
    check(isinstance(obj.get('data'), list) and obj['data'], 'empty')
    for rec in obj['data']:
        d, code = day(rec['date']), rec['stock_id']
        check(isinstance(code, str) and code.strip() == code and code, 'id')
        check(begin <= d <= end, 'wrong date')
        check(mode in ('MARKET_DAY', 'ENTITY_RANGE') or code == mode, 'wrong entity')
        yield d, 'FULL' if mode == 'MARKET_DAY' else 'ENTITY', code, '', [rec[k] for k in FM_FIELDS]


def _historical(blob, market):
    """Parse TWSE historical closes or TPEx individual stock monthly table."""
    if market == 'TWSE':
        try:
            s = blob.decode('utf-8-sig')
        except UnicodeError:
            s = blob.decode('cp950')
        cells = iter(csv.reader(io.StringIO(s), strict=True))
        head = next(cells, [''])[0]
        mat = re.search(r'(\d+)年(\d+)月\s+(\w+)\s+.*日收盤價', head)
        check(mat is not None and next(cells, [])[:2] == ['日期', '收盤價'], 'stock monthly')
        prefix = roc(mat[1], mat[2], 1)[:7]
        for row in cells:
            if not row or not row[0].strip()[:1].isdigit():
                continue
            d = roc(*row[0].strip().split('/'))
            check(d[:7] == prefix, 'mixed month')
            yield d, CLOSE, mat[3], '', [None, None, None, row[1], None, None, None]
    else:
        doc = load(blob)
        check(str(doc.get('stat', 'ok')).lower() in ('ok', 'success'), 'status')
        t = doc['tables'][0]
        check(t['title'] == '個股日成交資訊', 'table')
        check([''.join(x.split()) for x in t['fields']] ==
              '日期 成交仟股 成交仟元 開盤 最高 最低 收盤 漲跌 筆數'.split(), 'units')
        code = t['subtitle'].split()[0]
        check(t.get('totalCount') is None or int(t['totalCount']) == len(t['data']), 'rows')
        for r in t['data']:
            d = roc(*r[0].strip().removesuffix('*').removesuffix('＊').split('/'))
            check(len(r) == 9 and d[:7] == day(t['date'])[:7], 'date or width')
            yield d, SMALL, code, '', [r[i] for i in (3, 4, 5, 6, 1, 2, 8)]


def _payloads(blob, market, meta):
    if meta.get('archive_kind') != 'zip' and not blob.startswith(b'PK'):
        yield -1, blob, {}
        return
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        names = z.namelist()
        check(len(names) == len(set(names)) <= 8000, 'ZIP duplicate / size')
        manifest, = set(names) & {'manifest.json', 'unit_manifest.json'}
        check(z.getinfo(manifest).file_size <= MAXRAW, 'manifest limit')
        doc = load(z.read(manifest))
        entries = doc if isinstance(doc, list) else doc.get('units', doc.get('receipts'))
        check(entries and isinstance(entries, list), 'no entries')
        seen = set()
        budget = MAX_EXPANDED
        for item in entries:
            if item.get('category', item.get('dataset')) not in PRICE_CATEGORIES:
                continue
            name = item['file']
            check(name not in seen and item.get('source', market) == market, 'manifest')
            seen.add(name)
            info = z.getinfo(name)
            budget -= info.file_size
            check(info.file_size <= MAXRAW and budget >= 0, 'member limit')
            data = z.read(info)
            check(item.get('http_status') in (None, 200, '200'), 'response status')
            check(not item.get('sha256') or sha(data) == item['sha256'], 'checksum')
            yield names.index(name), data, item


def _quote_rows(data, market, title):
    if market == 'FM':
        return _provider(data, title)
    if market == 'TWSE' and not data.lstrip().startswith((b'{', b'\xef\xbb\xbf{')):
        return _historical(data, market)
    if market == 'TPEx' and '個股日成交資訊'.encode() in data[:300]:
        return _historical(data, market)
    return exchange(data, market)


def _canon(x):
    v = num(x)
    if not v:
        return ''
    if not D(v):
        return '0'
    v = format(D(v), 'f')
    return v.rstrip('0').rstrip('.') if '.' in v else v


def inspect_market(blob: bytes, meta: dict) -> dict:
    """Return transient [date,symbol,venue,units,member_index,7 values] records.

    Call only for integrity-approved input. File and member IDs are references
    to immutable audit receipts. No bytes or raw row representations are saved.
    """
    src = meta.get('source')
    ret = {'issues': [], 'rows': [], 'file_id_source': str(meta.get('file_id', '')),
           'fm_market_days': [], 'excluded': 0}
    if src not in WATCH:
        return ret
    title = Path(meta.get('relative_path') or meta.get('title') or '').name
    fm = src == 'FinMind_Backer'
    if fm and (meta.get('dataset') or title.split('__')[0]) != 'TaiwanStockPrice':
        return ret
    market = 'FM' if fm else src
    period = str(meta.get('folder_period') or '')
    month = period if re.fullmatch(r'\d{4}-\d\d', period) else None
    try:
        check(not meta.get('stored_sha256') or sha(blob) == meta['stored_sha256'], 'checksum')
        # Entities are filed under one folder month, but can span years.
        # Validate the capture locally without joining any part of such a
        # response against a single monthly slice of official observations.
        request = FM_TITLE.match(title) if fm else None
        unbound_entity = bool(request and request[1] != 'MARKET_DAY' and (
            request[2][:7] != request[3][:7] or
            (month and request[2][:7] != month)))
        if unbound_entity:
            ret['issues'].append('FM_ENTITY_CROSS_PARTITION_UNMATCHED')
        for member, data, item in _payloads(blob, market, meta):
            check(len(data) <= MAXRAW, 'limit')
            expected = expectation(item, market, {'month': month}) if not fm else []
            # Unpackaged non-quote files are numerous. Only claim a price
            # parser when the file is positively identified.
            if not fm and member == -1 and meta.get('dataset') not in PRICE_CATEGORIES:
                stripped = data.lstrip(b' \r\t\n\xef\xbb\xbf')
                if stripped.startswith(b'{'):
                    relevant = ('每日收盤行情','個股日成交資訊','上櫃股票行情')
                    if not any(v.encode() in data or json.dumps(v)[1:-1].encode() in data for v in relevant):
                        if 'BULK' in title.upper():
                            ret['issues'].append('MARKET_UNCLASSIFIED_BULK')
                        continue
                elif not any(v.encode(enc) in data[:8192] for v in ('上櫃股票行情','日收盤價')
                             for enc in ('utf-8', 'cp950')):
                    continue
            seen = set()
            found = 0
            for dt, table, code, _, values in _quote_rows(data, market, title):
                check(all(dt.startswith(d) for d in expected), 'date')
                if table == 'FULL' and month:
                    check(dt.startswith(month), 'date')
                check((dt, code) not in seen, 'duplicate key')
                seen.add((dt, code))
                if kind(code, table) != 'common4':
                    ret['excluded'] += 1
                    continue
                unit = table if table in (SMALL, CLOSE, 'FULL', 'ENTITY') else EXACT
                normalized = [_canon(x) for x in values]
                check(len(normalized) == 7 and found < MAX_ROWS and len(ret['rows']) < MAX_ROWS,
                      'quote limit')
                if unbound_entity:
                    ret['excluded'] += 1
                else:
                    ret['rows'].append([dt, code, market, unit, member, *normalized])
                found += 1
                if table == 'FULL' and not ret['fm_market_days']:
                    ret['fm_market_days'].append(dt)
            if not found:
                ret['issues'].append('MARKET_EMPTY_OR_OUT_OF_SCOPE')
    except (ValueError, TypeError, KeyError, AttributeError, IndexError, ArithmeticError, OSError,
            EOFError, csv.Error, RuntimeError, zipfile.BadZipFile, zlib.error):
        # Reject the whole submitted capture on a malformed relevant member.
        ret.update(rows=[], fm_market_days=[], issues=ret['issues']+['MARKET_CAPTURE_REVIEW'])
    return ret


def _decision(group, complete):
    """One candidate stock-day. Values stay in the temporary working set."""
    views = {}
    flags = []
    counts = Counter()
    for _, _, venue, unit, _, *values in group:
        key = 'FM' if venue == 'FM' else venue
        identity = (unit if key != 'FM' else 'display', tuple(values))
        if key in views and views[key][0] != identity[0]:
            flags.append('SAME_SOURCE_DIFFERENT_UNITS_REVIEW')
        elif key in views and views[key] != identity:
            flags.append('SAME_SOURCE_CONFLICT')
        elif key in views:
            counts['identical_overlaps'] += 1
        views[key] = identity
    if 'TWSE' in views and 'TPEx' in views:
        flags.append('MARKET_COLLISION')
    if flags:
        return counts, sorted(set(flags))
    fm = views.pop('FM', (None, None))[1]
    if not views:
        return counts, ['FM_MARKET_UNCONFIRMED']
    market, (unit, off) = next(iter(views.items()))
    if not off[3] or off[3] == '0':
        flags.append('NO_OFFICIAL_CLOSE')
        if any(v and v != '0' for v in off[4:]):
            flags.append('TURNOVER_WITHOUT_CLOSE')
        if fm and fm[3] not in ('', '0'):
            flags.append('FM_CLOSE_WITHOUT_OFFICIAL_CLOSE')
        return counts, flags
    counts['official_priced'] += 1
    counts[market + '_priced'] += 1
    if not fm:
        flags.append('FM_MARKET_DAY_ROW_NOT_OBSERVED_IN_BATCH' if complete else 'FM_FULL_DAY_NOT_OBSERVED')
    elif fm[3] in ('', '0'):
        flags.append('FM_NO_CLOSE')
    elif fm[3] == off[3]:
        counts['same_close'] += 1
    if unit == SMALL:
        flags.append('THOUSAND_PRECISION_ONLY')
    if unit == CLOSE:
        flags.append('OFFICIAL_CLOSE_ONLY')
    # A close disagreement blocks attaching the provider's other fields.
    linked = fm is not None and fm[3] == off[3]
    combined = []
    for k, field in enumerate(FIELDS):
        a = off[k] if off[k] not in ('', '0') else None
        b = fm[k] if fm and fm[k] not in ('', '0') else None
        if unit == SMALL and k in (4, 5):
            # No documented rounding rule. Neither compare the displays
            # nor promote 1 thousand to exactly 1000 shares/dollars. Only a
            # provider linked by close may supply a base-unit observation.
            if a is not None:
                counts[field + '_thousands_display_only'] += 1
            a = None
        if a and b and a != b:
            flags.append('CONFLICT_' + field.upper())
            counts['conflict_fields'] += 1
            combined.append(None)
            continue
        if a:
            state = 'same_display' if b else 'official_only'
        elif b and linked:
            state = 'fm_only'
        else:
            state = 'unavailable'
            flags.append('UNAVAILABLE_' + field.upper())
        counts[field + '_' + state] += 1
        combined.append(a or (b if linked else None))
    counts['covered_display_fields'] += sum(v is not None for v in combined)
    if all(combined[:4]):
        op, high, low, close = map(D, combined[:4])
        if not low <= min(op, close) <= max(op, close) <= high:
            flags.append('OHLC_BOUNDS')
    if all(combined) and 'OHLC_BOUNDS' not in flags:
        counts['seven_displayed'] += 1
    return counts, flags


def reconcile(datasets, outdir: Path) -> dict:
    """SQLite lives only in a private temporary directory. Consume each capture
    once. Report observed cross-source evidence, never infer total coverage.
    """
    outdir = Path(outdir)
    outdir.mkdir(parents=True, exist_ok=True)
    issues = Counter()
    counts = Counter()
    days = set()
    refs = set()
    ex = outdir / 'market_exceptions.csv.gz'
    dest = outdir / 'market_summary.json'
    if dest.exists() or ex.exists():
        raise FileExistsError('use a fresh market audit directory')
    with TemporaryDirectory(prefix='bronze-qa-') as tmp, closing(
        sqlite3.connect(str(Path(tmp) / 'observations.sqlite'))
    ) as db:
        db.execute('PRAGMA cache_size=-16384')
        db.execute('PRAGMA temp_store=FILE')
        db.execute('CREATE TABLE q(d,c,m,u,ref,o,h,l,p,v,a,t)')
        for ds in datasets:
            counts['captures_seen'] += 1
            issues.update(ds.get('issues', []))
            counts['excluded_rows'] += int(ds.get('excluded', 0))
            rows = ds['rows']
            if not rows:
                continue
            fid = str(ds.get('file_id_source') or '')
            if not re.fullmatch(r'[A-Za-z0-9_-]{1,256}', fid):
                issues['UNBOUND_FILE_ID'] += 1
                continue
            counts['captures_with_quotes'] += 1
            refs.add(fid)
            counts['input_rows'] += len(rows)
            days.update(ds.get('fm_market_days', []))
            db.executemany('INSERT INTO q VALUES(?,?,?,?,?,?,?,?,?,?,?,?)', (
                (d, c, m, u, 'id:' + fid + '#' + str(ix), *vals)
                for d, c, m, u, ix, *vals in rows
            ))
            db.commit()
        db.execute('CREATE INDEX order_quotes ON q (d,c,m,ref)')
        ordered = db.execute('SELECT * FROM q ORDER BY d,c,m,ref')
        with ex.open('xb') as handle, gzip.GzipFile(
                filename='', mode='wb', fileobj=handle, mtime=0
        ) as gz, io.TextIOWrapper(gz, encoding='utf-8-sig', newline='') as out:
            writer = csv.writer(out)
            writer.writerow(['date', 'stock_id', 'market', 'flags', 'capture_ids', 'evidence_sha256'])
            for (dt, code), it in groupby(ordered, lambda r: r[:2]):
                group = list(it)
                counts['candidate_keys'] += 1
                results, flags = _decision(group, dt in days)
                counts.update(results)
                if flags:
                    counts['review_keys'] += 1
                    issues.update(flags)
                    writer.writerow([dt, code, '|'.join(sorted({r[2] for r in group})),
                                     '|'.join(flags), '|'.join(r[4] for r in group),
                                     sha(json.dumps(group, separators=(',', ':')).encode())])
    check(counts['official_priced'] * 7 == counts['covered_display_fields'] +
          counts['conflict_fields'] + sum(counts[k + '_unavailable'] for k in FIELDS), 'field balance')
    for key in ('official_priced', 'same_close', 'seven_displayed', 'conflict_fields',
                'covered_display_fields', 'candidate_keys', 'review_keys'):
        counts.setdefault(key, 0)
    with ex.open('rb') as stream:
        checksum = hashlib.file_digest(stream, 'sha256').hexdigest()
    summary = {
        'status': 'REVIEW' if refs or issues else 'NO_QUOTES',
        'scope': 'observed_numeric_candidates_not_security_master',
        'cross_partition_entity_join': False,
        'thousand_volume_amount_comparison': 'withheld_unknown_rounding',
        'market_universe_verified': False, 'true_missing_rate': None,
        'release_authorized': False, 'counts': dict(counts), 'issues': dict(issues),
        'observed_fm_market_days': len(days), 'unique_capture_ids': len(refs),
        'exceptions_sha256': checksum,
    }
    with dest.open('x', encoding='utf-8') as stream:
        json.dump(summary, stream, sort_keys=True, indent=2)
        stream.write('\n')
    return summary
