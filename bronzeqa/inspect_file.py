"""Read-only Bronze checks. No data rows, URLs or provider error text leave this module.

PASS is file-level evidence only. Exception codes describe observations, never
authorization to overwrite, to redownload from an arbitrary URL, or to publish.
"""
from __future__ import annotations

import codecs
import csv
import datetime as dt
import gzip
import hashlib
import io
import json
import re
import stat
import zipfile
import zlib
from collections import Counter
from decimal import Decimal, InvalidOperation
from html.parser import HTMLParser
from pathlib import PurePosixPath

MIB = 1 << 20
MAX_EXPANDED = 512 * MIB
MAX_ITEM = 256 * MIB
MAX_JSON = 48 * MIB
MAX_MEMBERS = 20000
CHUNK = 1 << 20
_PRICES = ('open', 'max', 'min', 'close', 'Trading_Volume', 'Trading_money', 'Trading_turnover')
_QUOTES = ('開盤', '最高', '最低', '收盤', '成交股數', '成交金額', '成交筆數')
_DATE_PAIR = re.compile(r'__(\d{4}-\d\d-\d\d)__(\d{4}-\d\d-\d\d)(?=__|\.)')
_LABEL = re.compile(r'<[^>]*>')
_NUMBER = re.compile(r'[-+]?(?:\d+(?:\.\d*)?|\.\d+)$')
_MISSING = {'', '--', '---', '----', '-----', '-', '—', 'N/A', 'X', '*', '除權', '除息', '除權息'}
_MONTH = re.compile(r'\d{4}-(?:0[1-9]|1[0-2])')
_BAD_PAGE = re.compile(
    r'<title[^>]*>[^<]{0,140}(?:access denied|bad gateway|403|404|502|503|captcha|just a moment|server error|禁止存取|系統忙碌|無法連線)'
    r'|too many requests|request (?:blocked|rejected)|cf-chl-|the requested URL was rejected|查詢過於頻繁|請勿頻繁|異常流量', re.I)
_LARGE_TOKEN = re.compile(rb'\s*(?:"(?:[^"\\\x00-\x1f]++|\\(?:["\\/bfnrt]|u[0-9a-fA-F]{4}))*+"|true|false|null|-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?|[][{}:,])')
_SPACE = re.compile(rb'[ \t\r\n]*')
_LIMITS = {'FinMind_Backer','FinMind','TWSE','TPEx','NDC','TAIFEX','TDCC','MOPS'}


class _Limit(Exception):
    pass


def _sha(b):
    return hashlib.sha256(b).hexdigest()


def _encoding(raw):
    for enc in ('utf-8-sig','cp950','big5'):
        try:
            check = codecs.getincrementaldecoder(enc)(errors='strict')
            for i in range(0,len(raw),CHUNK):
                if '\ufffd' in check.decode(raw[i:i+CHUNK]):
                    return None
            check.decode(b'', final=True)
            return enc
        except UnicodeDecodeError:
            continue
    return None


def _date(s):
    s = str(s).strip()
    if re.fullmatch(r'\d{8}', s):
        return dt.date.fromisoformat(s).isoformat()
    if re.fullmatch(r'\d{4}-\d{2}-\d{2}',s):
        return dt.date.fromisoformat(s).isoformat()
    m = re.fullmatch(r'(\d{2,4})[/年-](\d{1,2})[/月-](\d{1,2})日?',s)
    if not m:
        raise ValueError
    y,mo,d=map(int,m.groups())
    return dt.date(y+1911 if y<1000 else y,mo,d).isoformat()


def _bad_number(*args):
    raise ValueError


def _num(v):
    if v is None:
        return None
    if isinstance(v,(int,Decimal)) and not isinstance(v,bool):
        return v
    s=_LABEL.sub('',str(v)).strip().lstrip('⊕⊙▲▼△▽').strip()
    if s in _MISSING:
        return None
    if ',' in s:
        if not re.fullmatch(r'[-+]?\d{1,3}(?:,\d{3})+(?:\.\d+)?',s):
            raise ValueError
        s=s.replace(',','')
    if not _NUMBER.fullmatch(s):
        raise ValueError
    return Decimal(s)


def _large_json(b):
    """Validate UTF-8 JSON grammar without building a TAIFEX-sized object tree."""
    # The content has already passed chunked strict UTF-8 validation.
    pos=3 if b.startswith(codecs.BOM_UTF8) else 0
    def token():
        nonlocal pos
        pos=_SPACE.match(b,pos).end()
        if b[pos:pos+1] in (b'\f', b'\v'):
            raise ValueError
        m=_LARGE_TOKEN.match(b,pos)
        if not m:
            raise ValueError
        kind=b[pos:pos+1]
        pos=m.end()
        return kind
    def value(t,depth=0):
        if depth>96:
            raise _Limit
        if t in (b'[',b'{'):
            end=b']' if t==b'[' else b'}'
            u=token()
            if u==end:
                return
            while True:
                if t==b'{':
                    if u!=b'"' or token()!=b':':
                        raise ValueError
                    u=token()
                value(u,depth+1)
                u=token()
                if u==end:
                    return
                if u!=b',':
                    raise ValueError
                u=token()
        elif t in (b']',b'}',b',',b':'):
            raise ValueError
    value(token())
    if _SPACE.match(b,pos).end()!=len(b):
        raise ValueError


class _Tables(HTMLParser):
    """Inspect actual HTML rows. Nested rows use their own cell buffers."""
    def __init__(self,emit):
        super().__init__(convert_charrefs=True)
        self.emit=emit
        self.stack=[]
        self.open_tables=0
        self.closed_tables=0
        self.count=0

    def handle_starttag(self,tag,attrs):
        if tag=='table':
            self.open_tables+=1
        elif tag=='tr':
            self.stack.append([])
        elif tag in ('td','th') and self.stack:
            self.stack[-1].append([])

    def handle_data(self,data):
        if self.stack and self.stack[-1]:
            self.stack[-1][-1].append(data)

    def handle_endtag(self,tag):
        if tag=='table':
            self.closed_tables+=1
        elif tag=='tr' and self.stack:
            row=[''.join(c).strip()for c in self.stack.pop()]
            if row:
                self.count+=1
                self.emit(row)


class _Scan:
    def __init__(self,meta):
        self.meta=meta
        self.path=meta.get('relative_path','') or ''
        self.source=meta.get('source','')
        self.period=meta.get('folder_period','')
        self.dataset=meta.get('dataset') or self.path.rsplit('/',1)[-1].split('__')[0]
        self.alerts=Counter()
        self.hard=set()
        self.formats=Counter()
        self.records=self.members=self.expanded=0
        self.first={}
        self.current=-1
        self.schema=set()
        self.start=self.end=''

    def note(self,code,hard=False):
        self.alerts[code]+=1
        if hard:
            self.hard.add(code)
        self.first.setdefault(code,self.current)

    def result(self):
        return {'status':'ERROR' if self.hard else 'REVIEW' if self.alerts else 'PASS',
                'issues':sorted(self.alerts),'records':self.records,'members':self.members,
                'expanded_bytes':self.expanded,'formats':dict(self.formats),
                'issue_counts':dict(self.alerts),'first_member_index':self.first,
                'date_min':self.start,'date_max':self.end,
                'schema_sha256':_sha('\n'.join(sorted(self.schema)).encode()) if self.schema else ''}

    def header(self,names):
        if len(self.schema)>2048:
            raise _Limit
        self.schema.add(_sha(json.dumps(names,ensure_ascii=False).encode()))

    def day(self,s,expected=''):
        try:
            d=_date(s)
        except (TypeError,ValueError,OverflowError):
            self.note('DATE_INVALID')
            return ''
        if not self.start or self.start>d:
            self.start=d
        if self.end<d:
            self.end=d
        if expected:
            try:
                if _date(expected)!=d:
                    self.note('REQUEST_DATE_MISMATCH')
            except ValueError:
                self.note('REQUEST_DATE_UNRESOLVED')
        elif _MONTH.fullmatch(self.period or '') and not d.startswith(self.period):
            self.note('FOLDER_PERIOD_MISMATCH')
        return d

    def prices(self,v):
        try:
            op,hi,lo,cl,vol,amt,n=map(_num,v)
            if any(x is not None and x<0 for x in (op,hi,lo,cl,vol,amt,n)):
                self.note('NEGATIVE_PRICE_OR_ACTIVITY')
            if any(x is None for x in (vol,amt,n)):
                self.note('ACTIVITY_FIELD_MISSING')
            # A zero or dash is never promoted to a valid close. A traded odd lot
            # may coexist with missing regular-session OHLC.
            if cl and (not op or not hi or not lo):
                self.note('PARTIAL_OHLC')
            elif not cl and any((vol,amt,n)):
                self.note('ACTIVITY_WITHOUT_CLOSE')
            if hi and lo and (hi<lo or any(x and not lo<=x<=hi for x in (op,cl))):
                self.note('PRICE_RANGE_REVIEW')
        except (ValueError,InvalidOperation):
            self.note('NUMERIC_TEXT_UNRECOGNIZED')

    def backer(self,o):
        if not isinstance(o,dict) or str(o.get('status'))!='200' or str(o.get('msg')).lower()!='success':
            self.note('FINMIND_API_RESPONSE',True)
            return
        data=o.get('data')
        if not isinstance(data,list):
            self.note('FINMIND_DATA_SCHEMA')
            return
        if not data:
            self.note('EMPTY_RESPONSE_UNCONFIRMED')
            return
        spec=self.path.rsplit('/',1)[-1].split('__')
        if len(spec)>1 and spec[0]!=self.dataset:
            self.note('DATASET_MISMATCH')
        dates=_DATE_PAIR.search(self.path)
        lo,hi=dates.groups() if dates else ('','')
        if lo:
            try:
                if _date(lo)>_date(hi):
                    raise ValueError
            except ValueError:
                self.note('REQUEST_DATE_INVALID')
            if len(spec)>1 and spec[1]=='MARKET_DAY' and lo!=hi:
                self.note('REQUEST_DATE_MISMATCH')
        elif self.dataset=='TaiwanStockPrice':
            self.note('REQUEST_RANGE_UNKNOWN')
        prior=None
        seen=set()
        days={}
        for r in data:
            if not isinstance(r,dict) or not r:
                self.note('RECORD_STRUCTURE')
                continue
            self.records+=1
            names=tuple(r)
            if names!=prior:
                if prior and set(names)!=set(prior):
                    self.note('SCHEMA_DRIFT')
                self.header(names)
                prior=names
            d=r.get('date')
            if d is not None:
                if not isinstance(d,str):
                    self.note('DATE_INVALID')
                elif d not in days:
                    try:
                        day=_date(d)
                        if lo and not lo<=day<=hi:
                            self.note('REQUEST_DATE_MISMATCH')
                        days[d]=self.day(day, day if lo else '')
                    except ValueError:
                        self.note('DATE_INVALID')
            elif self.dataset=='TaiwanStockPrice':
                self.note('DATE_MISSING')
            if self.dataset=='TaiwanStockPrice':
                i=r.get('stock_id')
                if not (isinstance(i,str) and i.strip()):
                    self.note('SECURITY_ID_MISSING_OR_COERCED')
                elif isinstance(d,str):
                    if (d,i) in seen:
                        self.note('DUPLICATE_DATE_SECURITY')
                    seen.add((d,i))
                if not all(k in r for k in _PRICES):
                    self.note('PRICE_COLUMNS_MISSING')
                else:
                    self.prices([r[k]for k in _PRICES])
        if lo and len(spec)>1 and spec[1]=='MARKET_DAY' and _MONTH.fullmatch(self.period or '') and not lo.startswith(self.period):
            self.note('FOLDER_PERIOD_MISMATCH')
        if self.dataset!='TaiwanStockPrice':
            self.note('FINMIND_DATASET_SEMANTICS_UNVERIFIED')

    def exchange(self,o,expect,category):
        if str(o.get('stat','')).lower()!='ok':
            self.note('EXCHANGE_STATUS_UNCONFIRMED')
        if o.get('date'):
            self.day(o['date'],expect)
        elif expect or category in ('prices','prices_indices'):
            self.note('DATE_MISSING')
        tabs=o.get('tables',[o])
        if not isinstance(tabs,list):
            self.note('EXCHANGE_TABLE_LAYOUT')
            return
        quote=False
        count=0
        for t in tabs:
            if not isinstance(t,dict):
                self.note('TABLE_SCHEMA')
                continue
            fields=t.get('fields',[])
            if not isinstance(fields,list) or not all(isinstance(c,str)for c in fields):
                self.note('TABLE_SCHEMA')
                continue
            rows=t.get('data',[])
            if not isinstance(rows,list):
                self.note('TABLE_SCHEMA')
                continue
            if not rows:
                continue
            if not fields:
                self.note('TABLE_HEADER_MISSING')
            self.header(fields)
            title=str(t.get('title',''))
            h=[re.sub(r'\(元\)$|價$','',a.strip())for a in fields]
            isquote=('每日收盤行情' in title or title in ('上櫃股票行情','管理股票') or all(a in h for a in _QUOTES))
            idx=[]
            if isquote:
                if not all(h.count(a)==1 for a in _QUOTES):
                    self.note('PRICE_COLUMNS_MISSING')
                else:
                    idx=[h.index(a)for a in _QUOTES]
                    quote=True
            seen=set()
            for r in rows:
                if not isinstance(r,list) or len(r)!=len(fields):
                    self.note('ROW_WIDTH_MISMATCH')
                    continue
                count+=1
                if idx:
                    code=str(r[0]).strip()
                    if not code or not isinstance(r[0],str):
                        self.note('SECURITY_ID_MISSING_OR_COERCED')
                    if code in seen:
                        self.note('DUPLICATE_DATE_SECURITY')
                    seen.add(code)
                    if re.fullmatch('[1-9][0-9]{3}',code) and not code.startswith('91'):
                        self.prices([r[i]for i in idx])
        self.records+=count
        if category in ('prices','prices_indices') and not quote:
            self.note('PRICE_TABLE_MISSING')
        if count==0:
            self.note('EMPTY_RESPONSE_UNCONFIRMED')

    def json(self,raw,encoding,expect,category,name):
        self.formats['json']+=1
        if len(raw)>MAX_JSON:
            if encoding=='utf-8-sig':
                _large_json(raw)
            self.note('LARGE_JSON_REVIEW')
            return
        def unique(pairs):
            o=dict(pairs)
            if len(o)!=len(pairs):
                self.note('JSON_DUPLICATE_KEYS')
            return o
        decoder=json.JSONDecoder(parse_float=Decimal,parse_constant=_bad_number,object_pairs_hook=unique)
        txt=raw.decode(encoding)
        if name.lower().endswith('.jsonl'):
            for line in io.StringIO(txt):
                if line.strip():
                    obj=decoder.decode(line)
                    if not isinstance(obj,dict) or not obj:
                        self.note('RECORD_STRUCTURE')
                    self.records+=1
            self.note('JSONL_SEMANTICS_UNVERIFIED')
            return
        o=decoder.decode(txt)
        if self.source in ('FinMind_Backer','FinMind'):
            self.backer(o)
            return
        if isinstance(o,dict) and (o.get('error') or str(o.get('status','')).lower() in ('error','failed','failure','403','429','500')):
            self.note('API_ERROR',True)
            return
        if self.source=='NDC' and isinstance(o,dict):
            for tab in (o.get('tables') or []):
                if not isinstance(tab,dict) or not isinstance(tab.get('cells'),list):
                    self.note('NDC_TABLE_LAYOUT')
                    continue
                cells=tab['cells']
                if not cells or not all(isinstance(c,dict) and c.get('field') and 'native_value'in c for c in cells):
                    self.note('NDC_CELL_LAYOUT')
                self.records+=len(cells)
            if not o.get('source_archive'):
                self.note('NDC_ATTACHMENT_REFERENCE_MISSING')
            if self.period and o.get('month')!=self.period:
                self.note('FOLDER_PERIOD_MISMATCH')
            if not o.get('tables') or not o.get('representation'):
                self.note('NDC_REPRESENTATION_UNKNOWN')
            if 'EXTRACTED' in str(o.get('representation')):
                self.note('NDC_NATIVE_ATTACHMENT_REQUIRED')
            self.note('NDC_VINTAGE_UNVERIFIED')
        elif self.source in ('TWSE','TPEx') and isinstance(o,dict) and ('tables' in o or 'fields' in o):
            self.exchange(o,expect,category)
        else:
            if isinstance(o,dict) and ('stat'in o or 'status'in o):
                if str(o.get('stat',o.get('status'))).lower() not in ('ok','200','success'):
                    self.note('API_STATUS_UNCONFIRMED')
            if not o or isinstance(o,dict) and o.get('data')==[]:
                self.note('EMPTY_RESPONSE_UNCONFIRMED')
            if isinstance(o,list):
                self.records+=len(o)
                if o and isinstance(o[0],dict):
                    self.header(list(o[0]))
            self.note('JSON_DATASET_SEMANTICS_UNVERIFIED')

    def html(self,raw,encoding,expect):
        self.formats['html']+=1
        text=raw.decode(encoding)
        if not re.search(r'<table\b',text,re.I):
            self.note('HTML_NO_DATA_TABLE')
            return
        tdcc=[]
        data_count=0
        h_seen=False
        def row(cells):
            nonlocal data_count,h_seen
            compact=''.join(''.join(cells).split())
            code=cells[0].strip()
            if self.source=='TDCC' and len(cells)==5:
                if '持股' in compact and '人數' in compact and '比例' in compact:
                    h_seen=True
                    self.header(cells)
                elif h_seen and (code.isdigit() or '合計' in compact):
                    tdcc.append(cells)
                    data_count+=1
            elif self.source=='TPEx':
                if '股票代號' in compact and '成交股數' in compact:
                    self.header(cells)
                    h_seen=True
                elif re.fullmatch(r'[0-9][0-9A-Z]{3,7}',code):
                    data_count+=1
                    if len(cells)==19:
                        ix=(6,7,8,3,10,11,12)
                    elif len(cells)==17:
                        ix=(4,5,6,2,8,9,10)
                    else:
                        self.note('TPEX_HISTORIC_LAYOUT')
                        return
                    if len(code)==4:
                        self.prices([cells[i]for i in ix])
            elif self.source=='MOPS':
                if '公司代號' in compact and '營收' in compact:
                    self.header(cells)
                    h_seen=True
                elif re.fullmatch('[0-9]{4,6}',code):
                    data_count+=1
                    if h_seen and len(cells)<10:
                        self.note('ROW_WIDTH_MISMATCH')
        parser=_Tables(row)
        parser.feed(text)
        parser.close()
        if parser.open_tables!=parser.closed_tables or parser.stack:
            self.note('HTML_STRUCTURE')
        if not parser.count or not data_count:
            self.note('HTML_LAYOUT_UNKNOWN')
        self.records+=data_count
        if self.source=='TDCC':
            match=re.search(r'distribution_(\d{8})_([^_/]+)_',self.path)
            if match:
                day,code=match.groups()
                self.day(day)
                if not re.search(r'證券代號[：:]\s*'+re.escape(code)+r'\b',text):
                    self.note('SECURITY_ID_UNCONFIRMED')
                if not re.search(r'<option[^>]+value=["\x27]'+day+r'["\x27][^>]*selected',text,re.I):
                    self.note('TDCC_DATE_UNCONFIRMED')
                if day=='20261002' and code=='00919':
                    self.note('TDCC_KNOWN_VERSION_CONFLICT')
            else:
                self.note('TDCC_DATE_UNCONFIRMED')
            if not h_seen or len(tdcc)<2 or '合計' not in ''.join(tdcc[-1][1].split()):
                self.note('TDCC_TOTAL_MISSING')
                return
            try:
                for i in (2,3):
                    total=_num(tdcc[-1][i])
                    vals=[_num(v[i]) for v in tdcc[:-1]]
                    # Missing holder count on an adjustment must not become a factual zero.
                    if any(x is None and not (i==2 and '調整' in v[1]) for v,x in zip(tdcc[:-1],vals)):
                        self.note('TDCC_DETAIL_MISSING')
                    if total!=sum(x for x in vals if x is not None):
                        self.note('TDCC_TOTAL_CONFLICT')
                if any('調整' in v[1] for v in tdcc[:-1]):
                    self.note('TDCC_SIGNED_ADJUSTMENT_REVIEW')
            except (ValueError,InvalidOperation):
                self.note('TDCC_NUMERIC_LAYOUT')
        elif self.source=='TPEx':
            m=re.search(r'交易日期[:：]\s*(\d{2,4}年\d{1,2}月\d{1,2}日)',text)
            if m:
                self.day(m[1],expect)
            if not m or not h_seen:
                self.note('TPEX_HISTORIC_LAYOUT')
        elif self.source=='MOPS':
            m=re.search(r'公司\s*(\d{2,3})年(\d{1,2})月',text)
            if m and _MONTH.fullmatch(self.period or ''):
                if f'{int(m[1])+1911:04}-{int(m[2]):02}'!=self.period:
                    self.note('FOLDER_PERIOD_MISMATCH')
            if not h_seen:
                self.note('MOPS_TABLE_ROLE_UNKNOWN')
            self.note('MOPS_ANNOUNCEMENT_TIME_UNVERIFIED')
        else:
            self.note('HTML_LAYOUT_UNKNOWN')

    def csv(self,raw,encoding,expect):
        self.formats['csv']+=1
        combo=tp_quote=False
        rows=0
        width=0
        master=remaining=None
        day_col=-1
        with io.TextIOWrapper(io.BytesIO(raw),encoding=encoding,newline='')as f:
            for a in csv.reader(f,strict=True):
                if not a or not any(a):
                    continue
                if not width and self.source=='TPEx' and a[0].startswith('上櫃股票行情'):
                    tp_quote=True
                    continue
                if tp_quote and not width and a[0].startswith('資料日期'):
                    self.day(re.split('[:：]',a[0])[-1],expect)
                    continue
                if self.source in ('TWSE','TPEx') and len(a)==1:
                    day=re.match(r'(\d{2,4}年\d{1,2}月\d{1,2}日)',a[0])
                    if day:
                        self.day(day[1],expect if expect and not _MONTH.fullmatch(str(expect)) else '')
                        width=0
                        day_col=-1
                    continue
                if not width:
                    self.header(a)
                    width=len(a)
                    combo=self.source=='TAIFEX' and a[:3]==['組合式序號','日期','契約數']
                    if tp_quote and a[:11]!=['代號','名稱','收盤','漲跌','開盤','最高','最低','均價','成交股數','成交金額(元)','成交筆數']:
                        self.note('PRICE_COLUMNS_MISSING')
                    for key in ('日期','交易日期'):
                        if key in a:
                            day_col=a.index(key)
                    continue
                if combo:
                    if a[-1]=='':
                        a.pop()
                    if a[:2]==['組合式序號','子序號']:
                        self.header(a)
                        continue
                    if len(a)==4 and a[2].isdigit():
                        if remaining:
                            self.note('TAIFEX_DETAIL_COUNT')
                        master=a[0]
                        remaining=int(a[2])
                        self.day(a[1])
                    elif len(a)==8 and master and a[0]==master and remaining:
                        remaining-=1
                    else:
                        self.note('TAIFEX_ORPHAN_DETAIL')
                elif tp_quote:
                    if not re.match(r'\d',a[0]):
                        continue
                    if len(a)!=width or len(a)<11:
                        self.note('ROW_WIDTH_MISMATCH')
                    elif re.fullmatch(r'[1-9][0-9]{3}',a[0]):
                        self.prices([a[i]for i in (4,5,6,2,8,9,10)])
                elif len(a)!=width and not (self.source=='TAIFEX' and len(a)==width+1 and a[-1]==''):
                    self.note('CSV_NON_RECTANGULAR')
                elif day_col>=0:
                    self.day(a[day_col],expect)
                rows+=1
        if combo and remaining:
            self.note('TAIFEX_DETAIL_COUNT')
        if combo and (not rows or master is None):
            self.note('TAIFEX_MASTER_MISSING')
        if not tp_quote and not combo:
            self.note('CSV_SEMANTICS_UNVERIFIED')
        if width<2 or not rows:
            self.note('CSV_LAYOUT_UNKNOWN')
        self.records+=rows

    def payload(self,b,name,unit=None):
        if not b or not b.strip():
            self.note('EMPTY_PAYLOAD',True)
            return
        unit=unit or {}
        expect=unit.get('period') or unit.get('date') or ''
        if not expect and self.source=='TWSE':
            m=re.search(r'(\d{4}-\d{2}-\d{2})_BULK',name)
            if m:
                expect=m[1]
        category=unit.get('category') or unit.get('dataset','')
        if b.startswith((b'PK\x03\x04',b'\x1f\x8b')):
            self.note('NESTED_CONTAINER_UNVERIFIED')
            return
        encoding=_encoding(b)
        if not encoding or b'\0' in b[:4096]:
            self.note('ENCODING_OR_BINARY_UNKNOWN')
            return
        sample=b[:65536]
        # Only the preview may end in the middle of a multibyte character.
        head=codecs.getincrementaldecoder(encoding)().decode(sample,final=False).lstrip()
        if _BAD_PAGE.search(head):
            self.note('UPSTREAM_BLOCK_OR_ERROR',True)
            return
        if head.startswith(('{','[')) or name.lower().endswith('.jsonl'):
            if encoding!='utf-8-sig':
                self.note('NON_UTF8_JSON')
            self.json(b,encoding,expect,category,name)
        elif self.source in ('FinMind_Backer','FinMind'):
            self.note('FINMIND_NOT_JSON',True)
        elif head.startswith('<') or re.search(r'<table\b',head,re.I):
            self.html(b,encoding,expect)
        elif name.lower().endswith('.rpt'):
            self.note('RPT_SEMANTICS_UNVERIFIED')
            self.formats['rpt']+=1
            with io.TextIOWrapper(io.BytesIO(b),encoding=encoding)as s:
                self.records+=sum(1 for v in s if v.strip())
        elif ',' in head or name.lower().endswith('.csv'):
            self.csv(b,encoding,expect)
        else:
            self.note('UNKNOWN_PAYLOAD')

    def bounded(self,f):
        total=0
        stream=io.BytesIO()
        while True:
            chunk=f.read(CHUNK)
            if not chunk:
                break
            total+=len(chunk)
            self.expanded+=len(chunk)
            if total>MAX_ITEM or self.expanded>MAX_EXPANDED:
                raise _Limit
            stream.write(chunk)
        return stream.getvalue()

    def zip(self,b):
        with zipfile.ZipFile(io.BytesIO(b))as z:
            items=z.infolist()
            if len(items)>MAX_MEMBERS or sum(x.file_size for x in items)>MAX_EXPANDED:
                raise _Limit
            if not items:
                self.note('EMPTY_ZIP',True)
            known=self.meta.get('zip_members') or []
            catalog={int(x['member_index']):x for x in known}
            if known and (len(catalog)!=len(known) or set(catalog)!=set(range(len(items)))):
                self.note('ZIP_MEMBER_INDEX_MISMATCH',True)
            if not known:
                self.note('ZIP_MEMBER_INDEX_MISSING')
            seen=set()
            aliases={}
            controls=set()
            for pos,x in enumerate(items):
                self.current=pos
                name=x.filename.replace('\\','/')
                p=PurePosixPath(name)
                if ('..' in p.parts or p.is_absolute() or re.match('^[a-zA-Z]:',name)
                        or stat.S_ISLNK(x.external_attr>>16) or '\x00' in x.orig_filename):
                    self.note('ZIP_UNSAFE_MEMBER',True)
                if str(p)in seen:
                    self.note('ZIP_NAME_DUPLICATED')
                seen.add(str(p))
                if x.flag_bits & 1:
                    self.note('ZIP_ENCRYPTED',True)
                    continue
                if x.is_dir():
                    self.note('ZIP_DIRECTORY_ENTRY')
                    continue
                if x.file_size>MAX_ITEM:
                    raise _Limit
                if p.name.lower() not in ('manifest.json','unit_manifest.json'):
                    continue
                controls.add(pos)
                if x.file_size>8*MIB:
                    raise _Limit
                try:
                    manifest=json.loads(z.read(x))
                    entries=manifest.get('units') or manifest.get('receipts') or []
                    if not entries:
                        self.note('ZIP_CONTROL_LAYOUT')
                    for ent in entries:
                        if not isinstance(ent,dict) or not ent.get('file'):
                            self.note('ZIP_CONTROL_LAYOUT')
                            continue
                        if ent['file'] in aliases:
                            self.note('ZIP_MULTI_RECEIPT')
                        if ent.get('source') and self.source and ent['source']!=self.source:
                            self.note('ZIP_SOURCE_CONFLICT')
                        aliases[ent['file']]=ent
                except (ValueError,TypeError,AttributeError,UnicodeError):
                    self.note('ZIP_MANIFEST_INVALID',True)
            if set(aliases)-seen:
                self.note('ZIP_RECEIPT_WITHOUT_PAYLOAD',True)
            for pos,x in enumerate(items):
                self.current=pos
                if x.is_dir() or x.flag_bits&1:
                    continue
                try:
                    with z.open(x)as f:
                        content=self.bounded(f)
                    self.members+=1
                    digest=_sha(content)
                    name=x.filename
                    if len(content)!=x.file_size:
                        self.note('ZIP_TRUNCATED',True)
                    if pos in catalog:
                        ref=catalog[pos]
                        if (ref.get('member_name')!=name or int(ref['bytes'])!=len(content)
                                or str(ref.get('sha256','')).lower()!=digest):
                            self.note('ZIP_MEMBER_BINDING',True)
                    if pos in controls:
                        continue
                    unit=aliases.get(name,{})
                    if (unit.get('sha256') and unit['sha256']!=digest
                            or unit.get('bytes') and int(unit['bytes'])!=len(content)):
                        self.note('ZIP_RECEIPT_CONFLICT',True)
                    self.payload(content,name,unit)
                except (zipfile.BadZipFile,EOFError,zlib.error):
                    self.note('ZIP_MEMBER_CORRUPT',True)
                except (ValueError,csv.Error,InvalidOperation,RecursionError):
                    self.note('MEMBER_PARSE_ERROR',True)
            if self.members==len(controls):
                self.note('ZIP_NO_DATA')
            self.current=-1

    def scan(self,b):
        if not isinstance(b,bytes) or not b:
            self.note('EMPTY_BLOB',True)
            return
        if self.source not in _LIMITS:
            self.note('SOURCE_UNKNOWN')
        if len(b)>MAX_ITEM:
            raise _Limit
        for key,actual in [('stored_bytes',str(len(b))),('stored_sha256',_sha(b))]:
            expected=str(self.meta.get(key) or '').lower()
            if not expected:
                self.note('SOURCE_BINDING_INCOMPLETE')
            elif expected!=actual:
                self.note(key.upper()+'_MISMATCH',True)
        kind='zip' if b.startswith((b'PK\x03\x04',b'PK\x05\x06')) else 'gzip' if b.startswith(b'\x1f\x8b') else 'plain'
        if self.meta.get('archive_kind') and self.meta['archive_kind']!=kind:
            self.note('CONTAINER_KIND_MISMATCH',True)
        if kind=='zip':
            self.zip(b)
        else:
            if kind=='gzip':
                with gzip.GzipFile(fileobj=io.BytesIO(b))as f:
                    b=self.bounded(f)
            else:
                self.expanded=len(b)
            self.members=1
            if self.meta.get('expanded_sha256') and self.meta['expanded_sha256']!=_sha(b):
                self.note('EXPANDED_SHA256_MISMATCH',True)
            self.payload(b,self.path)
        exp=self.meta.get('one_level_expanded_bytes')
        if exp not in (None,'') and int(exp)!=self.expanded:
            self.note('EXPANDED_SIZE_MISMATCH',True)


def inspect_blob(blob: bytes, meta: dict) -> dict:
    """Run deterministic checks on a single occurrence, never on a filename alone."""
    scan=_Scan(meta if isinstance(meta,dict) else {})
    try:
        scan.scan(blob)
    except (_Limit,MemoryError,RecursionError):
        scan.note('RESOURCE_LIMIT_REVIEW')
    except (zipfile.BadZipFile,gzip.BadGzipFile,zlib.error,EOFError):
        scan.note('CONTAINER_CORRUPT',True)
    except (json.JSONDecodeError,csv.Error,ValueError,InvalidOperation):
        scan.note('PAYLOAD_PARSE_ERROR',True)
    except (TypeError,AttributeError,IndexError,KeyError,RuntimeError,OSError,OverflowError):
        scan.note('UNSUPPORTED_LAYOUT_REVIEW')
    return scan.result()
