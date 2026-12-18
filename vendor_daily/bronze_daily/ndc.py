"""NDC official monthly availability, as published. No vintage reconstruction."""
import argparse, collections, csv, datetime as dt, hashlib, html, io, json
import math, posixpath, re, time, urllib.parse, urllib.request, zipfile
import xml.etree.ElementTree as ET
ZIP_URL='https://ws.ndc.gov.tw/Download.ashx?icon=.zip&n=5pmv5rCj5oyH5qiZ5Y%2BK54eI6JmfLnppcA%3D%3D&u=LzAwMS9hZG1pbmlzdHJhdG9yLzEwL3JlbGZpbGUvNTc4MS82MzkyL2VhMjM1YmQ5LWQwNTItNGE2OS1hYmZjLWQ1Yzc4NWQzZDBlMi56aXA%3D'
FLOOR='2000-01'
TZ=dt.timezone(dt.timedelta(hours=8))
NS={'s':'http://schemas.openxmlformats.org/spreadsheetml/2006/main'}
def stamp():return dt.datetime.now(dt.timezone.utc).isoformat()
def sha(raw):return hashlib.sha256(raw).hexdigest()
def encode(value):return (json.dumps(value,ensure_ascii=False,sort_keys=True,allow_nan=False)+'\n').encode()
def month(value,excel=False):
    if value is None:return None
    text=str(value).strip()
    if excel:
        try:
            number=float(text)
            if 10000<=number<=80000:return (dt.date(1899,12,30)+dt.timedelta(days=number)).strftime('%Y-%m')
        except (ValueError,OverflowError):pass
    if re.fullmatch(r'\d{5,6}',text):
        y,m=int(text[:-2]),int(text[-2:]);y=y+1911 if y<1911 else y
        try:return dt.date(y,m,1).strftime('%Y-%m')
        except ValueError:return None
    match=re.fullmatch(r'(\d{3,4})(?:[-/年.]?)(\d{2}|\d)(?:[-/月.](?:\d{1,2})日?)?(?:月)?(?:T.*| 00:00:00)?',text)
    if not match:return None
    y,m=int(match[1]),int(match[2]);y=y+1911 if y<1911 else y
    try:return dt.date(y,m,1).strftime('%Y-%m')
    except ValueError:return None
def months_desc(upper):
    y,m=map(int,upper.split('-'));out=[]
    while (y,m)>=(2000,1):
        out.append(f'{y:04d}-{m:02d}');m-=1
        if not m:y-=1;m=12
    return out
def bounded_zip(raw):
    z=zipfile.ZipFile(io.BytesIO(raw))
    if len(z.infolist())>300 or sum(x.file_size for x in z.infolist())>100_000_000:raise ValueError('ZIP_EXPANSION_LIMIT')
    if any(x.flag_bits&1 or x.file_size>40_000_000 for x in z.infolist()):raise ValueError('ZIP_MEMBER_LIMIT')
    bad=z.testzip()
    if bad:raise ValueError('ZIP_CRC_FAILED:'+bad)
    return z
def table(name,rows,excel=False):
    header=None;out={};row_numbers={}
    for number,row in enumerate(rows,1):
        if header is None:
            if row and str(row[0]).strip().lower() in ('date','日期','年月','年月別','資料日期'):
                last=max((i for i,v in enumerate(row) if v not in (None,'')),default=0)
                header=[str(v or '') for v in row[:last+1]]
            continue
        date=month(row[0],excel) if row else None
        if not date:continue
        if date in out:raise ValueError('DUPLICATE_MONTH:'+name+':'+date)
        values=list(row[:len(header)])+[None]*max(0,len(header)-len(row))
        if any(isinstance(v,float) and not math.isfinite(v) for v in values):raise ValueError('NONFINITE_CELL')
        out[date]=values;row_numbers[date]=number
    if not header or len(header)<2 or not out:raise ValueError('DATE_TABLE_NOT_FOUND:'+name)
    return dict(name=name,header=header,rows=out,row_numbers=row_numbers)
def xlsx_tables(raw,prefix=''):
    z=bounded_zip(raw)
    shared=[]
    if 'xl/sharedStrings.xml' in z.namelist():
        for node in ET.fromstring(z.read('xl/sharedStrings.xml')).findall('s:si',NS):
            shared.append(''.join(node.itertext()))
    relationships={x.attrib['Id']:x.attrib['Target'] for x in ET.fromstring(z.read('xl/_rels/workbook.xml.rels'))}
    book=ET.fromstring(z.read('xl/workbook.xml'))
    if book.find('s:workbookPr',NS) is not None and book.find('s:workbookPr',NS).get('date1904') in ('1','true'):
        raise ValueError('UNSUPPORTED_EXCEL_1904_DATE_SYSTEM')
    out=[]
    for sheet in book.findall('s:sheets/s:sheet',NS):
        rid=sheet.attrib['{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id']
        target=relationships[rid]
        path=target.lstrip('/') if target.startswith('/') else posixpath.normpath('xl/'+target)
        if not path.startswith('xl/worksheets/'):raise ValueError('XLSX_UNEXPECTED_SHEET_PATH')
        rows=[]
        for node in ET.fromstring(z.read(path)).findall('s:sheetData/s:row',NS):
            cells={}
            for c in node.findall('s:c',NS):
                ref=c.get('r','');letters=re.match('[A-Z]+',ref)
                if not letters:raise ValueError('CELL_REFERENCE_MISSING')
                index=0
                for letter in letters[0]:index=index*26+ord(letter)-64
                value=c.find('s:v',NS);text=value.text if value is not None else None
                if c.get('t')=='s':text=shared[int(text)] if text is not None else None
                elif c.get('t')=='inlineStr':text=''.join(c.find('s:is',NS).itertext())
                elif c.get('t')=='e':raise ValueError('EXCEL_CELL_ERROR')
                cells[index-1]=text
            if cells:rows.append([cells.get(i) for i in range(max(cells)+1)])
        out.append(table(prefix+sheet.attrib['name'],rows,excel=True))
    return out
def parse_bundle(raw):
    z=bounded_zip(raw)
    if 'xl/workbook.xml' in z.namelist():out=xlsx_tables(raw)
    else:
        out=[]
        for path in z.namelist():
            base=posixpath.basename(path).lower()
            if base=='manifest.csv' or base.startswith('schema-'):continue
            if path.lower().endswith('.xlsx'):out.extend(xlsx_tables(z.read(path),path+'::'))
            elif path.lower().endswith('.csv'):
                b=z.read(path)
                for enc in ('utf-8-sig','cp950'):
                    try:text=b.decode(enc);break
                    except UnicodeDecodeError:pass
                else:raise ValueError('CSV_ENCODING')
                out.append(table(path,list(csv.reader(io.StringIO(text)))))
    if not out:raise ValueError('NO_SUPPORTED_CSV_OR_XLSX_TABLES')
    if not any(any('領先指標' in h for h in t['header']) for t in out):raise ValueError('NDC_INDICATOR_SCHEMA_NOT_FOUND')
    return out
def availability(tables):
    series=[]
    for t in tables:
        for i,name in enumerate(t['header'][1:],1):
            if not name:continue
            dates=sorted(k for k,row in t['rows'].items() if row[i] not in (None,'','-','--','…','...'))
            series.append(dict(table=t['name'],field=name,first=dates[0] if dates else None,last=dates[-1] if dates else None))
    dates=[d for t in tables for d in t['rows']]
    return dict(earliest=min(dates),latest=max(dates),series=series,frequency='MONTHLY',
        requested_floor=FLOOR,retention='ACTUAL_FILE_RANGE_NO_ROLLING_LIMIT_ASSUMED',
        pit_verified=False,historical_values='CURRENT_PUBLISHED_VINTAGE_MAY_BE_REVISED')
