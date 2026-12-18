"""Offline comparisons. No adjustments, zero filling, or security classification inference."""
from decimal import Decimal,InvalidOperation
from collections import Counter
import json,re
from .access import require
NAMES=('open','max','min','close','Trading_Volume','Trading_money','Trading_turnover')
def number(x):
    if x is None:return None
    try:v=Decimal(str(x).strip().replace(',',''))
    except InvalidOperation:return None
    return v if v.is_finite() else None
def compare(files,day):
    fin=json.loads(files['FinMind_Backer','TaiwanStockPrice'])
    prices={}
    for r in fin['data']:
        code=r['stock_id'].strip()
        require(code not in prices and r['date']==day,'FM_IDENTITY')
        prices[code]=r
    totals={};exceptions=[];missing=set()
    for market,category,lookup in [
        ('TWSE','prices_indices',['開盤價','最高價','最低價','收盤價','成交股數','成交金額','成交筆數']),
        ('TPEx','prices',['開盤','最高','最低','收盤','成交股數','成交金額(元)','成交筆數'])]:
        body=json.loads(files[market,category]);tables=[t for t in body.get('tables')or[body] if t.get('data') and set(lookup)<=set(t.get('fields')or[])]
        require(len(tables)==1,'AMBIGUOUS_PRICE')
        t=tables[0];idx=[t['fields'].index(x) for x in lookup];seen=set();counts=Counter()
        for row in t['data']:
            code=row[0].strip()
            if not re.fullmatch(r'[1-9]\d{3}',code):continue
            require(code not in seen,'DUPLICATE_PRICE')
            seen.add(code);counts['in_scope']+=1
            if code not in prices:missing.add(code);counts['absent_from_backer']+=1
            values=[number(row[i])for i in idx];other=[number(prices.get(code,{}).get(k)) for k in NAMES]
            for j,(name,x,y)in enumerate(zip(NAMES,values,other)):
                if x is None or (j<4 and x<=0):kind='OFFICIAL_NO_VALUE'
                elif y is None or (j<4 and y<=0):kind='OFFICIAL_ONLY_CANDIDATE'
                elif x!=y:kind='DIFFERENCE'
                else:kind='AGREE'
                counts[kind]+=1
                if kind!='AGREE':exceptions.append([market,day,code,name,kind,str(x) if x!=None else '',str(y) if y!=None else ''])
        require(sum(counts[k] for k in ['AGREE','OFFICIAL_ONLY_CANDIDATE','OFFICIAL_NO_VALUE','DIFFERENCE'])==7*len(seen),'FIELD_TOTAL')
        totals[market]=dict(counts)
    return totals,exceptions,sorted(missing)
