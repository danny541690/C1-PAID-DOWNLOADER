"""Resolve official evidence by dataset, period and issuer, with reusable raw proofs."""

from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from html.parser import HTMLParser
from threading import Lock
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
import json
import re

from .integration_pilot import digest, encode
from .r124_adjudicate import STOCK, WIDE
from .r123_scope import INTEREST, WEIGHTS

FINMIND = "https://finmind.github.io/"
TWSE = "https://www.twse.com.tw/"
TPEX = "https://www.tpex.org.tw/"
TAIFEX = "https://www.taifex.com.tw/"
NDC = "https://index.ndc.gov.tw/"
NDC_ARCHIVE = ("https://ws.ndc.gov.tw/Download.ashx?icon=.zip&n=5pmv5rCj5oyH5qiZ5Y%2BK54eI6JmfLnppcA%3D%3D"
               "&u=LzAwMS9hZG1pbmlzdHJhdG9yLzEwL3JlbGZpbGUvNTc4MS82MzkyL2VhMjM1YmQ5LWQwNTItNGE2OS1hYmZjLWQ1Yzc4NWQzZDBlMi56aXA%3D")
FEE = "TaiwanStockDayTradingBorrowingFeeRate"
FX = "TaiwanExchangeRate"
DV = "TaiwanFuturesDealerTradingVolumeDaily"
BI = "TaiwanBusinessIndicator"
SWAP = "TaiwanAssetSwapFixedIncomeDaily"

POLICY_TOOLS = {
    "BCB": ("Banco Central do Brasil", "SELIC_TARGET",
            "https://www.bcb.gov.br/controleinflacao/historicotaxasjuros"),
    "BOC": ("Bank of Canada", "OVERNIGHT_RATE_TARGET",
            "https://www.bankofcanada.ca/valet/observations/V39079/json?start_date=1996-01-01"),
    "BOE": ("Bank of England", "BANK_RATE",
            "https://www.bankofengland.co.uk/boeapps/database/Bank-Rate.asp"),
    "BOJ": ("Bank of Japan", "OPERATING_TARGET_AS_OF_DECISION",
            "https://www.boj.or.jp/en/mopo/mpmdeci/index.htm"),
    "CBR": ("Bank of Russia", "KEY_RATE",
            "https://www.cbr.ru/eng/hd_base/KeyRate/?UniDbQuery.Posted=True&UniDbQuery.From=01.01.2013&UniDbQuery.To=28.11.2026"),
    "ECB": ("European Central Bank", "ECB_POLICY_INSTRUMENT_EFFECTIVE_DATE",
            "https://www.ecb.europa.eu/stats/policy_and_exchange_rates/key_ecb_interest_rates/html/index.en.html"),
    "FED": ("Federal Reserve", "FEDERAL_FUNDS_TARGET_OR_RANGE",
            "https://www.federalreserve.gov/monetarypolicy/openmarket.htm"),
    "PBOC": ("People's Bank of China", "DISTINCT_LENDING_BENCHMARK_AND_LPR",
             "https://www.pbc.gov.cn/en/3688110/index.html"),
    "RBA": ("Reserve Bank of Australia", "CASH_RATE_TARGET",
            "https://www.rba.gov.au/statistics/cash-rate/"),
    "RBI": ("Reserve Bank of India", "POLICY_REPO_RATE",
            "https://www.rbi.org.in/Scripts/Annualpolicy.aspx"),
    "RBNZ": ("Reserve Bank of New Zealand", "OFFICIAL_CASH_RATE",
             "https://www.rbnz.govt.nz/monetary-policy/about-monetary-policy/the-official-cash-rate"),
    "SNB": ("Swiss National Bank", "POLICY_RATE_WITH_HISTORICAL_REGIME",
            "https://www.snb.ch/en/the-snb/mandates-goals/monetary-policy/decisions"),
}

AUTHORITIES = {
    "twse_calendar": ("TWSE", TWSE+"zh/trading/holiday.html"),
    "twse_lifecycle": ("TWSE", TWSE+"zh/announcement/suspend.html"),
    "twse_delisting": ("TWSE", TWSE+"company/suspendListingCsvAndHtml?lang=zh&type=html"),
    "twse_institutional": ("TWSE", TWSE+"zh/trading/foreign/t86.html"),
    "tpex_lifecycle": ("TPEx", TPEX+"zh-tw/mainboard/listed/delisted.html"),
    "tpex_institutional": ("TPEx", TPEX+"zh-tw/mainboard/trading/major-institutional/summary.html"),
    "tpex_fixed_income_catalog": ("TPEx","https://eshop.tpex.org.tw/zh/product/detail/A825FC0775EFF545A576C1D74B6473F5"),
    "mops_registry": ("MOPS","https://mops.twse.com.tw/mops/web/index"),
    "ndc_release": ("NDC",NDC+"n/zh_tw"),
    "ndc_monthly_native": ("NDC",NDC_ARCHIVE),
    "taifex_system": ("TAIFEX",TAIFEX+"cht/1/historyOfSystem"),
    "taifex_option_clearing": ("TAIFEX",TAIFEX+"cht/1/historyOfClearing?menuid1=05"),
    "taifex_dealer": ("TAIFEX",TAIFEX+"cht/3/dlFutPrevious30DaysSalesData"),
    "taifex_dealer_daily_publication": ("TAIFEX",TAIFEX+"cht/7/dailyFCM"),
    "tdcc_archive": ("TDCC","https://www.tdcc.com.tw/portal/zh/smWeb/qryStock"),
    "finmind_news": ("FinMind",FINMIND+"WhatIsNew/"),
    "finmind_derivative": ("FinMind",FINMIND+"tutor/TaiwanMarket/Derivative/"),
    "finmind_method": ("FinMind",FINMIND+"DataQuality/Methodology/"),
    "finmind_roster": ("FinMind","https://raw.githubusercontent.com/FinMind/FinMind-MCP/master/knowledge/datasets.md"),
    "finmind_free": ("FinMind",FINMIND+"Pricing/"),
    "bis_contract": ("BIS","https://data.bis.org/topics/CBPOL"),
    "treasury_1989": ("US_TREASURY","https://home.treasury.gov/resource-center/data-chart-center/interest-rates/TextView?type=daily_treasury_yield_curve&field_tdr_date_value=1989"),
    "treasury_1990": ("US_TREASURY","https://home.treasury.gov/resource-center/data-chart-center/interest-rates/TextView?type=daily_treasury_yield_curve&field_tdr_date_value=1990"),
    "eia_crude": ("EIA","https://www.eia.gov/dnav/pet/hist/RWTCd.htm"),
    "bot_fx": ("BOT","https://rate.bot.com.tw/xrt/history/USD?Lang=zh-TW"),
    "bot_20261127_quote": ("BOT","https://rate.bot.com.tw/xrt/quote/2026-11-27?Lang=zh-TW"),
}

# The collector only follows public HTTPS hosts from the declared providers.
HOSTS = {urlsplit(url).hostname for _,url in AUTHORITIES.values()} | {
    urlsplit(url).hostname for _,_,url in POLICY_TOOLS.values()
} | {"www.taifex.com.tw","openapi.taifex.com.tw","www.tpex.org.tw","data.taipei","data.gov.tw","ws.ndc.gov.tw",
     "api.ndc.gov.tw","data.ndc.gov.tw","api.bcb.gov.br","api.bls.gov","www.bis.org","www.federalreserve.gov",
     "opendata.tdcc.com.tw","www.twse.com.tw","www.bankofcanada.ca","www.rba.gov.au","www.rbnz.govt.nz"}


def allowed(url):
    parts = urlsplit(url)
    return parts.scheme == "https" and parts.hostname in HOSTS and not (parts.username or parts.password or parts.port)


class PublicRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        if not allowed(newurl):
            raise ValueError("R125_PUBLIC_SOURCE_REDIRECT_OUTSIDE_REGISTRY")
        return super().redirect_request(req,fp,code,msg,headers,newurl)


class PublicSources:
    def __init__(self, interval=0.35):
        self.interval = interval
        self.limits = defaultdict(Lock)
        self.last = {}

    def fetch(self, task):
        url = task["url"]
        if not allowed(url):
            return task | {"status":"SOURCE_URL_OUTSIDE_REGISTRY"}, None
        key = urlsplit(url).hostname
        retrieved = datetime.now(timezone.utc).isoformat(timespec="seconds")
        result = task | {"retrieved_utc":retrieved,"published_date":None,"effective_date":None}
        request = Request(url,headers={"User-Agent":"JARVIS Bronze evidence contact via project owner",
                                       "Accept-Encoding":"identity"})
        for attempt in range(2):
            try:
                with self.limits[key]:
                    sleep(max(0, self.last.get(key, 0)+self.interval-monotonic()))
                    self.last[key] = monotonic()
                    with build_opener(PublicRedirect()).open(request,timeout=14) as response:
                        body = response.read(7_000_001)
                        meta = result | {"http":response.status,"url_final":response.url,
                                         "content_type":response.headers.get("Content-Type"),
                                         "last_modified_http":response.headers.get("Last-Modified")}
                if len(body) > 7_000_000:
                    return meta|{"status":"PUBLIC_SOURCE_BODY_LIMIT"}, None
                if "/404.htm" in meta["url_final"]:
                    return meta|{"status":"PUBLISHER_DECORATED_NOT_FOUND","sha256":digest(body),"bytes":len(body)},body
                return meta|{"status":"RECEIVED","sha256":digest(body),"bytes":len(body)},body
            except HTTPError as error:
                if error.code in {429,500,502,503,504} and not attempt:
                    retry = error.headers.get("Retry-After","")
                    if not retry or retry.isdigit() and int(retry)<=30:
                        sleep(max(2,int(retry) if retry.isdigit() else 0))
                        continue
                body = error.read(32768)
                return result|{"status":"SOURCE_HTTP_ERROR","http":error.code,"sha256":digest(body),"bytes":len(body)},body
            except (URLError,TimeoutError,OSError,ValueError) as error:
                if not attempt and isinstance(error,(TimeoutError,OSError)):
                    sleep(1)
                    continue
                return result|{"status":type(error).__name__},None

    def collect(self, tasks):
        with ThreadPoolExecutor(max_workers=8) as pool:
            return list(pool.map(self.fetch,tasks))


def parameters(base, **kw):
    return base+"?"+urlencode(kw)


def month_table(market, symbol, stamp):
    year,month = map(int,stamp[:7].split("-"))
    if market=="TPEx":
        return parameters(TPEX+"web/stock/aftertrading/daily_trading_info/st43_result.php",
                          l="zh-tw",d=f"{year-1911}/{month:02d}",stkno=symbol)
    return parameters(TWSE+"rwd/zh/afterTrading/STOCK_DAY",date=stamp[:7].replace("-","")+"01",stockNo=symbol,response="json")


def inst_table(market, stamp):
    if market=="TWSE":
        return parameters(TWSE+"rwd/zh/fund/T86",date=stamp.replace("-",""),selectType="ALLBUT0999",response="json")
    year,month,day = map(int,stamp.split("-"))
    return parameters(TPEX+"web/stock/3insti/daily_trade/3itrade_hedge_result.php",
                      l="zh-tw",d=f"{year-1911}/{month:02d}/{day:02d}",se="EW",t="D",s="0,asc")


def issuer_markets(axes, issuer, start, end):
    return sorted({x["market"] for x in axes["issuer_intervals"] if x["id"]==issuer and x["start"]<=end and
                   x["end_exclusive"]>start and x["market"] in {"TWSE","TPEx"}})


def plan(cases, registry, axes):
    route = {}

    def add(key, source, url, ds=None, row=None, interval=None, **detail):
        ident = digest(url.encode())[:24]
        task = route.setdefault(ident,{"id":ident,"keys":[],"source":source,"url":url,
                                       "datasets":[],"cases":[],"intervals":[],"detail":detail})
        if key not in task["keys"]:
            task["keys"].append(key)
        if ds and ds not in task["datasets"]:
            task["datasets"].append(ds)
        if row and row["case_id"] not in task["cases"]:
            task["cases"].append(row["case_id"])
        if interval and interval not in task["intervals"]:
            task["intervals"].append(interval)

    for k,(source,url) in AUTHORITIES.items():
        add(k,source,url)
    for row in registry:
        ds = row["dataset"]
        if re.fullmatch(r"[A-Za-z][A-Za-z0-9]{1,100}",ds):
            add("quality_"+ds,"FinMind",FINMIND+"DataQuality/"+ds+"/",ds)
    for product in ("tX","mTX","tMF","tE","zEF","tF","zFF","tXO"):
        add(f"product_{product.upper()}","TAIFEX",TAIFEX+f"cht/2/{product}")
    for product,path in (("MSF","futDailyMarketReport"),("MSO","optDailyMarketReport")):
        add(f"settlement_native_day_{product}","TAIFEX",
            parameters(TAIFEX+"cht/3/"+path,queryType=2,queryDate="2011/09/21",commodity_id=product),
            interval=["2011-09-21","2011-09-21"])
    for name,url in (("fut_settle_daily","cht/5/futIndxFSP"),("option_settle_daily","cht/5/optIndxFSP"),
                     ("ndc_business_page","https://index.ndc.gov.tw/n/zh_tw/data/monitor")):
        publisher = "NDC" if url.startswith("https://") else "TAIFEX"
        add(name,publisher,url if publisher=="NDC" else TAIFEX+url)
    for row in cases:
        if row["case_closed"]:
            continue
        ds = row.get("dataset")
        q = row.get("query") or {}
        start, end = q.get("start_date"), q.get("end_date") or q.get("start_date")
        symbol = q.get("data_id")
        if ds:
            add("quality_"+ds,"FinMind",FINMIND+"DataQuality/"+ds+"/",ds,row,[start,end] if start else None)
        if ds==INTEREST and symbol in POLICY_TOOLS:
            bank, tool, url = POLICY_TOOLS[symbol]
            add("central_"+symbol,bank,url,ds,row,[start,end],tool=tool)
        if ds==SWAP:
            k = "tpex_fixed_income_catalog"
            add(k,*AUTHORITIES[k],ds,row,[start,end],dataset_publication_code="CBDAS002")
        if ds==FEE and start=="2015-07-27":
            add("fee_201507","TWSE",parameters(TWSE+"rwd/zh/lending/TWTBFIF8U",date="20150701",response="json"),ds,row,[start,end])
        if symbol and start and ds in {STOCK,WIDE,"TaiwanStockPriceAdj","TaiwanStockMarketValue",
                                      "TaiwanStockMonthPrice","TaiwanStockWeekPrice"} and (date.fromisoformat(end)-date.fromisoformat(start)).days<=40:
            for market in issuer_markets(axes,symbol,start,end) or ["TPEx","TWSE"]:
                for month in sorted({start[:7],end[:7]}):
                    add(f"issuer_{market}_{symbol}_{month}",market,month_table(market,symbol,month),ds,row,[start,end],
                        kind="ISSUER_DAILY",market=market,issuer=symbol,month=month)
        if ds==WIDE and start and (date.fromisoformat(end)-date.fromisoformat(start)).days<=7:
            for day in (d for d in axes["trading_dates"] if start<=d<=end):
                for market in issuer_markets(axes,symbol,day,day) or ["TPEx","TWSE"]:
                    add(f"institutional_{market}_{day}",market,inst_table(market,day),ds,row,[day,day],
                        kind="INSTITUTIONAL_DAILY",market=market,day=day)
    return sorted(route.values(),key=lambda t:(t["source"], t["url"]))


class TableHTML(HTMLParser):
    def __init__(self, body):
        super().__init__(convert_charrefs=True)
        self.rows = []
        self.links = []
        self.row = None
        self.field = None
        self.all_text = []
        self.feed(body.decode("utf-8","replace"))

    def handle_starttag(self, tag, attrs):
        if tag=="tr":
            self.row=[]
        elif tag in {"td","th"} and self.row is not None:
            self.field=[]
        elif tag=="a":
            self.links.extend(v for k,v in attrs if k=="href" and v)

    def handle_data(self, data):
        if self.field is not None:
            self.field.append(data)
        self.all_text.append(data)

    def handle_endtag(self, tag):
        if tag in {"td","th"} and self.field is not None and self.row is not None:
            self.row.append(" ".join(" ".join(self.field).split()))
            self.field=None
        if tag=="tr" and self.row is not None:
            self.rows.append(self.row)
            self.row=None

    def text(self):
        return " ".join(" ".join(self.all_text).split())


def observed_dates(body):
    table = TableHTML(body)
    hit = next((line for line in table.rows if len(line)>1 and line[0]=="資料期間"),None)
    if not hit:
        return None
    dates = re.findall(r"\b\d{4}-\d\d-\d\d\b",hit[1])
    return dates if len(dates)==2 else None


def publication_dates(body):
    """Recognize explicit JSON-encoded official dates, never dates in examples."""
    try:
        payload = json.loads(body)
    except (ValueError,UnicodeError):
        return ()
    return payload if isinstance(payload,list) else payload.get("data",[])
