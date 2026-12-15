"""Isolated public HTTPS reads. No cookies, redirects, credentials or arbitrary URLs."""
import http.client,time,threading
from urllib.parse import urlsplit
from .inventory import need
class PublicUnavailable(Exception):pass
class Public:
    def __init__(self):
        self.gate=threading.Lock()
        self.last={};self.blocked=set();self.failures={};self.calls=0
    def get(self,url,exact=''):
        from .refetch import is_allowed_url
        from . import history
        u=urlsplit(url)
        ok=bool(exact and history.is_allowed_url(url) and url==exact and (u.netloc,u.path) in {
            ('www.twse.com.tw','/rwd/zh/afterTrading/STOCK_DAY_AVG'),
            ('www.tpex.org.tw','/www/zh-tw/afterTrading/tradingStock')})
        need(u.scheme=='https' and not u.fragment and not u.username and not u.password and not u.port and
             (ok or is_allowed_url(url)),'URL_NOT_APPROVED')
        host=u.hostname
        with self.gate:
            if host in self.blocked: raise PublicUnavailable('CIRCUIT_OPEN')
            for attempt in range(3):
                delay=self.last.get(host,0)+2.1-time.monotonic()
                if delay>0:time.sleep(delay)
                self.last[host]=time.monotonic();self.calls+=1
                conn=http.client.HTTPSConnection(host,timeout=24)
                try:
                    conn.request('GET',u.path+('?'+u.query if u.query else ''),
                        headers={'Accept-Encoding':'identity','User-Agent':'Jarvis-Historical-Data-Quality/1.0'})
                    with conn.getresponse()as r:
                        if r.status in (403,429,401,451) or 300<=r.status<400:
                            self.blocked.add(host);raise PublicUnavailable('ACCESS_PAUSED')
                        if r.status==200:
                            data=r.read(12000001)
                            if not data or len(data)>12000000 or r.length:raise PublicUnavailable('INVALID_SIZE')
                            if any(x in data[:6000].lower()for x in (b'captcha',b'access denied',b'cloudflare','禁止存取'.encode())):
                                self.blocked.add(host);raise PublicUnavailable('ACCESS_PAUSED')
                            self.failures[host]=0
                            return data
                        if r.status not in (408,500,502,503,504,522,525):raise PublicUnavailable('HTTP_REVIEW')
                        if r.getheader('Retry-After'):
                            self.blocked.add(host);raise PublicUnavailable('RETRY_LATER')
                except (OSError,http.client.HTTPException):pass
                finally:conn.close()
                if attempt<2:time.sleep(3*2**attempt)
            self.failures[host]=self.failures.get(host,0)+1
            if self.failures[host]>=3:self.blocked.add(host)
            raise PublicUnavailable('EXHAUSTED')
    def mark_invalid(self,url):
        h=urlsplit(url).hostname
        key=h+'_invalid'
        self.failures[key]=self.failures.get(key,0)+1
        if self.failures[key]>=3:self.blocked.add(h)
    def mark_valid(self,url):
        self.failures[urlsplit(url).hostname+'_invalid']=0
