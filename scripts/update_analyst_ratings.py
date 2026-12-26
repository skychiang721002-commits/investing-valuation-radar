#!/usr/bin/env python3
"""
Automated Multi-Source Institutional Analyst Ratings & Price Targets Updater (v2.17.0)
- US stocks (NASDAQ / NYSE): Yahoo Finance `upgradeDowngradeHistory` (structured, real-time)
- TW dual-listed ADRs (TSM/UMC/ASX/CHT/IMOS): Yahoo Finance Wall Street ratings converted to TWD
- TW stocks real-time broker reports: Google News Taiwan Financial RSS (Citi, Morgan Stanley, JPMorgan,
  Goldman Sachs, BofA, UBS, Nomura, CLSA, Macquarie, HSBC, Daiwa, Barclays, Bernstein, Fubon, KGI, Yuanta, etc.)
- TW / HK / JP stocks: Investing.com public equity consensus tables via Jina Reader
- Deduplicates by canonical broker (newest report per firm, up to 12 distinct firms/stock) and flags
  stale-consensus divergence alerts (e.g. when a major broker just slashed target far below old average).
- Outputs `data/analyst_ratings.json`.
Zero external dependencies (pure Python 3 standard library).
"""

from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import http.cookiejar
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

TW_TZ = timezone(timedelta(hours=8))
UA = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                  '(KHTML, like Gecko) Chrome/120.0 Safari/537.36',
    'Accept': 'text/plain,application/json,application/xml,*/*',
}

# Verified Investing.com slug overrides where default slug has no consensus table
SLUG_OVERRIDES = {
    '2330': 'taiwan-semicon',
    '2454': 'mediatek',
    '2317': 'hon-hai',
    '2327': 'yageo-corp',
    '2308': 'delta-electron',
    '6669': 'wiwynn',
    '2603': 'evergreen-mari',
    '8299': 'phison-electronics',
    '3037': 'unimicron-tech',
    '2382': 'quanta',
    '3231': 'wistron-corp',
    '2357': 'asustek-computer',
    '2303': 'united-micro',
    '3711': 'ase-industrial',
    '2379': 'realtek',
    '2408': 'nanya-tech',
    '2344': 'winbond',
    '3008': 'largan-precision',
    '2881': 'fubon-financial',
    '2882': 'cathay-financial',
    '2891': 'ctbc-financial',
    '2886': 'mega-financial',
    '2884': 'e.sun-financial',
    '2412': 'chunghwa-telecom',
    '0700': 'tencent-holdings-hk',
    '7203': 'toyota-motor-corp',
}

# Taiwan dual-listed US ADRs: TW code -> (ADR ticker, TW ordinary shares per 1 ADR)
TW_ADR_MAP = {
    '2330': ('TSM', 5.0),
    '2303': ('UMC', 5.0),
    '3711': ('ASX', 2.0),
    '2412': ('CHT', 10.0),
    '8150': ('IMOS', 20.0),
}

# Canonical authoritative broker normalization & Taiwan financial news aliases
# Order matters: longer/more specific aliases first
BROKER_ALIASES = [
    ('Morgan Stanley 摩根士丹利', ['摩根士丹利', '大摩', 'Morgan Stanley']),
    ('JPMorgan 摩根大通', ['摩根大通', '小摩', 'JPMorgan', 'JP Morgan', 'J.P. Morgan']),
    ('Goldman Sachs 高盛', ['高盛證券', '高盛', 'Goldman Sachs', 'Goldman']),
    ('Citi 花旗', ['花旗環球', '花旗證券', '花旗', 'Citigroup', 'Citi']),
    ('BofA Securities 美銀', ['美銀證券', '美銀美林', '美銀', 'BofA Securities', 'B of A Securities', 'Bank of America', 'BofA']),
    ('UBS 瑞銀', ['瑞銀證券', '瑞銀', 'UBS']),
    ('Nomura 野村', ['野村證券', '野村', 'Nomura/Instinet', 'Nomura']),
    ('CLSA 里昂', ['里昂證券', '里昂', 'CLSA']),
    ('Macquarie 麥格理', ['麥格理證券', '麥格理', 'Macquarie']),
    ('HSBC 滙豐', ['滙豐證券', '匯豐證券', '滙豐', '匯豐', 'HSBC']),
    ('Barclays 巴克萊', ['巴克萊', 'Barclays']),
    ('Bernstein 伯恩斯坦', ['伯恩斯坦', 'Bernstein SocGen Group', 'Bernstein']),
    ('Daiwa 大和', ['大和國泰', '大和證券', '大和資本', '大和', 'Daiwa']),
    ('Deutsche Bank 德意志', ['德意志證券', '德意志', 'Deutsche Bank']),
    ('Jefferies 傑富瑞', ['傑富瑞', 'Jefferies']),
    ('BNP Paribas 法巴', ['法巴', 'BNP Paribas']),
    ('Susquehanna', ['Susquehanna']),
    ('Needham', ['Needham']),
    ('TD Cowen', ['TD Cowen']),
    ('RBC Capital', ['RBC Capital']),
    ('Wells Fargo', ['Wells Fargo']),
    ('Aletheia Capital', ['Aletheia Capital', 'Aletheia']),
    ('富邦投顧', ['富邦投顧', '富邦證券', 'Fubon']),
    ('凱基投顧', ['凱基投顧', '凱基證券', 'KGI']),
    ('元大投顧', ['元大投顧', '元大證券', '元大', 'Yuanta']),
    ('群益投顧', ['群益投顧', '群益證券']),
    ('統一投顧', ['統一投顧', '統一證券']),
    ('永豐投顧', ['永豐投顧', '永豐金證券', '永豐金證']),
    ('國泰證期', ['國泰證期', '國泰證券']),
    ('中信投顧', ['中信投顧', '中信證券']),
    ('兆豐國際', ['兆豐國際', '兆豐投顧']),
    ('台新投顧', ['台新投顧']),
    ('玉山投顧', ['玉山投顧']),
    ('宏遠投顧', ['宏遠投顧']),
    ('第一金投顧', ['第一金投顧']),
    ('華南永昌', ['華南永昌']),
    ('康和證券', ['康和投顧', '康和證券']),
]

TRUSTED_TW_PUBLISHERS = re.compile(
    r'UDN|聯合|經濟日報|工商時報|中時|鉅亨|Anue|財訊|數位時代|Yahoo|科技新報|TechNews|'
    r'旺得富|今周刊|MoneyDJ|自由|ETtoday|鏡週刊|商周|CMoney|理財周刊|太報|風傳媒|'
    r'LINE TODAY|TVBS|三立|東森|非凡|民視|中央社|CNA|聚財網|BigGo|股市同學會|豐雲學堂|優分析',
    re.I,
)

# High-authority tier publishers get priority when deduplicating same-day news
TIER1_PUBLISHERS = re.compile(r'經濟日報|聯合|UDN|工商時報|鉅亨|Anue|財訊|MoneyDJ|Yahoo|TechNews|科技新報', re.I)

US_GRADE_MAP = {
    'strong buy': '強力買入',
    'buy': '買入',
    'outperform': '優於大盤',
    'overweight': '加碼',
    'market perform': '中立',
    'sector perform': '中立',
    'equal-weight': '中立',
    'equal weight': '中立',
    'neutral': '中立',
    'hold': '持有',
    'underperform': '劣於大盤',
    'underweight': '減碼',
    'sell': '賣出',
    'strong sell': '強力賣出',
}

US_ACTION_MAP = {
    'Raises': '調升',
    'Lowers': '調降',
    'Maintains': '持平',
    'Initiates': '新納入',
    'Reiterates': '重申',
    'Announces': '首次評級',
    'up': '升評',
    'down': '降評',
    'main': '維持',
    'reit': '重申',
    'init': '新納入',
}

# Match Investing.com Hong Kong Traditional Chinese markdown table rows:
# | Bernstein SocGen Group |  | 買入 | 6,520.00 | +60.99% | 5,500.00 | 持平 | 2026年11月13日 |
INVESTING_ROW_RE = re.compile(
    r'\|\s*([^|\[\]\n]{2,60}?)\s*\|\s*[^|\n]*\|\s*'
    r'(強力買入|買入|賣出|強力賣出|持有|加碼|減碼|中立|優於大盤|劣於大盤|Buy|Sell|Hold|Overweight|Outperform|Neutral|Underweight|Underperform)\s*\|\s*'
    r'([0-9,]+(?:\.[0-9]+)?)\s*\|\s*([+-]?[0-9.]+%?|-)\s*\|\s*([^|\n]*)\|\s*([^|\n]+?)\s*\|\s*(\d{4}年\d{2}月\d{2}日)\s*\|'
)

PRIORITY_CODES = [
    '2330', '2454', '2317', '2308', '6669', '2327', '2603', '8299',
    '3037', '2382', '3231', '2357', '2303', '3711', '2379', '3034',
    '2408', '2344', '3008', '2881', '2882', '2891', '2886', '2884',
    '2412', '2383', '2368', '3017', '6274', '8046', '2395', '2345',
    '3006', '2492', '3661', '3443', '3653', '2059', '2376', '1519',
    '3529', '2337', '3036', '3702', '6139', '2404', '0700', '7203',
]


def normalize_firm_name(raw_firm):
    """Unify English/Chinese variants of institutional broker names."""
    f = (raw_firm or '').strip()
    if not f:
        return ''
    fl = f.lower()
    for canon, aliases in BROKER_ALIASES:
        if fl == canon.lower():
            return canon
        for a in aliases:
            al = a.lower()
            if fl == al or (len(al) >= 4 and al in fl):
                return canon
    return f


def date_to_iso(date_str):
    """Convert 'YYYY年MM月DD日' or 'YYYY-MM-DD' to 'YYYY-MM-DD' for reliable sorting."""
    if not date_str:
        return '0000-00-00'
    m = re.search(r'(\d{4})\D+(\d{1,2})\D+(\d{1,2})', str(date_str))
    if not m:
        return '0000-00-00'
    return f'{int(m.group(1)):04d}-{int(m.group(2)):02d}-{int(m.group(3)):02d}'


def parse_cn_price_token(tok):
    """Parse Chinese/numeric target price token like '400', '3,500', '千元', '1.5千'."""
    if not tok:
        return None
    s = str(tok).replace(',', '').strip()
    if s in ('千元', '千'):
        return 1000.0
    m = re.match(r'^(\d+(?:\.\d+)?)千$', s)
    if m:
        return float(m.group(1)) * 1000.0
    try:
        v = float(s)
        return v if v > 0 else None
    except ValueError:
        return None


def load_stocks_with_slugs(index_html):
    with open(index_html, 'r', encoding='utf-8') as f:
        html = f.read()

    stocks = {}
    m_univ = re.search(r'const TAIWAN_CORE_UNIVERSE = (\[[\s\S]*?\]);', html)
    if m_univ:
        for item in json.loads(m_univ.group(1)):
            code = str(item.get('code', '')).strip().upper()
            if code:
                stocks[code] = {
                    'code': code,
                    'name': item.get('name', code),
                    'market': str(item.get('market', 'TWSE')).upper(),
                    'slug': SLUG_OVERRIDES.get(code, item.get('slug', '')),
                }

    m_ks = re.search(r'const KNOWN_SLUGS = \{([\s\S]*?)\n    \};', html)
    if m_ks:
        for line in m_ks.group(1).splitlines():
            cm = re.search(r"'([A-Z0-9]+)'\s*:\s*\{", line)
            if not cm:
                continue
            code = cm.group(1).upper()
            sm = re.search(r"slug:\s*'([^']+)'", line)
            nm = re.search(r"name:\s*'([^']+)'", line)
            mm = re.search(r"market:\s*'([^']+)'", line)
            if code not in stocks:
                stocks[code] = {
                    'code': code,
                    'name': nm.group(1) if nm else code,
                    'market': (mm.group(1) if mm else 'TWSE').upper(),
                    'slug': SLUG_OVERRIDES.get(code, sm.group(1) if sm else ''),
                }
            elif not stocks[code].get('slug') and sm:
                stocks[code]['slug'] = SLUG_OVERRIDES.get(code, sm.group(1))

    return stocks


class YahooClient:
    def __init__(self):
        self.cj = http.cookiejar.CookieJar()
        self.opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(self.cj))
        self.crumb = None

    def init_crumb(self):
        try:
            self.opener.open(urllib.request.Request('https://fc.yahoo.com', headers=UA), timeout=10)
        except Exception:
            pass
        try:
            req = urllib.request.Request('https://query1.finance.yahoo.com/v1/test/getcrumb', headers=UA)
            with self.opener.open(req, timeout=10) as r:
                self.crumb = r.read().decode('utf-8', 'ignore').strip()
        except Exception as e:
            print(f'Warning: Yahoo crumb failed: {e}', file=sys.stderr)

    def fetch_usd_twd_rate(self):
        """Fetch live USD/TWD exchange rate from Yahoo Finance (fallback 32.0)."""
        try:
            url = 'https://query1.finance.yahoo.com/v8/finance/chart/TWD=X?interval=1d&range=5d'
            req = urllib.request.Request(url, headers=UA)
            with self.opener.open(req, timeout=10) as r:
                d = json.loads(r.read().decode('utf-8', 'ignore'))
            closes = d['chart']['result'][0]['indicators']['quote'][0].get('close') or []
            vals = [float(c) for c in closes if c and c > 20.0 and c < 45.0]
            if vals:
                return vals[-1]
        except Exception as e:
            print(f'Warning: USD/TWD fetch failed ({e}), using 32.0', file=sys.stderr)
        return 32.0

    def fetch_us_ratings(self, symbol, max_rows=12):
        if not self.crumb:
            return []
        url = (
            f'https://query1.finance.yahoo.com/v10/finance/quoteSummary/{symbol}'
            f'?modules=upgradeDowngradeHistory,financialData&crumb={urllib.parse.quote(self.crumb)}'
        )
        req = urllib.request.Request(url, headers=UA)
        with self.opener.open(req, timeout=12) as r:
            d = json.loads(r.read().decode('utf-8', 'ignore'))
        res = (d.get('quoteSummary', {}).get('result') or [{}])[0]
        hist = (res.get('upgradeDowngradeHistory') or {}).get('history') or []
        out = []
        seen = set()
        for it in hist:
            tgt = it.get('currentPriceTarget')
            if not tgt or tgt <= 0:
                continue
            firm = normalize_firm_name(it.get('firm') or '')
            if not firm:
                continue
            ep = it.get('epochGradeDate') or 0
            dt = datetime.fromtimestamp(ep, TW_TZ).strftime('%Y年%m月%d日') if ep else ''
            key = (firm, round(float(tgt), 2), dt)
            if key in seen:
                continue
            seen.add(key)
            grade_raw = (it.get('toGrade') or '').strip()
            rating = US_GRADE_MAP.get(grade_raw.lower(), grade_raw or '買入')
            pt_act = it.get('priceTargetAction') or it.get('action') or ''
            action = US_ACTION_MAP.get(pt_act, pt_act or '持平')
            prev_t = it.get('priorPriceTarget')
            out.append({
                'firm': firm,
                'rating': rating,
                'target': f'{float(tgt):,.2f}',
                'targetNum': round(float(tgt), 2),
                'prevTarget': f'{float(prev_t):,.2f}' if (prev_t and prev_t > 0) else '—',
                'action': action,
                'date': dt,
                'sourceType': 'yahoo_us',
            })
            if len(out) >= max_rows:
                break
        return out


def fetch_tw_adr_ratings(yc, price_map):
    """Fetch Wall Street ratings on Taiwan dual-listed US ADRs and convert USD targets to TWD."""
    fx = yc.fetch_usd_twd_rate()
    print(f'USD/TWD rate for ADR conversion: {fx:.3f}', flush=True)
    results = {}
    for code, (adr_sym, shares_per_adr) in TW_ADR_MAP.items():
        try:
            raw_rows = yc.fetch_us_ratings(adr_sym, max_rows=12)
        except Exception as e:
            print(f'  [ADR] {code} ({adr_sym}) failed: {e}', file=sys.stderr)
            continue
        ref_p = price_map.get(code)
        converted = []
        for r in raw_rows:
            usd_t = r.get('targetNum')
            if not usd_t or usd_t <= 0:
                continue
            twd_t = round((usd_t * fx) / shares_per_adr, 2)
            if ref_p and ref_p > 0 and not (0.35 * ref_p <= twd_t <= 3.5 * ref_p):
                continue
            prev_str = '—'
            try:
                p_usd = float(str(r.get('prevTarget', '')).replace(',', ''))
                if p_usd > 0:
                    prev_str = f'{(p_usd * fx) / shares_per_adr:,.2f}'
            except ValueError:
                pass
            converted.append({
                'firm': r['firm'],
                'rating': r['rating'],
                'target': f'{twd_t:,.2f}',
                'targetNum': twd_t,
                'prevTarget': prev_str,
                'action': r['action'],
                'date': r['date'],
                'sourceType': 'adr',
                'sourceNote': f'ADR換算 ({adr_sym} US${usd_t:,.0f})',
            })
        if converted:
            results[code] = converted
            print(f'  [ADR] {code} ({adr_sym}): {len(converted)} Wall Street ratings converted to TWD', flush=True)
        time.sleep(0.15)
    return results


def build_tw_name_index(fund_stocks, root_dir):
    """Build clean stock-name -> code mapping for Taiwan stocks covered by fundamentals.json."""
    name_to_code = {}
    tw_path = os.path.join(root_dir, 'data', 'tw_stocks.json')
    dir_items = []
    if os.path.exists(tw_path):
        try:
            with open(tw_path, 'r', encoding='utf-8') as f:
                dir_items = json.load(f)
        except Exception:
            dir_items = []

    # First register all stocks present in fundamentals.json
    for c, rec in fund_stocks.items():
        n = str(rec.get('name') or '').strip()
        if not n or len(n) < 2 or c.startswith('00'):
            continue
        clean = n.replace('*', '')
        name_to_code[clean] = c
        if '-' in clean:
            base = clean.split('-')[0]
            if len(base) >= 2:
                name_to_code.setdefault(base, c)

    # Supplement from tw_stocks.json if missing
    for it in dir_items:
        c = str(it.get('c', '')).strip().upper()
        n = str(it.get('n', '')).strip()
        if c in fund_stocks and n and len(n) >= 2:
            clean = n.replace('*', '')
            name_to_code.setdefault(clean, c)

    # Common media nicknames for Taiwan blue chips
    nicknames = {
        '台積': '2330',
        '日月光': '3711',
        '大立光': '3008',
        '富邦金': '2881',
        '國泰金': '2882',
        '中信金': '2891',
        '兆豐金': '2886',
        '玉山金': '2884',
        '中華電': '2412',
    }
    for nk, code in nicknames.items():
        if code in fund_stocks:
            name_to_code.setdefault(nk, code)

    # Prevent short broker names from falsely matching stocks unless unambiguous
    for ambiguous in ('元大', '富邦', '統一', '群益', '永豐', '國泰', '中信', '兆豐', '台新', '玉山', '凱基', '康和', '宏遠'):
        name_to_code.pop(ambiguous, None)

    return name_to_code


def infer_news_action_and_rating(title, prev_p, tgt_p):
    """Infer rating action and buy/hold/sell label from a Taiwan financial headline."""
    # Action
    if prev_p and tgt_p and prev_p > 0:
        if tgt_p < prev_p * 0.99:
            action = '調降'
        elif tgt_p > prev_p * 1.01:
            action = '調升'
        else:
            action = '持平'
    elif re.search(r'砍|下修|調降|降至|降到|下調|降評|微降', title):
        action = '調降'
    elif re.search(r'調高|調升|上調|上修|拉高|拉升|升至|升評|喊上|上調至|調高至', title):
        action = '調升'
    elif re.search(r'新納入|首評|首次', title):
        action = '新納入'
    else:
        action = '重申'

    # Rating
    if re.search(r'賣出|減碼|劣於大盤|看空|喊賣', title):
        rating = '賣出' if '賣' in title else '劣於大盤'
    elif re.search(r'中立|持有|觀望', title):
        rating = '中立' if '中立' in title else '持有'
    elif re.search(r'優於大盤|加碼', title):
        rating = '優於大盤' if '優於大盤' in title else '加碼'
    elif re.search(r'強力買|喊買|買進|買入|按讚|力挺|點讚|看旺|看好', title):
        rating = '買進'
    else:
        rating = '買進' if action == '調升' else '評等更新'

    return action, rating


def fetch_tw_news_ratings(name_to_code, price_map, priority_stock_names):
    """
    Fetch real-time Taiwan broker target-price updates from Google News Taiwan RSS.
    Combines broad authoritative-broker sweeps (last 30d) + priority stock sweeps (last 45d).
    Applies strict single-broker + single-stock + price-sanity filters to prevent false positives.
    """
    queries = [
        '(大摩 OR 摩根士丹利 OR 小摩 OR 摩根大通) 目標價 when:30d',
        '(高盛 OR 花旗 OR 美銀 OR 瑞銀) 目標價 when:30d',
        '(野村 OR 里昂 OR 麥格理 OR 滙豐 OR 匯豐 OR 大和 OR 巴克萊 OR 伯恩斯坦) 目標價 when:30d',
        '(凱基投顧 OR 元大投顧 OR 富邦投顧 OR 群益投顧 OR 統一投顧 OR 永豐投顧 OR 國泰證期) 目標價 when:30d',
        '(花旗 OR 大摩 OR 小摩 OR 高盛) (大砍 OR 調降 OR 下修) 目標價 when:45d',
    ]
    # Add targeted queries for top priority Taiwan stocks (grouped 2-3 per query to stay fast & polite)
    clean_prio = [n for n in priority_stock_names if n and len(n) >= 2]
    for i in range(0, min(len(clean_prio), 36), 3):
        grp = ' OR '.join(clean_prio[i:i + 3])
        queries.append(f'({grp}) 目標價 (花旗 OR 大摩 OR 小摩 OR 高盛 OR 美銀 OR 瑞銀 OR 野村 OR 里昂 OR 麥格理 OR 大和 OR 富邦 OR 凱基 OR 元大) when:45d')

    sorted_names = sorted(name_to_code.keys(), key=len, reverse=True)
    # Keyed by (code, canonical_broker, round_target) so we can merge prevTarget/best source across outlets
    dedup_map = {}

    for q_idx, q in enumerate(queries):
        url = f'https://news.google.com/rss/search?q={urllib.parse.quote(q)}&hl=zh-TW&gl=TW&ceid=TW:zh-Hant'
        try:
            req = urllib.request.Request(url, headers={'User-Agent': UA['User-Agent']})
            with urllib.request.urlopen(req, timeout=12) as resp:
                xml_data = resp.read()
            root = ET.fromstring(xml_data)
        except Exception as e:
            print(f'  [NEWS] query {q_idx + 1} warning: {e}', file=sys.stderr)
            time.sleep(0.5)
            continue

        for it in root.findall('.//item'):
            raw_title = (it.findtext('title') or '').strip()
            link = (it.findtext('link') or '').strip()
            pub_raw = (it.findtext('pubDate') or '').strip()
            source_el = it.find('source')
            pub_name = (source_el.text or '').strip() if source_el is not None else ''

            parts = raw_title.rsplit(' - ', 1)
            title = parts[0].strip()
            if not pub_name and len(parts) > 1:
                pub_name = parts[1].strip()

            if '目標價' not in title:
                continue
            if pub_name and not TRUSTED_TW_PUBLISHERS.search(pub_name):
                continue

            # 1. Identify exactly ONE authoritative broker in headline
            found_brokers = []
            masked = title
            for canon, aliases in BROKER_ALIASES:
                for a in aliases:
                    if a in masked:
                        found_brokers.append(canon)
                        masked = masked.replace(a, ' ')
                        break
            if len(found_brokers) != 1:
                continue
            broker = found_brokers[0]

            # 2. Identify exactly ONE covered Taiwan stock in remaining headline
            matched_codes = []
            tmp = masked
            for nm in sorted_names:
                if nm in tmp:
                    c = name_to_code[nm]
                    if c not in matched_codes:
                        matched_codes.append(c)
                    tmp = tmp.replace(nm, ' ')
            if len(matched_codes) != 1:
                continue
            code = matched_codes[0]

            # 3. Extract target price (and optional previous target price)
            prev_p = None
            tgt_p = None
            m_pair = re.search(
                r'(?:從|由)\s*(?:\d{1,2}月的)?\s*(千元|\d[\d,]*(?:\.\d+)?)\s*元?'
                r'[^0-9千]{0,12}?(?:大?砍|調降|下修|降|調升|上調|上修|拉升|拉高|調高|調整|至|到)'
                r'\s*(?:至|到|為|達)?\s*(千元|\d[\d,]*(?:\.\d+)?)\s*元(?![\s/]*EPS)',
                title,
            )
            if m_pair:
                prev_p = parse_cn_price_token(m_pair.group(1))
                tgt_p = parse_cn_price_token(m_pair.group(2))
            else:
                m_one = re.search(
                    r'目標價[^0-9千元]{0,16}?(?:大?砍至|大?砍到|砍至|砍到|調降至|調降到|下修至|降至|降到|'
                    r'調高至|調升至|上調至|上修至|升至|喊至|喊到|喊上|喊|上看|直指|看至|看到|看|至|到|為|達|給|估|維持|重申)?'
                    r'\s*(千元|\d[\d,]*(?:\.\d+)?)\s*元(?![\s/]*EPS)',
                    title,
                )
                if m_one:
                    tgt_p = parse_cn_price_token(m_one.group(1))

            if not tgt_p or tgt_p <= 0:
                continue

            # 4. Strict sanity guard against stock's current price
            ref_p = price_map.get(code)
            if ref_p and ref_p > 0:
                if not (0.30 * ref_p <= tgt_p <= 3.5 * ref_p):
                    continue
                if prev_p and not (0.25 * ref_p <= prev_p <= 5.0 * ref_p):
                    prev_p = None

            # 5. Parse publication date
            try:
                dt_tw = parsedate_to_datetime(pub_raw).astimezone(TW_TZ)
                date_cn = dt_tw.strftime('%Y年%m月%d日')
                iso_d = dt_tw.strftime('%Y-%m-%d')
            except Exception:
                continue

            action, rating = infer_news_action_and_rating(title, prev_p, tgt_p)
            is_tier1 = bool(TIER1_PUBLISHERS.search(pub_name))

            # Deduplicate same (code, broker, target) across multiple outlets, keeping richest metadata
            key = (code, broker, round(tgt_p, 1))
            entry = {
                'firm': broker,
                'rating': rating,
                'target': f'{tgt_p:,.2f}',
                'targetNum': round(tgt_p, 2),
                'prevTarget': f'{prev_p:,.2f}' if (prev_p and prev_p > 0) else '—',
                'action': action,
                'date': date_cn,
                'sourceType': 'news',
                'sourceNote': f'財經快訊 ({pub_name})' if pub_name else '財經快訊',
                'newsUrl': link,
                'newsTitle': title[:90],
                '_iso': iso_d,
                '_tier1': is_tier1,
            }
            ex = dedup_map.get(key)
            if not ex:
                dedup_map[key] = entry
            else:
                # Merge prevTarget if newly found, prefer Tier-1 publisher or newer date
                if ex['prevTarget'] == '—' and entry['prevTarget'] != '—':
                    ex['prevTarget'] = entry['prevTarget']
                    if entry['action'] in ('調降', '調升'):
                        ex['action'] = entry['action']
                if (entry['_tier1'] and not ex['_tier1']) or (entry['_iso'] > ex['_iso'] and entry['_tier1'] == ex['_tier1']):
                    saved_prev = ex['prevTarget'] if entry['prevTarget'] == '—' else entry['prevTarget']
                    dedup_map[key] = entry
                    dedup_map[key]['prevTarget'] = saved_prev

        time.sleep(0.35)

    # Group by stock code
    by_code = {}
    for (code, _, _), row in dedup_map.items():
        clean_row = {k: v for k, v in row.items() if not k.startswith('_')}
        by_code.setdefault(code, []).append(clean_row)

    total_rows = sum(len(v) for v in by_code.values())
    print(f'Fetched {total_rows} real-time Taiwan broker news targets across {len(by_code)} stocks', flush=True)
    return by_code


def parse_investing_ratings(md):
    ratings = []
    seen = set()
    for m in INVESTING_ROW_RE.finditer(md):
        firm = normalize_firm_name(m.group(1).strip())
        if not firm or firm in ('公司', '名稱', '持有者') or '---' in firm:
            continue
        rating = m.group(2).strip()
        target_str = m.group(3).strip()
        try:
            target_num = float(target_str.replace(',', ''))
        except ValueError:
            continue
        if target_num <= 0:
            continue
        upside = m.group(4).strip()
        prev_t = m.group(5).strip() or '—'
        action = m.group(6).strip()
        date_str = m.group(7).strip()
        key = (firm, target_str, date_str)
        if key in seen:
            continue
        seen.add(key)
        ratings.append({
            'firm': firm,
            'rating': rating,
            'target': f'{target_num:,.2f}',
            'targetNum': round(target_num, 2),
            'upside': upside,
            'prevTarget': prev_t,
            'action': action,
            'date': date_str,
            'sourceType': 'investing',
        })
        if len(ratings) >= 12:
            break
    return ratings


def fetch_investing_ratings_for_stock(code, info):
    slug = (info.get('slug') or '').strip()
    if not slug:
        return code, [], None, None

    url = f'https://r.jina.ai/https://hk.investing.com/equities/{slug}'
    last_err = None
    for attempt in range(2):
        try:
            req = urllib.request.Request(
                url,
                headers={
                    'User-Agent': 'Mozilla/5.0',
                    'X-Wait-For-Selector': 'h1',
                },
            )
            with urllib.request.urlopen(req, timeout=22) as r:
                md = r.read().decode('utf-8', 'ignore')
            rows = parse_investing_ratings(md)
            if rows:
                return code, rows, 'Investing.com 公開分析師共識表', None
            if 'Performing security verification' in md or 'CAPTCHA' in md:
                return code, [], None, 403
            return code, [], None, None
        except urllib.error.HTTPError as e:
            last_err = e.code
            if e.code == 429 and attempt == 0:
                time.sleep(10)
                continue
            return code, [], None, e.code
        except Exception:
            if attempt == 0:
                time.sleep(3)
                continue
            return code, [], None, last_err
    return code, [], None, last_err


def merge_and_dedup_ratings(candidate_rows, now_tw, max_firms=12, ref_price=None, ana_low=None, ana_high=None):
    """
    Merge broker ratings from all sources (news + ADR + Investing.com + Yahoo US + prior cache).
    Keeps the MOST RECENT report per canonical broker firm so no single broker hogs the table.
    """
    cutoff_iso = (now_tw - timedelta(days=270)).strftime('%Y-%m-%d')
    # Build generous valid-price band using current price and official consensus low/high
    band_lo = None
    band_hi = None
    anchors = [v for v in (ref_price, ana_low, ana_high) if v and v > 0]
    if anchors:
        band_lo = min(anchors) * 0.40
        band_hi = max(anchors) * 1.45 if ana_high else (max(anchors) * 3.5)

    # Source priority when same firm has report on the same date (higher wins)
    src_rank = {'yahoo_us': 4, 'investing': 3, 'adr': 2, 'news': 1}
    by_firm = {}

    for raw_r in candidate_rows:
        if not isinstance(raw_r, dict):
            continue
        firm = normalize_firm_name(raw_r.get('firm') or '')
        t_num = raw_r.get('targetNum')
        if not firm or not t_num or float(t_num) <= 0:
            continue
        t_val = round(float(t_num), 2)
        if band_lo is not None and band_hi is not None and not (band_lo <= t_val <= band_hi):
            continue
        r = dict(raw_r)
        r['firm'] = firm
        r['targetNum'] = t_val
        r['target'] = f'{r["targetNum"]:,.2f}'
        iso_d = date_to_iso(r.get('date'))
        if iso_d != '0000-00-00' and iso_d < cutoff_iso:
            continue

        cur = by_firm.get(firm)
        if not cur:
            by_firm[firm] = (iso_d, src_rank.get(r.get('sourceType'), 0), r)
        else:
            cur_iso, cur_rank, cur_r = cur
            new_rank = src_rank.get(r.get('sourceType'), 0)
            # Treat reports within 2 days of each other as the same event, preferring higher-rank source
            if iso_d > cur_iso:
                # Preserve newsUrl if same target & close date
                if abs(r['targetNum'] - cur_r['targetNum']) < 0.01 and not r.get('newsUrl') and cur_r.get('newsUrl'):
                    r['newsUrl'] = cur_r['newsUrl']
                by_firm[firm] = (iso_d, new_rank, r)
            elif iso_d == cur_iso and new_rank > cur_rank:
                if not r.get('newsUrl') and cur_r.get('newsUrl'):
                    r['newsUrl'] = cur_r['newsUrl']
                if r.get('prevTarget') in (None, '', '-', '—') and cur_r.get('prevTarget') not in (None, '', '-', '—'):
                    r['prevTarget'] = cur_r['prevTarget']
                by_firm[firm] = (iso_d, new_rank, r)
            elif iso_d == cur_iso and new_rank == cur_rank:
                if cur_r.get('prevTarget') in (None, '', '-', '—') and r.get('prevTarget') not in (None, '', '-', '—'):
                    cur_r['prevTarget'] = r['prevTarget']
                if not cur_r.get('newsUrl') and r.get('newsUrl'):
                    cur_r['newsUrl'] = r['newsUrl']

    merged = [item[2] for item in sorted(by_firm.values(), key=lambda x: (x[0], x[1]), reverse=True)]
    return merged[:max_firms]


def compute_latest_alert(ratings, consensus_target, now_tw):
    """
    Detect recent target-price direction for UI badges ('目標調降' / '目標調高'):
    1) Sharp divergence vs consensus (<=35d): <= -25% -> 'down', >= +30% -> 'up'
    2) Explicit recent broker target cut/hike (<=14d): action 調降/降級 or 調升/升評 -> 'down'/'up'
    Returns (alert_type, alert_message) or (None, None).
    """
    if not ratings:
        return None, None
    recent_35 = (now_tw - timedelta(days=35)).strftime('%Y-%m-%d')
    recent_14 = (now_tw - timedelta(days=14)).strftime('%Y-%m-%d')

    # Pass 1: Sharp divergence vs consensus within 35 days
    if consensus_target and consensus_target > 0:
        for r in ratings:
            iso_d = date_to_iso(r.get('date'))
            if iso_d < recent_35:
                break
            t_num = r.get('targetNum')
            if not t_num or t_num <= 0:
                continue
            diff_pct = (t_num / consensus_target - 1.0) * 100.0
            if diff_pct <= -25.0:
                return 'down', (
                    f"目標調降：{r['firm']} ({r['date']}) 目標價 {t_num:,.0f}，"
                    f"較共識 {consensus_target:,.0f} 低 {abs(diff_pct):.0f}%"
                )
            if diff_pct >= 30.0:
                return 'up', (
                    f"目標調高：{r['firm']} ({r['date']}) 目標價 {t_num:,.0f}，"
                    f"較共識 {consensus_target:,.0f} 高 {diff_pct:.0f}%"
                )

    # Pass 2: Explicit recent broker cut/hike within 14 days
    for r in ratings:
        iso_d = date_to_iso(r.get('date'))
        if iso_d < recent_14:
            break
        t_num = r.get('targetNum')
        if not t_num or t_num <= 0:
            continue
        act = str(r.get('action') or '')
        prev_num = None
        try:
            pv = float(str(r.get('prevTarget') or '').replace(',', ''))
            if pv > 0:
                prev_num = pv
        except ValueError:
            prev_num = None

        if any(k in act for k in ('調降', '降級', '下修', '砍')) or (prev_num and t_num <= prev_num * 0.92):
            prev_txt = f'（原 {prev_num:,.0f}）' if prev_num else ''
            return 'down', f"目標調降：{r['firm']} ({r['date']}) 調降至 {t_num:,.0f}{prev_txt}"
        if any(k in act for k in ('調升', '升評', '上調', '上修')) or (prev_num and t_num >= prev_num * 1.08):
            prev_txt = f'（原 {prev_num:,.0f}）' if prev_num else ''
            return 'up', f"目標調高：{r['firm']} ({r['date']}) 調高至 {t_num:,.0f}{prev_txt}"

    return None, None


def compute_recency_target(ratings, consensus_target, now_dt, half_life_days=45.0):
    """Compute exponentially time-decayed broker target (45-day half-life) so stale old reports cannot mask recent cuts."""
    if not ratings:
        return None, 0, None
    w_sum = 0.0
    t_sum = 0.0
    cnt = 0
    today = now_dt.date()
    for r in ratings:
        t_num = r.get('targetNum')
        if not t_num or t_num <= 0:
            try:
                t_num = float(str(r.get('target') or '').replace(',', '').strip())
            except (TypeError, ValueError):
                continue
        if not t_num or t_num <= 0:
            continue
        iso_d = date_to_iso(r.get('date'))
        age = 90.0
        if iso_d and len(iso_d) >= 10:
            try:
                dt = datetime.strptime(iso_d[:10], '%Y-%m-%d').date()
                age = max(0.0, float((today - dt).days))
            except ValueError:
                pass
        w = 0.5 ** (age / half_life_days)
        w_sum += w
        t_sum += w * t_num
        cnt += 1
    if w_sum <= 0 or cnt == 0:
        return None, 0, None
    rec_t = round(t_sum / w_sum, 2)
    stale_pct = round(((rec_t - consensus_target) / consensus_target) * 100.0, 1) if (consensus_target and consensus_target > 0) else None
    return rec_t, cnt, stale_pct


def summarize_sources(ratings):
    labels = []
    types = {r.get('sourceType') for r in ratings}
    if 'news' in types:
        labels.append('財經新聞快訊')
    if 'adr' in types:
        labels.append('華爾街 ADR 換算')
    if 'investing' in types:
        labels.append('Investing.com 共識表')
    if 'yahoo_us' in types:
        labels.append('Yahoo 華爾街投行')
    return ' + '.join(labels) if labels else '公開機構共識表'


def main():
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    index_html = os.path.join(root, 'index.html')
    out_path = os.path.join(root, 'data', 'analyst_ratings.json')
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    now = datetime.now(TW_TZ)

    limit_inv = None
    if '--limit' in sys.argv:
        try:
            limit_inv = int(sys.argv[sys.argv.index('--limit') + 1])
        except Exception:
            limit_inv = None
    skip_inv = '--skip-investing' in sys.argv

    # Preserve existing valid ratings so temporary rate-limits don't wipe prior data
    existing = {}
    if os.path.exists(out_path):
        try:
            with open(out_path, 'r', encoding='utf-8') as f:
                existing = json.load(f).get('stocks', {})
        except Exception:
            existing = {}

    fund_path = os.path.join(root, 'data', 'fundamentals.json')
    fund_stocks = {}
    analyst_covered = set()
    price_map = {}
    consensus_map = {}
    if os.path.exists(fund_path):
        try:
            fund_stocks = json.load(open(fund_path, 'r', encoding='utf-8')).get('stocks', {})
            for c, rec in fund_stocks.items():
                if (rec.get('analystCount') or 0) >= 1 or (rec.get('analystTarget') or 0) > 0:
                    analyst_covered.add(c)
                p = (rec.get('perf') or {}).get('basePrice')
                if p and p > 0:
                    price_map[c] = float(p)
                t = rec.get('analystTarget')
                if t and t > 0:
                    consensus_map[c] = float(t)
        except Exception:
            pass

    stocks = load_stocks_with_slugs(index_html)
    # Also ensure every stock in fundamentals.json has metadata available for news/ADR merging
    for c, rec in fund_stocks.items():
        if c not in stocks:
            stocks[c] = {
                'code': c,
                'name': rec.get('name') or c,
                'market': str(rec.get('market') or 'TWSE').upper(),
                'slug': SLUG_OVERRIDES.get(c, ''),
            }
    print(f'Loaded {len(stocks)} stocks ({len(analyst_covered)} with analyst coverage)', flush=True)

    # Collect fresh ratings by stock code across all sources
    fresh_by_code = {}

    # 1. US stocks via Yahoo Finance upgradeDowngradeHistory
    yc = YahooClient()
    yc.init_crumb()
    us_ok = 0
    for code, info in stocks.items():
        if info['market'] in ('NASDAQ', 'NYSE', 'AMEX', 'US'):
            try:
                rows = yc.fetch_us_ratings(code)
                if rows:
                    fresh_by_code.setdefault(code, []).extend(rows)
                    us_ok += 1
                    print(f'  [US] {code:5s} {info["name"][:8]:8s}: {len(rows)} rows (latest {rows[0]["date"]})', flush=True)
            except Exception as e:
                print(f'  [US] {code} failed: {e}', file=sys.stderr)
            time.sleep(0.15)

    # 2. Taiwan dual-listed US ADRs converted to TWD
    adr_map = fetch_tw_adr_ratings(yc, price_map)
    adr_ok = len(adr_map)
    for code, rows in adr_map.items():
        fresh_by_code.setdefault(code, []).extend(rows)

    # 3. Taiwan real-time broker reports via Google News Taiwan Financial RSS
    name_to_code = build_tw_name_index(fund_stocks, root)
    priority_names = [
        (stocks.get(c) or {}).get('name', '').replace('*', '')
        for c in PRIORITY_CODES
        if c in fund_stocks
    ]
    news_map = fetch_tw_news_ratings(name_to_code, price_map, priority_names)
    news_ok = len(news_map)
    for code, rows in news_map.items():
        fresh_by_code.setdefault(code, []).extend(rows)

    # 4. TW / HK / JP stocks via Investing.com (priority-ordered, polite 3.2s pacing for Jina free tier)
    inv_ok = 0
    if not skip_inv:
        prio_rank = {c: i for i, c in enumerate(PRIORITY_CODES)}
        non_us = [
            (c, info) for c, info in stocks.items()
            if info['market'] not in ('NASDAQ', 'NYSE', 'AMEX', 'US')
            and info.get('slug')
            and (not analyst_covered or c in analyst_covered)
        ]
        non_us.sort(key=lambda kv: (prio_rank.get(kv[0], 9999), kv[0]))
        if limit_inv is not None:
            non_us = non_us[:limit_inv]

        print(f'Fetching Investing.com institutional tables for {len(non_us)} TW/HK/JP stocks (polite pacing)...', flush=True)
        consec_blocked = 0
        for idx, (c, info) in enumerate(non_us, 1):
            code, rows, _src, err_code = fetch_investing_ratings_for_stock(c, info)
            if rows:
                fresh_by_code.setdefault(code, []).extend(rows)
                inv_ok += 1
                consec_blocked = 0
                print(f'  [INV {idx:3d}/{len(non_us)}] {code:5s} {info["name"][:6]:6s}: {len(rows)} rows (latest {rows[0]["date"]})', flush=True)
            else:
                if err_code in (403, 429, 451):
                    consec_blocked += 1
                else:
                    consec_blocked = 0
                if consec_blocked >= 5 and inv_ok == 0:
                    print(
                        f'  [INV] r.jina.ai blocked ({err_code}) for {consec_blocked} consecutive requests; '
                        f'skipping remaining Investing.com fetches (cached tables + News + ADR preserved).',
                        flush=True,
                    )
                    break
                if idx % 10 == 0 or idx == len(non_us):
                    print(f'  [INV {idx:3d}/{len(non_us)}] progress (fetched {inv_ok} tables)', flush=True)
            time.sleep(3.2)

    # 5. Merge fresh ratings with existing cached ratings (deduplicated per canonical broker)
    all_codes = sorted(set(existing.keys()) | set(fresh_by_code.keys()))
    out_stocks = {}
    all_firms = set()
    for code in all_codes:
        prev_entry = existing.get(code) or {}
        prev_rows = prev_entry.get('ratings') or []
        # Tag legacy cached rows with sourceType if missing
        tagged_prev = []
        for pr in prev_rows:
            r2 = dict(pr)
            if not r2.get('sourceType'):
                src_s = str(prev_entry.get('source') or '')
                r2['sourceType'] = 'yahoo_us' if 'Yahoo' in src_s else 'investing'
            tagged_prev.append(r2)

        f_rec = fund_stocks.get(code) or {}
        merged_rows = merge_and_dedup_ratings(
            fresh_by_code.get(code, []) + tagged_prev,
            now,
            max_firms=12,
            ref_price=price_map.get(code),
            ana_low=f_rec.get('analystLow'),
            ana_high=f_rec.get('analystHigh'),
        )
        if not merged_rows:
            continue
        for r in merged_rows:
            all_firms.add(r['firm'])
        info = stocks.get(code) or {}
        name = info.get('name') or prev_entry.get('name') or code
        cons_tgt = consensus_map.get(code)
        alert_type, alert = compute_latest_alert(merged_rows, cons_tgt, now)
        rec_tgt, rec_cnt, stale_pct = compute_recency_target(merged_rows, cons_tgt, now)
        if not alert and stale_pct is not None and stale_pct <= -15.0 and rec_cnt >= 2:
            alert_type = 'down'
            alert = f'目標調降：近期報告時間加權目標價 {rec_tgt:,.0f}，較舊共識低 {abs(stale_pct):.0f}%（留意過期報告高估）'
        entry = {
            'code': code,
            'name': name,
            'source': summarize_sources(merged_rows),
            'brokerCount': len(merged_rows),
            'updatedAt': now.strftime('%Y-%m-%d %H:%M'),
            'ratings': merged_rows,
        }
        if rec_tgt:
            entry['recencyTarget'] = rec_tgt
            entry['recencyCount'] = rec_cnt
        if stale_pct is not None:
            entry['staleConsensusPct'] = stale_pct
        if alert:
            entry['latestAlert'] = alert
            entry['latestAlertType'] = alert_type
        out_stocks[code] = entry

    payload = {
        'version': '2.18.0',
        'updatedAt': now.strftime('%Y-%m-%d %H:%M:%S'),
        'timestamp': int(now.timestamp()),
        'total': len(out_stocks),
        'uniqueFirms': len(all_firms),
        'freshFetched': {'us': us_ok, 'adr': adr_ok, 'news': news_ok, 'investing': inv_ok},
        'stocks': out_stocks,
    }
    with open(out_path, 'w', encoding='utf-8') as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    print(
        f'Done! Saved {len(out_stocks)} stocks institutional ratings ({len(all_firms)} unique brokers | '
        f'fresh US={us_ok}, ADR={adr_ok}, News={news_ok}, Investing={inv_ok}) -> {out_path}'
    )


if __name__ == '__main__':
    main()
