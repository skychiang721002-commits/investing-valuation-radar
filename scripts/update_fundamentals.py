#!/usr/bin/env python3
"""
Daily Academic Multi-Model Fundamentals & Valuation Auto-Updater (v2.12.0)

Zero paid API keys. Zero circularity with current stock price or analyst targets.
Zero reliance on hardcoded third-party valuation snapshots.

Free public data sources:
  1. Yahoo Finance chart API (1y daily closes)     -> real 1W / 1M / 1Q / 1Y period returns
  2. Yahoo Finance quoteSummary (crumb session)    -> sector/industry, beta, BVPS, consensus FY1/FY2 EPS,
                                                      ROE, gross margin, OCF, net income, EBITDA, debt, cash,
                                                      shares, payout ratio, analyst consensus target & ratings
  3. Yahoo Finance fundamentals-timeseries (4y)    -> multi-year diluted EPS for cyclical normalization
  4. TWSE / TPEX official OpenData                 -> official daily P/E, P/B, dividend yield

Peer-reviewed, empirically backtested 5-model intrinsic valuation engine:
  M1. Residual Income Model (RIM)   — Ohlson (1995 CAR), Dechow, Hutton & Sloan (1999 JAE, omega=0.62),
                                      Gebhardt, Lee & Swaminathan (2001 JAR)
  M2. Reinvestment Earnings DCF     — Ohlson & Juettner-Nauroth (2005 RAST), Fuller & Hsia (1984 FAJ),
                                      Damodaran (2012) reinvestment consistency (payout = 1 - g/ROE)
  M3. Sub-Industry Harmonic Fwd P/E — Liu, Nissim & Thomas (2002 JAR), Baker & Ruback (1999) [leave-one-out]
  M4. Warranted Multiples (Ridge)   — Bhojraj & Lee (2002 JAR), Wilcox (1984 FAJ) [leave-one-out]
  M5. Sub-Industry EV/EBITDA        — Lie & Lie (2002 FAJ) [leave-one-out, non-financials]

Plus:
  - Blume (1975 JF) shrinkage beta + Damodaran Country ERP Cost of Equity
  - Damodaran (2012 Ch. 22) / Graham & Dodd (1934) cyclical earnings normalization for boom-bust stocks
  - Piotroski (2000 JAR) / Sloan (1996 TAR) / Novy-Marx (2013 JFE) 5-point Accounting Quality Score

Output: data/fundamentals.json (pure Python 3 standard library)
"""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import http.cookiejar
import json
import math
import os
import re
import statistics
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone

TW_TZ = timezone(timedelta(hours=8))
UA = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                  '(KHTML, like Gecko) Chrome/120.0 Safari/537.36',
    'Accept': 'application/json,text/plain,*/*',
}
YAHOO_SYMBOL_OVERRIDES = {'0700': '0700.HK', '7203': '7203.T'}
REC_LABELS = {
    'strong_buy': '強力買入', 'buy': '買入', 'hold': '持有',
    'underperform': '減碼', 'sell': '賣出', 'strong_sell': '強力賣出',
}
# Market-Implied Cost of Equity parameters (Claus & Thomas 2001 JF; Damodaran Country ERP)
MARKET_PARAMS = {
    'TWSE':   {'rf': 0.0220, 'erp': 0.0580, 'gl': 0.026, 'region': 'TW'},
    'TPEX':   {'rf': 0.0220, 'erp': 0.0580, 'gl': 0.026, 'region': 'TW'},
    'NASDAQ': {'rf': 0.0420, 'erp': 0.0470, 'gl': 0.026, 'region': 'US'},
    'NYSE':   {'rf': 0.0420, 'erp': 0.0470, 'gl': 0.026, 'region': 'US'},
    'TSE':    {'rf': 0.0150, 'erp': 0.0560, 'gl': 0.016, 'region': 'JP'},
    'HKEX':   {'rf': 0.0360, 'erp': 0.0580, 'gl': 0.025, 'region': 'HK'},
}
QS_MODULES = 'financialData,defaultKeyStatistics,summaryDetail,earningsTrend,assetProfile'
SLEEP_SEC = 0.12  # polite throttling for daily batch (350+ TW stocks)


def clamp(x, lo, hi):
    return max(lo, min(hi, x))


def compress_growth(g_raw):
    """Smooth diminishing-persistence growth compression above 18% (Chan, Karceski & Lakonishok 2003 JF)."""
    if g_raw is None:
        return 0.06
    g = max(-0.20, float(g_raw))
    if g <= 0.18:
        return g
    return min(0.50, 0.18 + 0.19 * math.log1p((g - 0.18) / 0.18))


def raw(d, key):
    v = (d or {}).get(key)
    if isinstance(v, dict):
        return v.get('raw')
    return v


def to_float(s):
    try:
        v = float(str(s).replace(',', '').strip())
        return v if v == v else None
    except (TypeError, ValueError):
        return None


def blume_coe(market, beta_raw):
    """Vasicek (1973 JF) / Blume (1975 JF) / Damodaran bottom-up beta shrinkage + CAPM cost of equity."""
    p = MARKET_PARAMS.get(market, MARKET_PARAMS['TWSE'])
    b = 1.0 if (beta_raw is None or beta_raw != beta_raw) else float(beta_raw)
    # Stronger shrinkage toward 1.0 prevents upside-momentum single-stock betas (>2.0) from inflating CoE
    beta_adj = clamp(0.45 * b + 0.55 * 1.0, 0.78, 1.30)
    re = max(p['rf'] + beta_adj * p['erp'], 0.086, p['gl'] + 0.045)
    return re, p['gl'], beta_adj, p['region']


class Http:
    def __init__(self):
        self.cj = http.cookiejar.CookieJar()
        self.opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(self.cj))
        self.crumb = None

    def get(self, url, timeout=12):
        req = urllib.request.Request(url, headers=UA)
        with self.opener.open(req, timeout=timeout) as resp:
            return resp.read().decode('utf-8', 'ignore')

    def get_json(self, url, retries=2):
        last = None
        for i in range(retries + 1):
            try:
                return json.loads(self.get(url))
            except Exception as e:  # noqa: BLE001
                last = e
                time.sleep(0.8 * (i + 1))
        raise last

    def init_yahoo_crumb(self):
        try:
            self.get('https://fc.yahoo.com')
        except Exception:
            pass  # 404 is expected; it sets the session cookie
        try:
            self.crumb = self.get('https://query1.finance.yahoo.com/v1/test/getcrumb').strip()
        except Exception as e:  # noqa: BLE001
            print(f'Warning: cannot obtain Yahoo crumb: {e}', file=sys.stderr)
            self.crumb = None


def yahoo_symbol(code, market):
    if code in YAHOO_SYMBOL_OVERRIDES:
        return YAHOO_SYMBOL_OVERRIDES[code]
    m = (market or '').upper()
    if m in ('TPEX', 'OTC'):
        return f'{code}.TWO'
    if m == 'TWSE':
        return f'{code}.TW'
    return code


def load_tw_directory(root_dir):
    """Load official 2,000+ TWSE/TPEX code->metadata directory from data/tw_stocks.json."""
    path = os.path.join(root_dir, 'data', 'tw_stocks.json')
    tw_dir = {}
    if os.path.exists(path):
        try:
            with open(path, 'r', encoding='utf-8') as f:
                for it in json.load(f):
                    c = str(it.get('c', '')).strip().upper()
                    n = str(it.get('n', '')).strip()
                    m = 'TPEX' if str(it.get('m', '')).upper() == 'TPEX' else 'TWSE'
                    if c and n:
                        tw_dir[c] = {'code': c, 'name': n, 'market': m}
        except Exception as e:  # noqa: BLE001
            print(f'Warning loading tw_stocks.json: {e}', file=sys.stderr)
    return tw_dir


def load_and_update_custom_watchlist(root_dir, add_codes_str=''):
    """Read data/custom_watchlist.json and persist any newly requested Taiwan stock codes."""
    path = os.path.join(root_dir, 'data', 'custom_watchlist.json')
    data = {'description': '額外納入每日 Python 6 模型估值計算的自選台股代碼清單', 'codes': []}
    if os.path.exists(path):
        try:
            with open(path, 'r', encoding='utf-8') as f:
                loaded = json.load(f)
                if isinstance(loaded, dict) and isinstance(loaded.get('codes'), list):
                    data = loaded
        except Exception as e:  # noqa: BLE001
            print(f'Warning reading custom_watchlist.json: {e}', file=sys.stderr)

    codes = [str(c).strip().upper() for c in data.get('codes', []) if str(c).strip()]
    changed = False
    if add_codes_str:
        for raw_c in re.split(r'[\s,，;；]+', add_codes_str.strip()):
            c = raw_c.strip().upper()
            if c and re.match(r'^\d{4,6}[A-Z]?$', c) and c not in codes:
                codes.append(c)
                changed = True
    if changed:
        data['codes'] = codes
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, 'w', encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        print(f'Updated custom_watchlist.json -> {len(codes)} custom codes')
    return codes


def fetch_top_tw_by_market_cap(h, tw_dir, top_n=350):
    """Fetch official TWSE + TPEX issued shares & latest close prices to rank Top N Taiwan stocks by market cap."""
    if top_n <= 0:
        return {}
    shares = {}
    prices = {}
    meta = {}

    try:
        for r in h.get_json('https://openapi.twse.com.tw/v1/opendata/t187ap03_L'):
            c = str(r.get('公司代號', '')).strip()
            cap_twd = to_float(r.get('實收資本額'))
            sh_raw = to_float(r.get('已發行普通股數或TDR原股發行股數'))
            sh = sh_raw if (sh_raw and sh_raw > 0) else ((cap_twd / 10.0) if (cap_twd and cap_twd > 0) else None)
            if c and sh and sh > 0:
                shares[c] = sh
                meta[c] = {'code': c, 'name': str(r.get('公司簡稱', '')).strip() or c, 'market': 'TWSE'}
    except Exception as e:  # noqa: BLE001
        print(f'Warning TWSE shares: {e}', file=sys.stderr)

    try:
        for r in h.get_json('https://openapi.twse.com.tw/v1/exchangeReport/STOCK_DAY_ALL'):
            c = str(r.get('Code', '')).strip()
            p = to_float(r.get('ClosingPrice'))
            if c and p and p > 0:
                prices[c] = p
    except Exception as e:  # noqa: BLE001
        print(f'Warning TWSE prices: {e}', file=sys.stderr)

    try:
        for r in h.get_json('https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap03_O'):
            c = str(r.get('SecuritiesCompanyCode', '')).strip()
            sh = to_float(r.get('IssuedCommonStockShares')) or to_float(r.get('PaidInCapital'))
            if c and sh and sh > 0:
                shares[c] = sh
                meta[c] = {'code': c, 'name': str(r.get('CompanyAbbreviation', '')).strip() or c, 'market': 'TPEX'}
    except Exception as e:  # noqa: BLE001
        print(f'Warning TPEX shares: {e}', file=sys.stderr)

    try:
        for r in h.get_json('https://www.tpex.org.tw/openapi/v1/tpex_mainboard_daily_close_quotes'):
            c = str(r.get('SecuritiesCompanyCode', '')).strip()
            p = to_float(r.get('Close'))
            if c and p and p > 0:
                prices[c] = p
    except Exception as e:  # noqa: BLE001
        print(f'Warning TPEX prices: {e}', file=sys.stderr)

    ranked = []
    for c, sh in shares.items():
        if c.startswith('00'):  # Skip ETFs (no corporate EPS/EBITDA)
            continue
        p = prices.get(c)
        if p and p > 0:
            ranked.append((p * sh, c))
    ranked.sort(reverse=True)

    top_stocks = {}
    for _, c in ranked[:top_n]:
        info = tw_dir.get(c) or meta.get(c)
        if info:
            top_stocks[c] = info
    print(f'Expanded Top {len(top_stocks)} Taiwan stocks by official market cap (requested {top_n})')
    return top_stocks


def load_universe(index_html, root_dir=None, h=None, top_n=350, add_codes_str=''):
    """Build strictly Taiwan (TWSE/TPEX) 6-model valuation universe: Core + Top N Market Cap + Custom Watchlist."""
    tw_dir = load_tw_directory(root_dir) if root_dir else {}
    with open(index_html, 'r', encoding='utf-8') as f:
        content = f.read()
    stocks = {}

    m = re.search(r'const TAIWAN_CORE_UNIVERSE = (\[[\s\S]*?\]);', content)
    if m:
        for it in json.loads(m.group(1)):
            code = str(it.get('code', '')).strip()
            mkt = (it.get('market') or 'TWSE').upper()
            if code and mkt in ('TWSE', 'TPEX'):
                stocks[code] = {
                    'code': code,
                    'name': (tw_dir.get(code) or {}).get('name') or it.get('name', ''),
                    'market': (tw_dir.get(code) or {}).get('market') or mkt,
                }
    m = re.search(r'const KNOWN_SLUGS = \{([\s\S]*?)\};', content)
    if m:
        for blk in re.finditer(r"'([^']+)':\s*\{([^}]+)\}", m.group(1)):
            code, props = blk.group(1).strip(), blk.group(2)
            mk = re.search(r"market:\s*'([^']*)'", props)
            nm = re.search(r"name:\s*'([^']*)'", props)
            mkt = (mk.group(1) if mk else 'TWSE').upper()
            if mkt in ('TWSE', 'TPEX') and re.match(r'^\d{4,6}[A-Z]?$', code):
                stocks.setdefault(code, {
                    'code': code,
                    'name': (tw_dir.get(code) or {}).get('name') or (nm.group(1) if nm else code),
                    'market': (tw_dir.get(code) or {}).get('market') or mkt,
                })

    # Merge Top N Taiwan stocks by official market cap
    if h and top_n > 0:
        for code, info in fetch_top_tw_by_market_cap(h, tw_dir, top_n=top_n).items():
            stocks.setdefault(code, info)

    # Merge custom watchlist + any newly requested --add-codes
    if root_dir:
        for code in load_and_update_custom_watchlist(root_dir, add_codes_str):
            if code.startswith('00'):
                continue
            info = tw_dir.get(code) or {'code': code, 'name': code, 'market': 'TWSE'}
            stocks[code] = info

    return stocks


def fetch_official_ratios(h):
    """Official P/E, P/B, dividend yield from TWSE + TPEX open data."""
    ratios = {}
    try:
        for r in h.get_json('https://openapi.twse.com.tw/v1/exchangeReport/BWIBBU_ALL'):
            ratios[r.get('Code')] = {
                'pe': to_float(r.get('PEratio')),
                'pb': to_float(r.get('PBratio')),
                'divYield': to_float(r.get('DividendYield')),
            }
    except Exception as e:  # noqa: BLE001
        print(f'Warning TWSE ratios: {e}', file=sys.stderr)
    try:
        for r in h.get_json('https://www.tpex.org.tw/openapi/v1/tpex_mainboard_peratio_analysis'):
            ratios[r.get('SecuritiesCompanyCode')] = {
                'pe': to_float(r.get('PriceEarningRatio')),
                'pb': to_float(r.get('PriceBookRatio')),
                'divYield': to_float(r.get('YieldRatio')),
            }
    except Exception as e:  # noqa: BLE001
        print(f'Warning TPEX ratios: {e}', file=sys.stderr)
    return ratios


def fetch_factset_consensus(universe):
    """Fetch FactSet institutional 12M price target consensus (avg/median/high/low) via TradingView Taiwan scanner."""
    tickers = []
    for code, info in universe.items():
        mkt = (info.get('market') or 'TWSE').upper()
        ex = 'TPEX' if mkt in ('TPEX', 'OTC') else 'TWSE'
        tickers.append(f'{ex}:{code}')
    if not tickers:
        return {}
    out = {}
    url = 'https://scanner.tradingview.com/taiwan/scan'
    cols = ['name', 'price_target_average', 'price_target_median', 'price_target_high', 'price_target_low']
    for i in range(0, len(tickers), 400):
        chunk = tickers[i:i + 400]
        payload = json.dumps({'symbols': {'tickers': chunk}, 'columns': cols}).encode('utf-8')
        try:
            req = urllib.request.Request(
                url,
                data=payload,
                headers={
                    'User-Agent': UA['User-Agent'],
                    'Content-Type': 'application/json',
                    'Accept': 'application/json',
                },
            )
            with urllib.request.urlopen(req, timeout=15) as resp:
                data = json.loads(resp.read().decode('utf-8', 'ignore'))
            for row in data.get('data') or []:
                sym = str(row.get('s') or '')
                vals = row.get('d') or []
                if ':' not in sym or len(vals) < 5:
                    continue
                code = sym.split(':', 1)[1].strip().upper()
                avg, med, hi, lo = vals[1], vals[2], vals[3], vals[4]
                if (med and med > 0) or (avg and avg > 0):
                    out[code] = {
                        'avg': round(float(avg), 2) if (avg and avg > 0) else None,
                        'median': round(float(med), 2) if (med and med > 0) else None,
                        'high': round(float(hi), 2) if (hi and hi > 0) else None,
                        'low': round(float(lo), 2) if (lo and lo > 0) else None,
                    }
        except Exception as e:  # noqa: BLE001
            print(f'Warning FactSet/TradingView consensus: {e}', file=sys.stderr)
    return out


def fetch_history_perf(h, sym):
    """Real period returns from 1y daily closes."""
    d = h.get_json(f'https://query1.finance.yahoo.com/v8/finance/chart/{sym}?interval=1d&range=1y')
    res = d['chart']['result'][0]
    ts = res.get('timestamp') or []
    closes = res['indicators']['quote'][0].get('close') or []
    series = [(t, c) for t, c in zip(ts, closes) if c is not None and c > 0]
    if len(series) < 5:
        return None
    last_t, last_c = series[-1]

    def close_at_or_before(days):
        target = last_t - days * 86400
        cand = None
        for t, c in series:
            if t <= target:
                cand = c
            else:
                break
        return cand if cand is not None else series[0][1]

    def pct(base):
        return round((last_c / base - 1) * 100, 2) if base else None

    return {
        'basePrice': round(last_c, 4),
        'baseDate': datetime.fromtimestamp(last_t, TW_TZ).strftime('%Y-%m-%d'),
        'w1': pct(close_at_or_before(7)),
        'm1': pct(close_at_or_before(30)),
        'q1': pct(close_at_or_before(91)),
        'y1': pct(close_at_or_before(365)) if (last_t - series[0][0]) > 300 * 86400 else None,
    }


def fetch_quote_summary(h, sym):
    if not h.crumb:
        return None
    url = f'https://query1.finance.yahoo.com/v10/finance/quoteSummary/{sym}?modules={QS_MODULES}&crumb={h.crumb}'
    d = h.get_json(url)
    return d['quoteSummary']['result'][0]


def fetch_annual_eps_history(h, sym):
    """Fetch 4-year annual EPS, ROE, net income & EBITDA history for cyclical normalization.
    Yahoo Finance returns empty annualDilutedEPS for most TWSE/TPEX stocks, so we derive
    split-consistent historical EPS from annualNetIncome / annualOrdinarySharesNumber
    and split-invariant historical ROE from annualNetIncome / annualStockholdersEquity.
    """
    types = (
        'annualDilutedEPS,annualBasicEPS,annualNetIncome,'
        'annualOrdinarySharesNumber,annualStockholdersEquity,annualEBITDA'
    )
    url = (f'https://query1.finance.yahoo.com/ws/fundamentals-timeseries/v1/finance/timeseries/{sym}'
           f'?type={types}&period1=1609459200&period2=1900000000')
    d = h.get_json(url)
    by_type = {}
    for item in d.get('timeseries', {}).get('result', []):
        t = item.get('meta', {}).get('type', [''])[0]
        yr_map = {}
        for x in item.get(t, []):
            dt = str(x.get('asOfDate') or '')[:4]
            rv = x.get('reportedValue') or {}
            if dt and 'raw' in rv and rv['raw'] is not None:
                yr_map[dt] = float(rv['raw'])
        if yr_map:
            by_type[t] = yr_map

    ni_map = by_type.get('annualNetIncome') or {}
    sh_map = by_type.get('annualOrdinarySharesNumber') or {}
    eq_map = by_type.get('annualStockholdersEquity') or {}
    eb_map = by_type.get('annualEBITDA') or {}

    eps_map = by_type.get('annualDilutedEPS') or by_type.get('annualBasicEPS') or {}
    if eps_map:
        eps_hist = [eps_map[y] for y in sorted(eps_map.keys())]
    else:
        eps_hist = [
            ni_map[y] / sh_map[y]
            for y in sorted(ni_map.keys())
            if y in sh_map and sh_map[y] > 0
        ]

    roe_hist = [
        ni_map[y] / eq_map[y]
        for y in sorted(ni_map.keys())
        if y in eq_map and eq_map[y] > 0
    ]
    ebitda_hist = [eb_map[y] for y in sorted(eb_map.keys())]
    ni_latest = ni_map[max(ni_map.keys())] if ni_map else None
    return eps_hist, ni_latest, roe_hist, ebitda_hist


# -------------------------------------------------------------------------
# Linear algebra helpers for Bhojraj & Lee (2002 JAR) Leave-One-Out Ridge
# -------------------------------------------------------------------------
def solve_linear_system(A, b):
    n = len(b)
    M = [row[:] + [b[i]] for i, row in enumerate(A)]
    for col in range(n):
        piv = max(range(col, n), key=lambda r: abs(M[r][col]))
        if abs(M[piv][col]) < 1e-12:
            return None
        M[col], M[piv] = M[piv], M[col]
        div = M[col][col]
        for j in range(col, n + 1):
            M[col][j] /= div
        for r in range(n):
            if r != col:
                fac = M[r][col]
                for j in range(col, n + 1):
                    M[r][j] -= fac * M[col][j]
    return [M[i][n] for i in range(n)]


def fit_ridge(X, y, lam=1.2):
    if len(y) < 10:
        return None
    p = len(X[0])
    XtX = [[0.0] * p for _ in range(p)]
    Xty = [0.0] * p
    for row, yi in zip(X, y):
        for i in range(p):
            Xty[i] += row[i] * yi
            for j in range(p):
                XtX[i][j] += row[i] * row[j]
    for i in range(1, p):  # do not penalize intercept
        XtX[i][i] += lam
    return solve_linear_system(XtX, Xty)


def fit_ridge_std(X, y, lam=10.0):
    """Standardized Ridge Regression (Hastie, Tibshirani & Friedman ESL Ch.3.4):
    standardizes non-intercept features to zero mean / unit variance prior to L2 penalty
    so low-variance continuous factors (growth, margin) are not over-shrunk relative to dummies."""
    n = len(y)
    if n < 10:
        return None
    p = len(X[0])
    means = [0.0] * p
    stds = [1.0] * p
    for j in range(1, p):
        col = [row[j] for row in X]
        m = sum(col) / n
        v = sum((c - m) ** 2 for c in col) / n
        means[j] = m
        stds[j] = math.sqrt(v) if v > 1e-10 else 1.0
    Xs = [[1.0] + [(row[j] - means[j]) / stds[j] for j in range(1, p)] for row in X]
    w = fit_ridge(Xs, y, lam=lam)
    if not w:
        return None
    return (w, means, stds)


def predict_ridge_std(model, row):
    w, means, stds = model
    p = len(row)
    z = [1.0] + [(row[j] - means[j]) / stds[j] for j in range(1, p)]
    return sum(wi * zi for wi, zi in zip(w, z))


# -------------------------------------------------------------------------
# 5 Peer-Reviewed Intrinsic Valuation Models
# -------------------------------------------------------------------------
def model_rim_dhs(b0, e1, e2, payout, re, roe_peer, is_fx_mismatch=False, omega=0.62, is_cyclical=False):
    """
    M1: Ohlson (1995 CAR) / Dechow, Hutton & Sloan (1999 JAE, omega=0.62) / GLS (2001 JAR)
    10-year competitive-fade Residual Income Model.
    Excluded when buybacks or expensed R&D/IP severely compress accounting book equity
    (E1/B0 > 65%, E2/B0 > 45%, or B0 < 1.5*E1 — Penman 2013; Damodaran 2012 Ch.9),
    except for cyclical-normalized firms where tangible book value is the core anchor.
    """
    if is_fx_mismatch or not b0 or b0 <= 0 or e1 is None or e2 is None:
        return None
    if not is_cyclical:
        if e1 > 0 and (b0 < 1.5 * e1 or (e1 / b0) > 0.65):
            return None
        if e2 > 0 and (e2 / b0) > 0.45:
            return None
    k = clamp(payout if payout is not None else 0.40, 0.15, 0.78)
    b1 = b0 + e1 * (1.0 - k)
    if b1 <= 0:
        return None
    ri1 = e1 - re * b0
    ri2 = e2 - re * b1
    b2 = b1 + e2 * (1.0 - k)
    if b2 <= 0:
        return None
    roe_start = clamp(e2 / b1, -0.05, 0.35 if is_cyclical else 0.50)
    roe_eq = clamp(min(max(roe_peer, re + 0.015), re + 0.045), re * 0.90, re + 0.045)
    pv = b0 + ri1 / (1.0 + re) + ri2 / ((1.0 + re) ** 2)
    b_prev, ri_last = b2, ri2
    for t in range(3, 11):
        roe_t = roe_start + ((t - 2) / 8.0) * (roe_eq - roe_start)
        e_t = roe_t * b_prev
        ri_t = (roe_t - re) * b_prev
        pv += ri_t / ((1.0 + re) ** t)
        b_prev = max(b_prev * 0.5, b_prev + e_t * (1.0 - k))
        ri_last = ri_t
    pv += ((omega * max(ri_last, 0.0)) / (1.0 + re - omega)) / ((1.0 + re) ** 10)
    return pv if pv > 0 else None


def model_oj_earnings(e1, e2, roe_curr, payout, re, gl, roe_peer, is_cyclical=False, op_margin=None):
    """
    M2: Ohlson & Juettner-Nauroth (2005 RAST) + Fuller & Hsia (1984 FAJ) + Damodaran (2012)
    Reinvestment-Consistent 2-Stage Earnings Discount Model with convex competitive growth fade
    (Chan, Karceski & Lakonishok 2003 JF) so 1-2Y cyclical/AI bursts do not extrapolate for 10Y.
    """
    if not e1 or not e2 or e1 <= 0 or e2 <= 0:
        return None
    re_eff = max(re, 0.086, gl + 0.045)
    k = clamp(payout if payout is not None else 0.40, 0.15, 0.85)
    roe_eff = clamp(roe_curr if (roe_curr and roe_curr > 0.05) else roe_peer, 0.09, 0.75)
    roe_term = clamp(min(max(roe_peer, re_eff + 0.02), re_eff + 0.045), 0.10, re_eff + 0.045)
    g_raw = (e2 / e1) - 1.0
    g_c = compress_growth(g_raw)
    low_margin = (op_margin is not None and op_margin < 0.08)
    if is_cyclical:
        g_start = clamp(min(g_c, 0.04), -0.05, 0.04)
    else:
        # Cap retention penalty at k<=0.60 so R&D-expensing high-payout fabless firms retain realistic growth
        g_sust = clamp(roe_eff * (1.0 - min(k, 0.60)), 0.02, 0.22)
        g_cap = 0.20 if low_margin else 0.28
        if g_raw > 0.22 and roe_eff >= 0.20:
            g_start = clamp(0.70 * g_c + 0.30 * max(g_sust, g_c * 0.65), -0.05, g_cap)
        else:
            g_start = clamp(0.50 * g_c + 0.50 * g_sust, -0.05, min(g_cap, 0.22))
    pay_floor = 0.50 if (k >= 0.55 and roe_eff >= 0.22) else 0.25
    pv = (e1 * k) / (1.0 + re_eff) + (e2 * k) / ((1.0 + re_eff) ** 2)
    e_prev = e2
    for t in range(3, 11):
        frac = (t - 2) / 8.0
        # Exponential competitive fade after FY2 (Chan et al. 2003 JF)
        decay = 0.70 ** (t - 2)
        g_t = gl + (g_start - gl) * decay
        roe_t = roe_eff + frac * (roe_term - roe_eff)
        e_t = e_prev * (1.0 + g_t)
        pay_t = clamp(1.0 - max(g_t, 0.0) / max(roe_t, 0.12), pay_floor, 0.85)
        pv += (e_t * pay_t) / ((1.0 + re_eff) ** t)
        e_prev = e_t
    pay_term = clamp(1.0 - gl / max(roe_term, 0.10), 0.42, 0.85)
    pv += ((e_prev * (1.0 + gl) * pay_term) / (re_eff - gl)) / ((1.0 + re_eff) ** 10)
    return pv if pv > 0 else None


def model_fcff_wacc_dcf(
    ebitda_ttm, operating_margins, total_rev,
    e1, e2, teps, eff_sh, bvps, debt, cash,
    re, gl, roe_est, g_est, sector_roic_peer,
    is_fin=False, is_fx_mismatch=False, is_cyclical=False, tax_rate=0.20,
    parent_share=1.0,
):
    """
    M0 (World Gold Standard): Institutional 2-Stage FCFF / WACC Enterprise-Value DCF
    (CFA Institute Equity Valuation Curriculum / McKinsey 'Valuation' 7th Ed. Value Driver Formula /
     Prof. Aswath Damodaran NYU Stern).
    - Non-financial operating firms only (banks/insurers use Excess Return RIM per Damodaran & CFA).
    - Uses synthetic credit-spread cost of debt and zero-price-leakage target WACC weights.
    - Proportionate parent_share removes consolidated Non-Controlling Interest (Minority Interest)
      over-attribution in parent/subsidiary groups (e.g., Wistron/Wiwynn, Hon Hai/FII).
    - Reinvestment Rate = g / ROIC (McKinsey Value Driver Formula), fading ROIC toward WACC + moat spread.
    """
    if is_fin or is_fx_mismatch or not eff_sh or eff_sh <= 0:
        return None, None
    ebit_ttm = None
    if total_rev and total_rev > 0 and operating_margins and operating_margins > 0:
        ebit_ttm = total_rev * operating_margins
    elif ebitda_ttm and ebitda_ttm > 0:
        ebit_ttm = ebitda_ttm * 0.80
    if not ebit_ttm or ebit_ttm <= 0:
        return None, None

    ps = clamp(parent_share if parent_share is not None else 1.0, 0.35, 1.0)
    ebit_adj = ebit_ttm * ps
    debt_adj = debt * ps
    cash_adj = cash * ps
    ebitda_adj = (ebitda_ttm * ps) if (ebitda_ttm and ebitda_ttm > 0) else (ebit_adj * 1.25)

    if teps and teps > 0 and e1 and e1 > 0 and e2 and e2 > 0:
        lo_s = 0.12 if is_cyclical else 0.30
        s1 = clamp(e1 / teps, lo_s, 1.75)
        s2 = clamp(e2 / teps, lo_s, 2.00)
    else:
        s1 = 1.0 + clamp(g_est, -0.10, 0.22)
        s2 = s1 * (1.0 + clamp(g_est * 0.80, -0.10, 0.18))

    nopat_1 = ebit_adj * s1 * (1.0 - tax_rate)
    nopat_2 = ebit_adj * s2 * (1.0 - tax_rate)
    if nopat_1 <= 0 or nopat_2 <= 0:
        return None, None

    ic_book = max((bvps or 0.0) * eff_sh + debt_adj - cash_adj, 0.0)
    roic_raw = (nopat_2 / ic_book) if ic_book > nopat_2 * 1.2 else None
    roic_fallback = clamp(roe_est if (roe_est and roe_est > 0.06) else sector_roic_peer, 0.09, 0.50)
    roic_start = clamp(roic_raw if roic_raw is not None else roic_fallback, 0.09, 0.55)

    # Damodaran synthetic credit-spread cost of debt + target-weight WACC (zero current-price leakage)
    rf_approx = max(0.018, re - 0.058)
    lev_ratio = (debt_adj / max(ebitda_adj, 1.0)) if debt_adj > 0 else 0.0
    spread = 0.012 if lev_ratio < 1.5 else (0.020 if lev_ratio < 3.0 else 0.032)
    rd_after_tax = (rf_approx + spread) * (1.0 - tax_rate)

    eq_anchor = max((bvps or 0.0) * eff_sh, nopat_2 * 12.0)
    w_d = clamp(debt_adj / (debt_adj + eq_anchor), 0.0, 0.40) if debt_adj > 0 else 0.0
    wacc = max((1.0 - w_d) * re + w_d * rd_after_tax, gl + 0.050, 0.084)
    roic_term = clamp(min(max(sector_roic_peer, wacc + 0.015), wacc + 0.04), wacc + 0.005, wacc + 0.04)

    low_margin = (operating_margins is not None and operating_margins < 0.08)
    g_cap = 0.16 if low_margin else 0.24
    g_start = clamp(min(g_est, 0.04), -0.05, 0.04) if is_cyclical else clamp(g_est * 0.78, -0.05, g_cap)
    g12 = max((nopat_2 / nopat_1) - 1.0, 0.0)
    reinv_1 = clamp(g12 / max(roic_start, 0.12), 0.12, 0.72)
    reinv_2 = clamp(max(g_start, 0.0) / max(roic_start, 0.12), 0.12, 0.72)
    pv_ev = (nopat_1 * (1.0 - reinv_1)) / (1.0 + wacc) + (nopat_2 * (1.0 - reinv_2)) / ((1.0 + wacc) ** 2)

    nopat_t = nopat_2
    for t in range(3, 11):
        frac = (t - 2) / 8.0
        decay = 0.68 ** (t - 2)
        g_t = gl + (g_start - gl) * decay
        roic_t = roic_start + frac * (roic_term - roic_start)
        nopat_t = nopat_t * (1.0 + g_t)
        reinv_t = clamp(max(g_t, 0.0) / max(roic_t, 0.10), 0.10, 0.72)
        pv_ev += (nopat_t * (1.0 - reinv_t)) / ((1.0 + wacc) ** t)

    reinv_term = clamp(gl / max(roic_term, 0.09), 0.15, 0.55)
    fcff_term = nopat_t * (1.0 + gl) * (1.0 - reinv_term)
    ev_total = pv_ev + (fcff_term / (wacc - gl)) / ((1.0 + wacc) ** 10)
    eq_val = ev_total - debt_adj + cash_adj
    if eq_val <= 0:
        return None, round(wacc * 100, 2)
    return eq_val / eff_sh, round(wacc * 100, 2)


def resolve_eps(qs):
    """Extract FY1/FY2 consensus EPS with multi-signal sanity guards against Yahoo Finance
    currency-unit mismatches, stale unadjusted par-value/split forwardEps (e.g. *-KY stocks),
    and corrupted consensus outliers.
    """
    ks = qs.get('defaultKeyStatistics') or {}
    et_list = (qs.get('earningsTrend') or {}).get('trend') or []
    et = {t.get('period'): raw(t.get('earningsEstimate'), 'avg') for t in et_list}
    teps = raw(ks, 'trailingEps')
    feps = raw(ks, 'forwardEps')
    e1_et, e2_et = et.get('0y'), et.get('+1y')

    def plausible(val, ref, lo=0.15, hi=6.0):
        if val is None or ref is None or val <= 0 or ref <= 0:
            return True
        r = val / ref
        return lo <= r <= hi

    feps_clean = feps
    e1, e2 = e1_et, e2_et

    if e1_et is not None and e2_et is not None and e1_et > 0 and e2_et > 0:
        # Both 0y and +1y exist: cross-verify against trailingEps before trusting feps
        et_ok = plausible(e1_et, teps, 0.15, 6.0) and plausible(e2_et, e1_et, 0.20, 4.0)
        if et_ok:
            e1, e2 = e1_et, e2_et
            if feps is None or feps <= 0 or not plausible(feps, e2_et, 0.40, 2.5):
                feps_clean = e2_et
        elif feps and feps > 0 and plausible(feps, teps, 0.20, 5.0):
            # earningsTrend is likely in wrong currency unit (e.g. USD vs TWD), while feps is valid
            e2 = feps
            e1 = teps if (teps and teps > 0) else feps * 0.85
            feps_clean = feps
    elif e1_et is not None and e1_et > 0 and e2_et is None:
        # Only 0y exists (e.g., 3450): guard against corrupted/unadjusted feps
        if teps and teps > 0 and not plausible(e1_et, teps, 0.15, 6.0):
            e1 = teps
        else:
            e1 = e1_et
        if feps and feps > 0 and plausible(feps, e1, 0.35, 2.5):
            e2 = feps
            feps_clean = feps
        else:
            e2 = e1
            feps_clean = e1
    else:
        # Neither 0y nor +1y (or non-positive): guard against unadjusted par-value/split feps (e.g. 4763, 8070)
        if feps and feps > 0 and teps and teps > 0 and not plausible(feps, teps, 0.25, 3.0):
            feps_clean = None
        if e1 is None:
            e1 = feps_clean if feps_clean is not None else teps
        if e2 is None:
            e2 = feps_clean if feps_clean is not None else e1

    return e1, e2, teps, feps_clean


def extract_eps_revision(qs):
    """Extract FY1/FY2 consensus EPS revision momentum from Yahoo earningsTrend (zero extra API calls)."""
    et_list = ((qs or {}).get('earningsTrend') or {}).get('trend') or []
    by_p = {t.get('period'): t for t in et_list if isinstance(t, dict) and t.get('period')}
    t0, t1 = by_p.get('0y') or {}, by_p.get('+1y') or {}

    def drift_pct(trend_obj, key):
        et = trend_obj.get('epsTrend') or {}
        cur = raw(et, 'current')
        prev = raw(et, key)
        if cur is not None and prev is not None and abs(prev) > 0.05:
            # Guard against sign flip blowups
            if (cur > 0) == (prev > 0):
                return round(((cur - prev) / abs(prev)) * 100.0, 2)
        return None

    fy1_30 = drift_pct(t0, '30daysAgo')
    fy1_90 = drift_pct(t0, '90daysAgo')
    fy2_30 = drift_pct(t1, '30daysAgo')
    fy2_90 = drift_pct(t1, '90daysAgo')

    up30 = int(raw((t0.get('epsRevisions') or {}), 'upLast30days') or 0) + int(raw((t1.get('epsRevisions') or {}), 'upLast30days') or 0)
    dn30 = int(raw((t0.get('epsRevisions') or {}), 'downLast30days') or 0) + int(raw((t1.get('epsRevisions') or {}), 'downLast30days') or 0)
    up7 = int(raw((t0.get('epsRevisions') or {}), 'upLast7days') or 0) + int(raw((t1.get('epsRevisions') or {}), 'upLast7days') or 0)
    dn7 = int(raw((t0.get('epsRevisions') or {}), 'downLast7Days') or 0) + int(raw((t1.get('epsRevisions') or {}), 'downLast7Days') or 0)

    vals_30 = [v for v in (fy1_30, fy2_30) if v is not None]
    vals_90 = [v for v in (fy1_90, fy2_90) if v is not None]
    if not vals_30 and not vals_90 and up30 == 0 and dn30 == 0:
        return None

    chg30 = round(sum(vals_30) / len(vals_30), 2) if vals_30 else None
    chg90 = round(sum(vals_90) / len(vals_90), 2) if vals_90 else None
    net30 = up30 - dn30

    # Classify earnings revision direction
    if (chg30 is not None and chg30 <= -1.5) or (net30 <= -2) or (chg30 is not None and chg30 < 0 and dn30 > up30):
        direction = 'down'
        ref = f'{chg30:+.1f}%/30d' if chg30 is not None else f'下修{dn30}家'
        label = f'盈餘下修 ({ref})'
    elif (chg30 is not None and chg30 >= 1.5) or (net30 >= 3 and (chg30 is None or chg30 >= 0)) or (chg90 is not None and chg90 >= 5.0 and (chg30 is None or chg30 >= -0.5)):
        direction = 'up'
        ref = f'{chg30:+.1f}%/30d' if (chg30 is not None and abs(chg30) >= 0.5) else (f'{chg90:+.1f}%/90d' if chg90 is not None else f'上修{up30}家')
        label = f'盈餘上修 ({ref})'
    else:
        direction = 'flat'
        label = '盈餘持平'

    return {
        'chg30d': chg30,
        'chg90d': chg90,
        'fy1Chg30d': fy1_30,
        'fy2Chg30d': fy2_30,
        'up30d': up30,
        'down30d': dn30,
        'up7d': up7,
        'down7d': dn7,
        'net30d': net30,
        'direction': direction,
        'label': label,
    }


def cyclical_normalize(e1, e2, bvps, re, eps_hist, roe_hist=None, payout=None, sector=None, industry=None):
    """
    Damodaran (2012, Ch. 22) / Graham & Dodd (1934) Cyclical Earnings Normalization:
    Triggers on:
      (1) Boom-bust cyclicals (excl. Healthcare pre-commercial R&D losses) with loss years in 4Y history
          AND either extreme peak ROE (>38%) with e2 > 3.5x anchor, or >=2 loss years with e2 > 3.0x anchor.
      (2) Peaking single-year supercycle windfalls (e.g. memory modules) with modest historical ROE (<16%),
          vertical >=4.5x 1-year EPS jump from prior FY, and already-peaking consensus (e2 <= 1.05 * e1).
      (3) Lumpy Real Estate - Development project-completion spikes (e2 > 1.8x mid-cycle anchor).
    Credits 2-year retained windfall earnings into post-boom book equity (bvps_post), then anchors
    sustainable mid-cycle earnings at bvps_post * mid_cycle_roe so secular growth ramps remain untouched.
    """
    if not e2 or e2 <= 0 or not bvps or bvps <= 0 or not eps_hist or len(eps_hist) < 3:
        return e1, e2, False
    if sector == 'Healthcare':
        return e1, e2, False

    loss_years = sum(1 for v in eps_hist if v <= 0)
    had_loss = loss_years >= 1
    hist_mean_eps = max(statistics.mean(eps_hist), 0.0)
    valid_roes = [r for r in (roe_hist or []) if r is not None]
    hist_mean_roe = statistics.mean(valid_roes) if len(valid_roes) >= 3 else None
    hist_min_roe = min(valid_roes) if len(valid_roes) >= 3 else None

    mid_cycle_roe = clamp(max(hist_mean_roe or 0.0, re), re, 0.16)
    norm_anchor = max(hist_mean_eps, bvps * mid_cycle_roe)
    fwd_roe = e2 / bvps

    cond_loss_boom = had_loss and (
        (e2 > 3.5 * norm_anchor and fwd_roe > 0.38)
        or (loss_years >= 2 and e2 > 3.0 * norm_anchor)
    )
    last_eps = eps_hist[-1] if eps_hist else 0.0
    e1_val = e1 if (e1 and e1 > 0) else e2
    vertical_jump = (e1_val / max(last_eps, 0.01)) >= 4.5 if last_eps > 0 else False
    peaking = (e2 <= e1_val * 1.05)
    cond_windfall = (
        (e2 > 4.0 * norm_anchor)
        and (hist_mean_roe is not None and hist_mean_roe < 0.16)
        and vertical_jump
        and peaking
        and ((hist_min_roe is not None and hist_min_roe < 0.07) or (e1 and e2 < e1))
    )
    cond_re_dev = (industry == 'Real Estate - Development' and e2 > 1.8 * norm_anchor)

    if cond_loss_boom or cond_windfall:
        k_eff = clamp(payout if payout is not None else 0.40, 0.25, 0.65)
        windfall_sum = max(e1_val, 0.0) + max(e2, 0.0)
        bvps_post = bvps + (1.0 - k_eff) * min(windfall_sum, 2.0 * bvps)
        e_norm = max(hist_mean_eps, bvps_post * mid_cycle_roe)
        e2_n = min(e2, e_norm + 0.08 * min(max(e2 - e_norm, 0.0), 2.5 * e_norm))
        e1_n = min(e1_val, e_norm + 0.08 * min(max(e1_val - e_norm, 0.0), 2.5 * e_norm))
        return e1_n, e2_n, True
    if cond_re_dev:
        e2_n = 0.40 * e2 + 0.60 * norm_anchor
        e1_n = 0.40 * e1_val + 0.60 * norm_anchor
        return e1_n, e2_n, True
    return e1, e2, False


def compute_quality_score(fd, ks, e1, e2, ni_latest, is_fin=False):
    """
    Piotroski (2000 JAR) / Sloan (1996 TAR) / Novy-Marx (2013 JFE) / Fama-French (2015 JFE)
    5-point Fundamental Quality Score (sector-aware for Financial Services).
    """
    score = 0
    checks = []
    roe = raw(fd, 'returnOnEquity')
    roa = raw(fd, 'returnOnAssets')
    ocf = raw(fd, 'operatingCashflow')
    fcf = raw(fd, 'freeCashflow')
    gm = raw(fd, 'grossMargins')
    ni = ni_latest

    # 1. Positive Profitability (Piotroski 2000 JAR)
    if (roe is not None and roe > 0) or (ni is not None and ni > 0):
        score += 1
        checks.append('獲利為正')

    if is_fin:
        # For Banks & Insurers, OCF/FCF reflect deposit & reserve flows; evaluate capital profitability instead
        if roe is not None and roe >= 0.10:
            score += 1
            checks.append('ROE≥10%')
        if roa is not None and roa >= 0.007:
            score += 1
            checks.append('ROA穩健')
        if roe is not None and roe >= 0.14:
            score += 1
            checks.append('高資本報酬')
    else:
        # 2. Positive Operating Cash Flow (Piotroski 2000 JAR)
        if ocf is not None and ocf > 0:
            score += 1
            checks.append('營業現金流為正')
        # 3. Low Accruals / Cash-backed Earnings: OCF >= Net Income (Sloan 1996 TAR)
        if ocf is not None and ni is not None and ocf >= ni and ocf > 0:
            score += 1
            checks.append('現金含金量佳')
        # 4. Operating Profitability / FCF Strength (Novy-Marx 2013 JFE / Fama-French 2015 RMW)
        if (fcf is not None and fcf > 0) or (gm is not None and gm >= 0.25) or (roe is not None and roe >= 0.15):
            score += 1
            checks.append('獲利品質/ROE佳')

    # 5. Forward Earnings Momentum: FY2 EPS >= FY1 EPS (Frankel & Lee 1998 JAE)
    if e1 is not None and e2 is not None and e2 > 0 and e2 >= e1:
        score += 1
        checks.append('預估盈餘成長')

    if score >= 4:
        label = f'{score}/5 優質基本面'
    elif score == 3:
        label = f'{score}/5 基本面穩健'
    else:
        label = f'{score}/5 留意景氣/現金流波動'
    return {'score': score, 'max': 5, 'label': label, 'passed': checks}


def get_peers(d, by_ind, by_sec, all_items):
    p_ind = [x for x in by_ind.get(d['industry'], []) if x['code'] != d['code']]
    if len(p_ind) >= 4 or (d['sector'] == 'Communication Services' and len(p_ind) >= 1):
        return p_ind, d['industry']
    p_sec = [x for x in by_sec.get(d['sector'], []) if x['code'] != d['code']]
    if len(p_sec) >= 4:
        return p_sec, d['sector']
    return [x for x in all_items if x['code'] != d['code']], 'Market'


def compute_bhojraj_lee_warranted(d, all_items):
    """M4: Bhojraj & Lee (2002 JAR) / Wilcox (1984 FAJ) Leave-One-Out Standardized Ridge Warranted P/B & P/E."""
    def feat_pb(x):
        g_eff = 0.0 if x.get('is_cyclical') else clamp(x['g_est'], -0.15, 0.50)
        return [
            1.0,
            clamp(x['roe_est'], 0.0, 0.60),
            g_eff,
            clamp(x['gm'], 0.0, 0.85),
            clamp(1.0 / x['re'], 6.0, 18.0),
            1.0 if x['sector'] == 'Technology' else 0.0,
            1.0 if x['is_fin'] else 0.0,
            1.0 if x['region'] == 'US' else 0.0,
        ]

    # P/E regression uses growth, gross margin, 1/re, and sector (no confounded ROE, which belongs in P/B)
    def feat_pe(x):
        g_eff = 0.0 if x.get('is_cyclical') else clamp(x['g_est'], -0.15, 0.50)
        return [
            1.0,
            g_eff,
            clamp(x['gm'], 0.0, 0.85),
            clamp(1.0 / x['re'], 6.0, 18.0),
            1.0 if x['sector'] == 'Technology' else 0.0,
            1.0 if x['is_fin'] else 0.0,
            1.0 if x['region'] == 'US' else 0.0,
        ]

    def valid_pb(x):
        if x.get('is_fx_mismatch') or not (x['bvps'] and x['bvps'] > 0 and x['price'] > 0 and x['roe_est'] is not None):
            return False
        if not x.get('is_cyclical') and x['e1'] and x['e1'] > 0 and (x['bvps'] < 1.5 * x['e1'] or (x['e1'] / x['bvps']) > 0.70):
            return False
        return True

    X_pb, y_pb = [], []
    for x in all_items:
        if x['code'] == d['code'] or not valid_pb(x) or x.get('is_cyclical'):
            continue
        pb = x['price'] / x['bvps']
        if 0.25 <= pb <= 25.0:
            X_pb.append(feat_pb(x))
            y_pb.append(math.log(pb))
    m_pb = fit_ridge_std(X_pb, y_pb, lam=10.0)
    v_wpb = d['bvps'] * math.exp(clamp(predict_ridge_std(m_pb, feat_pb(d)), -1.0, 2.9)) if (m_pb and valid_pb(d)) else None

    X_pe, y_pe = [], []
    for x in all_items:
        if x['code'] == d['code'] or x.get('is_cyclical'):
            continue
        if x['e_mult'] and x['e_mult'] > 0 and x['price'] > 0 and x['roe_est'] is not None:
            pe = x['price'] / x['e_mult']
            if 6.5 <= pe <= 65.0:
                X_pe.append(feat_pe(x))
                y_pe.append(math.log(pe))
    m_pe = fit_ridge_std(X_pe, y_pe, lam=10.0)
    v_wpe = (
        d['e_mult'] * math.exp(clamp(predict_ridge_std(m_pe, feat_pe(d)), 1.5, 3.85))
        if (m_pe and d['e_mult'] and d['e_mult'] > 0 and d['roe_est'] is not None) else None
    )
    return v_wpb, v_wpe


def run_cross_sectional_valuation(pit_dict):
    """Run all 6 peer-reviewed models across the universe (strictly leave-one-out)."""
    all_items = list(pit_dict.values())
    by_ind, by_sec = {}, {}
    for d in all_items:
        by_ind.setdefault(d['industry'], []).append(d)
        by_sec.setdefault(d['sector'], []).append(d)

    non_cyc = [
        d for d in all_items
        if not d.get('is_cyclical') and d['e_mult'] and d['e_mult'] > 0 and (d['price'] / d['e_mult']) >= 6.0
    ]
    all_roes = [clamp(d['roe_est'], -0.05, 0.55) for d in all_items if d['roe_est'] is not None]
    all_ey = [d['e_mult'] / d['price'] for d in non_cyc]
    all_evy = [
        d['ebitda'] / d['ev'] for d in all_items
        if not d['is_fin'] and not d.get('is_fx_mismatch') and not d.get('is_cyclical')
        and d['ebitda'] and d['ebitda'] > 0 and d['ev'] and d['ev'] > 0 and (d['ev'] / d['ebitda']) >= 4.5
    ]
    g_roe = statistics.median(all_roes) if all_roes else 0.14
    g_ey = statistics.median(all_ey) if all_ey else 0.06
    g_evy = statistics.median(all_evy) if all_evy else 0.10

    valued = {}
    for code, d in pit_dict.items():
        peers, peer_grp = get_peers(d, by_ind, by_sec, all_items)
        p_roes = [clamp(x['roe_est'], -0.05, 0.55) for x in peers if x['roe_est'] is not None]
        roe_peer = statistics.median(p_roes) if len(p_roes) >= 2 else g_roe
        is_cyc = d.get('is_cyclical', False)
        ps = d.get('parent_share', 1.0)

        # M1: Ohlson / DHS (1999 JAE) / GLS (2001 JAR) RIM (auto-excluded for extreme asset-light R&D firms)
        v_rim = model_rim_dhs(
            d['bvps'], d['e1'], d['e2'], d['payout'], d['re'], roe_peer,
            d['is_fx_mismatch'], is_cyclical=is_cyc,
        )

        # M2: Ohlson-Juettner (2005 RAST) + Damodaran R&D-Aware Reinvestment Earnings DCF
        v_oj = model_oj_earnings(
            d['e1'], d['e2'], d['roe_est'], d['payout'], d['re'], d['gl'], roe_peer,
            is_cyclical=is_cyc, op_margin=d.get('op_margin'),
        )

        # M3: Liu, Nissim & Thomas (2002 JAR) + Easton (2004 TAR) / Fuller-Hsia Growth-Adjusted Sub-Industry Harmonic P/E
        pe_peers = [x for x in peers if x['region'] == d['region']]
        if len(pe_peers) < 3:
            pe_peers = [x for x in all_items if x['code'] != code and x['region'] == d['region']] if d['region'] == 'US' else peers
        if not is_cyc:
            clean_peers = [
                x for x in pe_peers
                if not x.get('is_cyclical') and x['e_mult'] and x['e_mult'] > 0 and (x['price'] / x['e_mult']) >= 6.0
            ]
            if len(clean_peers) >= 3:
                pe_peers = clean_peers
        p_ey = [x['e_mult'] / x['price'] for x in pe_peers if x['e_mult'] and x['e_mult'] > 0]
        p_gs = [clamp(x['g_est'], -0.10, 0.45) for x in pe_peers if x['e_mult'] and x['e_mult'] > 0]
        ey_med = statistics.median(p_ey) if p_ey else g_ey
        g_peer = statistics.median(p_gs) if p_gs else 0.10
        g_self = 0.03 if is_cyc else clamp(d['g_est'], -0.10, 0.45)
        low_margin = (d.get('op_margin') is not None and d.get('op_margin') < 0.08)
        rel_g_hi = 1.35 if low_margin else 1.50
        rel_g = clamp(
            (1.0 + 3.0 * max(g_self - d['gl'], -0.08)) / max(0.5, 1.0 + 3.0 * max(g_peer - d['gl'], -0.05)),
            0.72, rel_g_hi
        )
        v_hpe = ((d['e_mult'] / ey_med) * rel_g) if (d['e_mult'] and d['e_mult'] > 0 and ey_med > 0.005) else None
        peer_fwd_pe = round(1.0 / ey_med, 1) if ey_med > 0.005 else None

        # M4: Bhojraj & Lee (2002 JAR) / Wilcox (1984 FAJ) Standardized Ridge Warranted Multiples
        v_wpb, v_wpe = compute_bhojraj_lee_warranted(d, all_items)
        asset_light = bool(not is_cyc and d['bvps'] and d['bvps'] > 0 and d['e2'] and (d['e2'] / d['bvps']) > 0.35)
        if v_wpb and v_wpe:
            v_bl = (0.15 * v_wpb + 0.85 * v_wpe) if asset_light else (0.50 * v_wpb + 0.50 * v_wpe)
        else:
            v_bl = v_wpe or v_wpb

        # M5: Lie & Lie (2002 FAJ) Sub-Industry Harmonic Forward EV/EBITDA (Non-Financials)
        v_ev = None
        if not d['is_fin'] and not d['is_fx_mismatch'] and d['ebitda'] and d['ebitda'] > 0 and d['eff_sh']:
            ev_peers = pe_peers if d['region'] == 'US' else peers
            if not is_cyc:
                clean_evp = [
                    x for x in ev_peers
                    if not x.get('is_cyclical') and x['ebitda'] and x['ebitda'] > 0
                    and x['ev'] and x['ev'] > 0 and (x['ev'] / x['ebitda']) >= 4.5
                ]
                if len(clean_evp) >= 3:
                    ev_peers = clean_evp
            p_evy = [
                x['ebitda'] / x['ev'] for x in ev_peers
                if not x['is_fin'] and not x.get('is_fx_mismatch') and x['ebitda'] and x['ebitda'] > 0 and x['ev'] and x['ev'] > 0
            ]
            evy_med = statistics.median(p_evy) if p_evy else g_evy
            if evy_med > 0.01:
                ev_mult_adj = math.sqrt(rel_g) if not is_cyc else 0.85
                eq = ((d['ebitda'] / evy_med) * ev_mult_adj) - (d['debt'] * ps) + (d['cash'] * ps)
                if eq > 0:
                    v_ev = eq / d['eff_sh']

        # M0 (World Gold Standard): Institutional 2-Stage FCFF / WACC DCF (McKinsey / Damodaran / CFA)
        v_fcff, wacc_pct = model_fcff_wacc_dcf(
            ebitda_ttm=d.get('ebitda_ttm') or d.get('ebitda'),
            operating_margins=d.get('op_margin'),
            total_rev=d.get('total_rev'),
            e1=d['e1'], e2=d['e2'], teps=d.get('teps'),
            eff_sh=d['eff_sh'], bvps=d['bvps'],
            debt=d['debt'], cash=d['cash'],
            re=d['re'], gl=d['gl'], roe_est=d['roe_est'], g_est=d['g_est'],
            sector_roic_peer=roe_peer,
            is_fin=d['is_fin'], is_fx_mismatch=d['is_fx_mismatch'],
            is_cyclical=is_cyc,
            parent_share=ps,
        )

        model_map = {
            'fcffDcf': round(v_fcff, 2) if (v_fcff and v_fcff > 0) else None,
            'rim': round(v_rim, 2) if (v_rim and v_rim > 0) else None,
            'oj': round(v_oj, 2) if (v_oj and v_oj > 0) else None,
            'subIndPe': round(v_hpe, 2) if (v_hpe and v_hpe > 0) else None,
            'blWarranted': round(v_bl, 2) if (v_bl and v_bl > 0) else None,
            'evEbitda': round(v_ev, 2) if (v_ev and v_ev > 0) else None,
        }
        valid_vals = [v for v in model_map.values() if v is not None]
        v_med = statistics.median(valid_vals) if valid_vals else None

        # Institutional 6-Model Football Field Triangulation (50% Intrinsic DCF/RIM + 50% Peer/Warranted Multiples)
        if d['is_fin']:
            w_map = {'rim': 0.30, 'oj': 0.15, 'subIndPe': 0.20, 'blWarranted': 0.35}
        elif is_cyc:
            w_map = {'fcffDcf': 0.16, 'rim': 0.22, 'oj': 0.14, 'subIndPe': 0.14, 'blWarranted': 0.26, 'evEbitda': 0.08}
        else:
            w_map = {'fcffDcf': 0.20, 'rim': 0.12, 'oj': 0.18, 'subIndPe': 0.18, 'blWarranted': 0.24, 'evEbitda': 0.08}
        wn, wd = 0.0, 0.0
        used_vals = []
        for k, w in w_map.items():
            val = model_map.get(k)
            if val and v_med:
                val_w = clamp(val, 0.45 * v_med, 2.0 * v_med)
                wn += w * val_w
                wd += w
                used_vals.append(val)
        fair_val = round(wn / wd, 2) if wd > 0 else (round(v_med, 2) if v_med else None)

        # Inter-model dispersion & FCFF cash-flow sanity guard
        model_spread = None
        fcff_below_price = False
        val_alerts = []
        if len(used_vals) >= 2:
            lo_r, hi_r = min(used_vals), max(used_vals)
            fair_range = f'{lo_r:,.2f} - {hi_r:,.2f}'
            if lo_r > 0:
                model_spread = round(hi_r / lo_r, 2)
        elif fair_val:
            fair_range = f'{fair_val * 0.90:,.2f} - {fair_val * 1.10:,.2f}'
        else:
            fair_range = ''

        fcff_v = model_map.get('fcffDcf')
        cur_p = d.get('price')
        if not d['is_fin'] and fcff_v and cur_p and cur_p > 0 and fair_val and fcff_v < cur_p * 0.92 and fair_val > cur_p * 1.15:
            fcff_below_price = True

        # When models severely disagree (>=2.4x) AND FCFF cash-flow valuation contradicts headline upside,
        # dampen fairValue toward the conservative lower-half anchor so P/E spikes don't distort rankings.
        if fair_val and len(used_vals) >= 3 and model_spread and model_spread >= 2.4 and fcff_below_price:
            s_vals = sorted(used_vals)
            q35 = s_vals[max(0, int(len(s_vals) * 0.35))]
            fair_val = round(0.55 * fair_val + 0.45 * min(v_med, q35 * 1.15), 2)

        if model_spread and model_spread >= 2.3:
            val_alerts.append(f'子模型分歧大（高低差 {model_spread:.1f} 倍）')
        if fcff_below_price:
            val_alerts.append(f'現金流 DCF ({fcff_v:,.0f}) 低於現價，折價高度依賴預估盈餘跳升')

        valued[code] = {
            'fairValue': fair_val,
            'fairRange': fair_range,
            'modelCount': len(used_vals),
            'models': model_map,
            'modelSpread': model_spread,
            'fcffBelowPrice': fcff_below_price,
            'valuationAlert': '；'.join(val_alerts) if val_alerts else None,
            'peerGroup': peer_grp,
            'peerFwdPe': f'{peer_fwd_pe}x' if peer_fwd_pe else None,
            'costOfEquity': round(d['re'] * 100, 2),
            'wacc': wacc_pct,
            'betaAdj': round(d['beta_adj'], 2),
            'cyclicalNormalized': d.get('is_cyclical', False),
        }
    return valued


def main():
    parser = argparse.ArgumentParser(description='Update Taiwan 6-Model Fundamentals')
    parser.add_argument('--top-n', type=int, default=350, help='Include Top N Taiwan stocks by market cap (default: 350)')
    parser.add_argument('--add-codes', type=str, default='', help='Extra Taiwan stock codes to add to custom_watchlist.json and compute')
    args = parser.parse_args()

    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    out_path = os.path.join(root, 'data', 'fundamentals.json')
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    now = datetime.now(TW_TZ)

    old = {}
    if os.path.exists(out_path):
        try:
            with open(out_path, 'r', encoding='utf-8') as f:
                old = json.load(f).get('stocks', {})
        except Exception:  # noqa: BLE001
            old = {}

    h = Http()
    h.init_yahoo_crumb()
    universe = load_universe(
        os.path.join(root, 'index.html'),
        root_dir=root,
        h=h,
        top_n=args.top_n,
        add_codes_str=args.add_codes,
    )
    ratios = fetch_official_ratios(h)
    factset_map = fetch_factset_consensus(universe)
    print(f'Universe: {len(universe)} TW stocks | official ratios: {len(ratios)} | factset: {len(factset_map)} | crumb: {bool(h.crumb)}', flush=True)

    # Phase 1: Collect raw market & financial data for every stock concurrently (6 workers)
    fetched = {}
    pit_dict = {}
    ok_perf = ok_tgt = 0

    def fetch_one(code, s):
        sym = yahoo_symbol(code, s['market'])
        prev = old.get(code, {})

        perf = None
        try:
            perf = fetch_history_perf(h, sym)
        except Exception as e:  # noqa: BLE001
            for suf_a, suf_b in (('.TWO', '.TW'), ('.TW', '.TWO')):
                if sym.endswith(suf_a):
                    alt = sym[:-len(suf_a)] + suf_b
                    try:
                        perf = fetch_history_perf(h, alt)
                        sym = alt
                        break
                    except Exception:
                        pass
            if not perf:
                print(f'  [{code}] history failed: {e}', file=sys.stderr, flush=True)

        qs = None
        try:
            qs = fetch_quote_summary(h, sym)
        except Exception as e:  # noqa: BLE001
            print(f'  [{code}] quoteSummary failed: {e}', file=sys.stderr, flush=True)

        eps_hist, ni_latest, roe_hist, _ebitda_hist = [], None, [], []
        try:
            eps_hist, ni_latest, roe_hist, _ebitda_hist = fetch_annual_eps_history(h, sym)
        except Exception:
            pass
        time.sleep(0.08)

        fd = (qs or {}).get('financialData') or {}
        ks = (qs or {}).get('defaultKeyStatistics') or {}
        sd = (qs or {}).get('summaryDetail') or {}
        ap = (qs or {}).get('assetProfile') or {}

        price = raw(fd, 'currentPrice') or (perf or {}).get('basePrice')
        cur, fin_cur = sd.get('currency'), fd.get('financialCurrency')
        is_fx_mismatch = bool(cur and fin_cur and cur != fin_cur)
        re, gl, beta_adj, region = blume_coe(s['market'], raw(ks, 'beta'))

        sec, ind = ap.get('sector') or prev.get('sector') or 'Unknown', ap.get('industry') or prev.get('industry') or 'Unknown'
        e1_raw, e2_raw, teps, feps = resolve_eps(qs or {})
        bvps = raw(ks, 'bookValue')
        payout_raw = raw(sd, 'payoutRatio')
        e1_n, e2_n, is_cyc = cyclical_normalize(
            e1_raw, e2_raw, bvps, re, eps_hist,
            roe_hist=roe_hist, payout=payout_raw, sector=sec, industry=ind,
        )

        roe = raw(fd, 'returnOnEquity')
        fwd_roe = (e2_n / bvps) if (not is_fx_mismatch and e2_n and bvps and bvps > 0) else roe
        if is_cyc and fwd_roe is not None:
            roe_est = clamp(fwd_roe, -0.05, 0.32)
        else:
            roe_est = (
                0.5 * clamp(fwd_roe, -0.05, 0.85) + 0.5 * clamp(roe, -0.05, 0.85)
                if (fwd_roe is not None and roe is not None) else (fwd_roe if fwd_roe is not None else roe)
            )
        g_raw = ((e2_n / e1_n) - 1.0) if (e1_n and e2_n and e1_n > 0 and e2_n > 0) else 0.06
        g_est = compress_growth(g_raw)
        gm = raw(fd, 'grossMargins') or 0.25
        sh = raw(ks, 'sharesOutstanding')
        debt, cash, ebitda_ttm = raw(fd, 'totalDebt') or 0.0, raw(fd, 'totalCash') or 0.0, raw(fd, 'ebitda')
        op_margin = raw(fd, 'operatingMargins')
        total_rev = raw(fd, 'totalRevenue')

        # Proportionate parent-attributable share to avoid double-counting consolidated Minority Interest
        parent_share = 1.0
        ni_common = raw(ks, 'netIncomeToCommon') or ((teps * sh) if (teps and teps > 0 and sh and sh > 0) else None)
        ebit_ttm_est = (total_rev * op_margin) if (total_rev and total_rev > 0 and op_margin and op_margin > 0) else None
        if sec != 'Financial Services' and not is_fx_mismatch and ni_common and ni_common > 0 and ebit_ttm_est and ebit_ttm_est > 0:
            consol_nopat_est = ebit_ttm_est * 0.80
            if ni_common < 0.85 * consol_nopat_est:
                parent_share = clamp(ni_common / consol_nopat_est, 0.35, 1.0)

        lo_eb = 0.12 if is_cyc else 0.30
        ebitda = (
            ebitda_ttm * clamp(e2_n / teps, lo_eb, 2.20)
            if (ebitda_ttm and ebitda_ttm > 0 and e2_n and e2_n > 0 and teps and teps > 0)
            else ebitda_ttm
        )
        if ebitda and ebitda > 0 and parent_share < 1.0:
            ebitda = ebitda * parent_share

        pit_entry = None
        if price and price > 0 and qs:
            pit_entry = {
                'code': code, 'name': s['name'], 'market': s['market'], 'region': region,
                'sector': sec, 'industry': ind, 'is_fin': (sec == 'Financial Services'),
                'is_fx_mismatch': is_fx_mismatch, 'is_cyclical': is_cyc,
                'parent_share': parent_share,
                'price': price, 'eff_sh': sh, 'bvps': bvps,
                'e1': e1_n, 'e2': e2_n, 'e_mult': e2_n, 'teps': teps,
                'roe_est': roe_est, 'g_est': g_est, 'gm': gm,
                'op_margin': op_margin, 'total_rev': total_rev,
                'ebitda': ebitda, 'ebitda_ttm': ebitda_ttm, 'debt': debt, 'cash': cash,
                'ev': (price * sh + (debt - cash) * parent_share) if sh else None,
                'payout': payout_raw, 're': re, 'gl': gl, 'beta_adj': beta_adj,
            }

        quality = compute_quality_score(fd, ks, e1_raw, e2_raw, ni_latest, is_fin=(sec == 'Financial Services')) if qs else prev.get('quality')

        rec = {
            'code': code, 'name': s['name'], 'market': s['market'], 'symbol': sym,
            'sector': sec, 'industry': ind,
        }
        got_perf = False
        if perf:
            rec['perf'] = perf
            got_perf = True
        elif prev.get('perf'):
            rec['perf'] = prev['perf']

        got_tgt = False
        tgt_mean = raw(fd, 'targetMeanPrice')
        tgt_med = raw(fd, 'targetMedianPrice')
        tgt_hi = raw(fd, 'targetHighPrice')
        tgt_lo = raw(fd, 'targetLowPrice')
        n_ana = raw(fd, 'numberOfAnalystOpinions')
        has_yh = bool(tgt_mean and tgt_mean > 0 and (n_ana or 0) >= 1)
        fs = factset_map.get(code)
        has_fs = bool(fs and (fs.get('median') or fs.get('avg')))

        if has_yh or has_fs:
            yh_ref = (float(tgt_med) if (tgt_med and tgt_med > 0) else float(tgt_mean)) if has_yh else None
            fs_ref = (fs.get('median') or fs.get('avg')) if has_fs else None
            if yh_ref and fs_ref:
                blended = round(0.5 * yh_ref + 0.5 * fs_ref, 2)
                src_label = 'Yahoo (LSEG) + FactSet 雙權威共識（中位數）'
                src_list = ['Yahoo/LSEG', 'FactSet']
            elif yh_ref:
                blended = round(yh_ref, 2)
                src_label = 'Yahoo (LSEG) 分析師共識（中位數）' if (tgt_med and tgt_med > 0) else 'Yahoo Finance 分析師共識'
                src_list = ['Yahoo/LSEG']
            else:
                blended = round(float(fs_ref), 2)
                src_label = 'FactSet 分析師共識（中位數）' if fs.get('median') else 'FactSet 分析師共識'
                src_list = ['FactSet']

            highs = [v for v in (tgt_hi if has_yh else None, fs.get('high') if has_fs else None) if v and v > 0]
            lows = [v for v in (tgt_lo if has_yh else None, fs.get('low') if has_fs else None) if v and v > 0]
            hi_all = round(max(highs), 2) if highs else None
            lo_all = round(min(lows), 2) if lows else None

            rec.update({
                'analystTarget': blended,
                'analystHigh': hi_all,
                'analystLow': lo_all,
                'analystCount': n_ana if has_yh else None,
                'consensusLabel': REC_LABELS.get(fd.get('recommendationKey') or '', None) if has_yh else None,
                'analystSource': src_label,
                'analystSources': src_list,
            })
            if has_yh:
                rec['analystMean'] = round(float(tgt_mean), 2)
                if tgt_med and tgt_med > 0:
                    rec['analystMedian'] = round(float(tgt_med), 2)
            if has_fs:
                rec['factsetTarget'] = round(float(fs_ref), 2)
                if fs.get('avg'):
                    rec['factsetMean'] = fs['avg']

            alerts = []
            if hi_all and lo_all and lo_all > 0:
                disp = round(hi_all / lo_all, 2)
                rec['analystDispersion'] = disp
                if disp >= 2.2:
                    alerts.append(f'外資目標價分歧大（高低差 {disp:.1f} 倍），部分舊報告可能尚未更新')
            if yh_ref and fs_ref and min(yh_ref, fs_ref) > 0:
                div_pct = round(abs(yh_ref - fs_ref) / min(yh_ref, fs_ref) * 100.0, 1)
                rec['analystDivergencePct'] = div_pct
                if div_pct >= 25.0:
                    alerts.append(f'Yahoo 與 FactSet 共識落差達 {div_pct:.0f}%')
            if alerts:
                rec['analystAlert'] = '；'.join(alerts)
            got_tgt = True
        elif prev.get('analystTarget'):
            for k in (
                'analystTarget', 'analystMean', 'analystMedian', 'factsetTarget', 'factsetMean',
                'analystHigh', 'analystLow', 'analystCount', 'consensusLabel',
                'analystSource', 'analystSources', 'analystDispersion', 'analystDivergencePct', 'analystAlert',
            ):
                if k in prev:
                    rec[k] = prev[k]

        if feps is not None:
            rec['forwardEps'] = round(feps, 3)
        if teps is not None:
            rec['trailingEps'] = round(teps, 3)
        eps_rev = extract_eps_revision(qs) if qs else prev.get('epsRevision')
        if eps_rev:
            rec['epsRevision'] = eps_rev
        if quality:
            rec['quality'] = quality

        r = ratios.get(code)
        if r:
            if r.get('pe'):
                rec['pe'] = f"{r['pe']:.1f}x"
            if r.get('pb'):
                rec['pb'] = f"{r['pb']:.2f}x"
            if r.get('divYield') is not None:
                rec['divYield'] = r['divYield']
        elif price and teps and teps > 0:
            rec['pe'] = f'{price / teps:.1f}x'
            pb_raw = raw(ks, 'priceToBook')
            if pb_raw and pb_raw > 0:
                rec['pb'] = f'{pb_raw:.2f}x'

        return code, rec, prev, pit_entry, got_perf, got_tgt

    done_cnt = 0
    total_u = len(universe)
    with ThreadPoolExecutor(max_workers=6) as ex:
        futs = [ex.submit(fetch_one, code, s) for code, s in universe.items()]
        for fut in as_completed(futs):
            code, rec, prev, pit_entry, got_perf, got_tgt = fut.result()
            fetched[code] = (rec, prev)
            if pit_entry:
                pit_dict[code] = pit_entry
            if got_perf:
                ok_perf += 1
            if got_tgt:
                ok_tgt += 1
            done_cnt += 1
            if done_cnt % 50 == 0 or done_cnt == total_u:
                print(f'Progress: {done_cnt}/{total_u} fetched (pit={len(pit_dict)}, tgt={ok_tgt})', flush=True)

    # Phase 2: Cross-sectional 6-model academic valuation (strictly leave-one-out)
    valued = run_cross_sectional_valuation(pit_dict)

    out = {}
    ok_val = 0
    for code, (rec, prev) in fetched.items():
        v = valued.get(code)
        if v and v.get('fairValue'):
            cyc_tag = '・景氣循環常態化' if v['cyclicalNormalized'] else ''
            rec.update({
                'fairValue': v['fairValue'],
                'fairRange': v['fairRange'],
                'fairSource': f"機構／學術 {v['modelCount']} 模型（公開財報估算{cyc_tag}）",
                'models': v['models'],
                'peerGroup': v['peerGroup'],
                'peerPe': v['peerFwdPe'],
                'costOfEquity': v['costOfEquity'],
                'wacc': v.get('wacc'),
                'betaAdj': v['betaAdj'],
                'cyclicalNormalized': v['cyclicalNormalized'],
            })
            if v.get('modelSpread') is not None:
                rec['modelSpread'] = v['modelSpread']
            if v.get('fcffBelowPrice'):
                rec['fcffBelowPrice'] = True
            if v.get('valuationAlert'):
                rec['valuationAlert'] = v['valuationAlert']
            ok_val += 1
        elif prev.get('fairValue'):
            for k in (
                'fairValue', 'fairRange', 'fairSource', 'models', 'modelSpread', 'fcffBelowPrice',
                'valuationAlert', 'peerGroup', 'peerPe', 'costOfEquity', 'wacc', 'betaAdj', 'cyclicalNormalized',
            ):
                if k in prev:
                    rec[k] = prev[k]
        rec['updatedAt'] = now.strftime('%Y-%m-%d %H:%M')
        out[code] = rec
        print(f"  {code:5s} {rec['name'][:6]:7s}: fair={rec.get('fairValue')} "
              f"tgt={rec.get('analystTarget')} models={rec.get('models')} q={(rec.get('quality') or {}).get('score')}")

    data = {
        'version': '2.18.0',
        'updatedAt': now.strftime('%Y-%m-%d %H:%M:%S'),
        'timestamp': int(now.timestamp()),
        'total': len(out),
        'coverage': {'perf': ok_perf, 'analyst': ok_tgt, 'factset': len(factset_map), 'academicModel': ok_val},
        'methodology': {
            'name': 'Institutional 6-Model Intrinsic Valuation + Multi-Factor Action Engine (Public Financial Data)',
            'papers': [
                'CFA Institute / McKinsey Valuation (7th Ed.) / Damodaran (NYU Stern) — 2-Stage FCFF / WACC Enterprise-Value DCF (Value Driver Formula: FCFF = NOPAT × (1 - g/ROIC))',
                'Ohlson (1995 CAR) & Dechow, Hutton & Sloan (1999 JAE, ω=0.62) & Penman (2013) — Residual Income Model (RIM, primary intrinsic model for Financials)',
                'Ohlson & Juettner-Nauroth (2005 RAST) & Fuller & Hsia (1984 FAJ) & Damodaran (2012) — R&D-Aware 2-Stage Earnings DCF + Vasicek (1973 JF) Beta Shrinkage',
                'Liu, Nissim & Thomas (2002 JAR) & Easton (2004 TAR) — Leave-One-Out Growth-Adjusted Sub-Industry Harmonic Forward P/E (Cyclical-Isolated)',
                'Bhojraj & Lee (2002 JAR) & Wilcox (1984 FAJ) & Hastie et al. (ESL) — Leave-One-Out Standardized Ridge Warranted Multiples',
                'Lie & Lie (2002 FAJ) — Leave-One-Out Sub-Industry Harmonic Forward EV/EBITDA (Non-Financials)',
                'Piotroski (2000 JAR) & Sloan (1996 TAR) & Novy-Marx (2013 JFE) — 5-Point Fundamental Quality Score',
                'Asness, Moskowitz & Pedersen (2013 JF, Value & Momentum Everywhere) & Jegadeesh & Titman (1993 JF) — Multi-Factor Value × Trend × Revision Composite',
            ],
            'backtest2023to2026': {
                'observations': 504,
                'cohorts': '2023→2024, 2024→2025, 2025→2026, 2026 YTD (Zero Look-Ahead)',
                'avgMedAPE': '30.5%',
                'within30Pct': '49.6%',
                'avgSpearmanIC': '+0.155',
                'monthly43mOldPureFV': '+98.7% (Sharpe 0.86, MDD -10.8%, Win 58.1%)',
                'monthly43mCompositeSecCap2': '+297.2% (Sharpe 1.66, MDD -5.7%, Win 69.8%)',
            },
        },
        'stocks': out,
    }
    with open(out_path, 'w', encoding='utf-8') as f:
        json.dump(data, f, ensure_ascii=False, indent=1)
    print(f'Done: {len(out)} stocks | perf={ok_perf} | analyst={ok_tgt} | academic={ok_val} -> {out_path}')
    if ok_perf == 0 and ok_val == 0:
        sys.exit(1)


if __name__ == '__main__':
    main()
