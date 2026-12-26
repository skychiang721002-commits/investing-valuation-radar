#!/usr/bin/env python3
"""
Reproducible Zero-Look-Ahead Out-of-Sample Empirical Backtest (2023-2026)
Directly imports and evaluates the exact production valuation engine in
`scripts/update_fundamentals.py` across:
  1. Annual 12M cohorts (4 cohorts, 2023-2026)
  2. Monthly (1M) & Quarterly (3M) rolling rebalance backtests comparing:
     - Universe Equal-Weight Benchmark
     - Pure Valuation Discount Top 10 (old leaderboard)
     - Value (Capped + Dispersion/FCFF Guard) + Trend Gate (Weekly KD + 20MA/60MA + RS) + Quality + Sector Cap

Usage:
  python3 scripts/backtest_valuation.py                 # runs both annual & rolling 1M/3M
  python3 scripts/backtest_valuation.py --refresh       # force fresh download from Yahoo Finance
  python3 scripts/backtest_valuation.py --mode monthly  # rolling 1M/3M multi-factor comparison only
"""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import math
import os
import statistics
import sys
import time
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import update_fundamentals as uf  # noqa: E402
import update_technicals as ut  # noqa: E402

CACHE_PATH = '/tmp/backtest_cache_v2.json'
ANNUAL_TYPES = (
    'annualNetIncome,annualBasicEPS,annualDilutedEPS,annualStockholdersEquity,'
    'annualFreeCashFlow,annualOperatingCashFlow,annualEBITDA,annualTotalDebt,'
    'annualCashAndCashEquivalents,annualOrdinarySharesNumber,annualCashDividendsPaid,'
    'annualTotalRevenue,annualGrossProfit,annualTotalAssets'
)
TW_TZ = timezone(timedelta(hours=8))


def fetch_historical_cache(root_dir):
    h = uf.Http()
    h.init_yahoo_crumb()
    universe = uf.load_universe(os.path.join(root_dir, 'index.html'))
    # Focus on TW stocks in core universe + benchmark 0050
    tw_items = [(c, info) for c, info in universe.items() if info.get('market') in ('TWSE', 'TPEX')]
    cache = {}

    def fetch_one(code, info):
        sym = uf.yahoo_symbol(code, info['market'])
        rec = {'code': code, 'name': info['name'], 'market': info['market'], 'symbol': sym}
        try:
            ch = h.get_json(f'https://query1.finance.yahoo.com/v8/finance/chart/{sym}?interval=1d&range=5y')
            res = ch['chart']['result'][0]
            ts = res.get('timestamp') or []
            q = (res['indicators'].get('quote') or [{}])[0]
            highs = q.get('high') or []
            lows = q.get('low') or []
            cls = q.get('close') or []
            vols = q.get('volume') or []
            adj = (res['indicators'].get('adjclose') or [{}])[0].get('adjclose') or [None] * len(ts)
            by_d = {}
            for t, hi, lo, c, v, a in zip(ts, highs, lows, cls, vols, adj):
                if c is None or c <= 0 or hi is None or lo is None:
                    continue
                d_str = datetime.fromtimestamp(t, TW_TZ).strftime('%Y-%m-%d')
                by_d[d_str] = [
                    t, d_str, round(float(hi), 3), round(float(lo), 3),
                    round(float(c), 3), round(float(a if (a and a > 0) else c), 3), int(v or 0),
                ]
            rec['daily'] = [by_d[k] for k in sorted(by_d.keys())]
        except Exception as e:  # noqa: BLE001
            rec['prices_err'] = str(e)

        try:
            fs = h.get_json(
                f'https://query1.finance.yahoo.com/ws/fundamentals-timeseries/v1/finance/timeseries/{sym}'
                f'?type={ANNUAL_TYPES}&period1=1577836800&period2=1900000000'
            )
            fin = {}
            for item in fs['timeseries']['result']:
                t = item['meta']['type'][0]
                fin[t] = {
                    x['asOfDate'][:4]: x['reportedValue']['raw']
                    for x in item.get(t, []) if x.get('reportedValue') and 'raw' in x['reportedValue']
                }
            rec['annual'] = fin
        except Exception as e:  # noqa: BLE001
            rec['annual_err'] = str(e)

        try:
            rec['qs'] = uf.fetch_quote_summary(h, sym)
        except Exception as e:  # noqa: BLE001
            rec['qs_err'] = str(e)
        return code, rec

    print(f'Fetching 5Y daily OHLC + fundamentals for {len(tw_items)} TW stocks...', flush=True)
    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = [ex.submit(fetch_one, c, info) for c, info in tw_items]
        done = 0
        for fut in as_completed(futs):
            c, rec = fut.result()
            cache[c] = rec
            done += 1
            if done % 30 == 0 or done == len(tw_items):
                print(f'  Fetched {done}/{len(tw_items)}...', flush=True)

    with open(CACHE_PATH, 'w', encoding='utf-8') as f:
        json.dump(cache, f, ensure_ascii=False)
    return cache


def daily_idx_at_date(daily, target_date_str):
    lo, hi, ans = 0, len(daily) - 1, -1
    while lo <= hi:
        mid = (lo + hi) // 2
        if daily[mid][1] <= target_date_str:
            ans = mid
            lo = mid + 1
        else:
            hi = mid - 1
    return ans


def spearman_corr(xs, ys):
    n = len(xs)
    if n < 5:
        return None

    def ranks(vals):
        order = sorted(range(n), key=lambda i: vals[i])
        r = [0.0] * n
        i = 0
        while i < n:
            j = i
            while j + 1 < n and vals[order[j + 1]] == vals[order[i]]:
                j += 1
            avg_r = (i + j) / 2.0 + 1.0
            for k in range(i, j + 1):
                r[order[k]] = avg_r
            i = j + 1
        return r

    rx, ry = ranks(xs), ranks(ys)
    mx, my = statistics.mean(rx), statistics.mean(ry)
    num = sum((a - mx) * (b - my) for a, b in zip(rx, ry))
    den = math.sqrt(sum((a - mx) ** 2 for a in rx) * sum((b - my) ** 2 for b in ry))
    return num / den if den > 0 else 0.0


def build_pit_snapshot(cache, fy, date_str):
    """Build zero-look-ahead point-in-time valuation & technical features on `date_str` using FY `fy`."""
    prev_fy = str(int(fy) - 1)
    pit = {}
    tech_map = {}

    for code, rec in cache.items():
        daily = rec.get('daily') or []
        idx = daily_idx_at_date(daily, date_str)
        if idx < 65:
            continue
        p0 = daily[idx][4]
        adj0 = daily[idx][5]
        if not p0 or p0 <= 0 or not adj0 or adj0 <= 0:
            continue

        # Technicals strictly up to `idx` (zero look-ahead)
        window = daily[max(0, idx - 250): idx + 1]
        closes = [r[4] for r in window]
        adjs = [r[5] for r in window]
        ma20 = statistics.mean(closes[-20:])
        ma60 = statistics.mean(closes[-60:])
        ma60_prev = statistics.mean(closes[-65:-5]) if len(closes) >= 65 else ma60
        ma60_slope = (ma60 / ma60_prev - 1.0) * 100.0 if ma60_prev > 0 else 0.0
        above_ma20 = p0 >= ma20
        above_ma60 = p0 >= ma60
        ret_1m = (adjs[-1] / adjs[-21] - 1.0) * 100.0 if len(adjs) >= 22 else 0.0
        ret_3m = (adjs[-1] / adjs[-63] - 1.0) * 100.0 if len(adjs) >= 64 else 0.0
        ret_6m = (adjs[-1] / adjs[-126] - 1.0) * 100.0 if len(adjs) >= 127 else ret_3m
        ret_6m_skip1m = (adjs[-21] / adjs[-126] - 1.0) * 100.0 if len(adjs) >= 127 else ret_3m
        hi_52w = max(closes)
        dd_52w = (p0 / hi_52w - 1.0) * 100.0 if hi_52w > 0 else 0.0

        # Daily & Weekly KD(9,3,3) strictly up to `idx`
        kd_rows = [(r[1], r[2], r[3], r[4], r[6]) for r in window]
        d_sig = ut.extract_kd_signals(kd_rows, period=9)
        w_rows = ut.resample_weekly(kd_rows)
        w_sig = ut.extract_kd_signals(w_rows, period=9) if len(w_rows) >= 15 else None

        tech_map[code] = {
            'idx': idx, 'price': p0, 'adj': adj0,
            'ma20': ma20, 'ma60': ma60, 'ma60_slope': ma60_slope,
            'above_ma20': above_ma20, 'above_ma60': above_ma60,
            'ret_1m': ret_1m, 'ret_3m': ret_3m, 'ret_6m': ret_6m, 'ret_6m_skip1m': ret_6m_skip1m,
            'dd_52w': dd_52w,
            'dk': d_sig['k'] if d_sig else 50.0,
            'dd': d_sig['d'] if d_sig else 50.0,
            'wk': w_sig['k'] if w_sig else 50.0,
            'wd': w_sig['d'] if w_sig else 50.0,
            'w_golden': bool(w_sig and w_sig.get('goldenCross')),
            'd_golden': bool(d_sig and d_sig.get('goldenCross')),
        }

        # Point-in-time Annual Fundamentals (FY `fy`, available by April of `fy+1`)
        ann = rec.get('annual') or {}
        ni = (ann.get('annualNetIncome') or {}).get(fy)
        eq = (ann.get('annualStockholdersEquity') or {}).get(fy)
        qs = rec.get('qs') or {}
        qs_sh = uf.raw(qs.get('defaultKeyStatistics'), 'sharesOutstanding')
        eps_rep = (ann.get('annualDilutedEPS') or {}).get(fy) or (ann.get('annualBasicEPS') or {}).get(fy)
        if ni is None or eq is None or eq <= 0 or not qs_sh:
            continue
        eff_sh = (ni / eps_rep) if (eps_rep and eps_rep != 0 and ni / eps_rep > 0) else qs_sh
        eps, bvps, roe = ni / eff_sh, eq / eff_sh, ni / eq
        eps_prev = (ann.get('annualDilutedEPS') or {}).get(prev_fy) or (ann.get('annualBasicEPS') or {}).get(prev_fy)
        rev, gp = (ann.get('annualTotalRevenue') or {}).get(fy), (ann.get('annualGrossProfit') or {}).get(fy)
        gm = (gp / rev) if (rev and gp and rev > 0) else 0.25
        ebitda = (ann.get('annualEBITDA') or {}).get(fy)
        ocf = (ann.get('annualOperatingCashFlow') or {}).get(fy)
        fcf = (ann.get('annualFreeCashFlow') or {}).get(fy)
        debt = (ann.get('annualTotalDebt') or {}).get(fy) or 0.0
        cash = (ann.get('annualCashAndCashEquivalents') or {}).get(fy) or 0.0
        div_paid = (ann.get('annualCashDividendsPaid') or {}).get(fy)
        payout = abs(div_paid) / ni if (div_paid is not None and ni > 0) else 0.40
        ap, sd, fd = qs.get('assetProfile') or {}, qs.get('summaryDetail') or {}, qs.get('financialData') or {}
        sec, ind = ap.get('sector') or 'Unknown', ap.get('industry') or 'Unknown'
        cur, fin_cur = sd.get('currency'), fd.get('financialCurrency')
        is_fx_mismatch = bool(cur and fin_cur and cur != fin_cur)
        re, gl, beta_adj, region = uf.blume_coe(rec['market'], uf.raw(qs.get('defaultKeyStatistics'), 'beta'))

        g_est = 0.06
        if eps > 0 and eps_prev and eps_prev > 0:
            raw_g = (eps / eps_prev) - 1.0
            g_sust = uf.clamp(roe * (1.0 - uf.clamp(payout, 0.15, 0.70)), 0.0, 0.22)
            g_est = uf.clamp(0.40 * uf.compress_growth(raw_g) + 0.60 * g_sust, -0.08, 0.22)
        e1 = eps * (1.0 + g_est) if eps > 0 else eps
        e2 = e1 * (1.0 + g_est * 0.78) if e1 > 0 else e1

        # PIT 5-point quality score
        q_score = 0
        if ni > 0:
            q_score += 1
        if sec == 'Financial Services':
            if roe >= 0.10: q_score += 1
            if roe >= 0.14: q_score += 2
        else:
            if ocf is not None and ocf > 0: q_score += 1
            if ocf is not None and ocf >= ni and ocf > 0: q_score += 1
            if (fcf is not None and fcf > 0) or gm >= 0.25 or roe >= 0.15: q_score += 1
        if eps_prev and eps > eps_prev and eps > 0:
            q_score += 1

        pit[code] = {
            'code': code, 'name': rec['name'], 'market': rec['market'], 'region': region,
            'sector': sec, 'industry': ind, 'is_fin': (sec == 'Financial Services'),
            'is_fx_mismatch': is_fx_mismatch, 'is_cyclical': False,
            'price': p0, 'eff_sh': eff_sh, 'bvps': bvps,
            'e1': e1, 'e2': e2, 'e_mult': eps, 'roe_est': roe, 'g_est': g_est, 'gm': gm,
            'ebitda': ebitda, 'debt': debt, 'cash': cash, 'ev': p0 * eff_sh + debt - cash,
            'payout': payout, 're': re, 'gl': gl, 'beta_adj': beta_adj,
            'q_score': q_score, 'mcap': p0 * eff_sh,
        }

    valued = uf.run_cross_sectional_valuation(pit)
    return pit, valued, tech_map


def score_composite(code, d, v, t, med_ret3m, med_ret6m=0.0):
    """
    Production Actionable Multi-Factor Score (0-100):
      - Value Safety (0-35): Capped FV upside (-25%..+50%), penalized if model spread > 2.2x or FCFF < price
      - Trend & Timing (0-45): Weekly KD bullish, Daily KD bullish, Above 20MA, Above 60MA, 60MA slope > 0,
                               3M RS + 6M-skip-1M momentum tilt (Jegadeesh & Titman)
      - Quality & Stability (0-20): Fundamental quality score (0-5) + 52W drawdown guard
    """
    price = d['price']
    fv = v.get('fairValue')
    if not fv or fv <= 0 or not price or price <= 0:
        return None

    raw_up = (fv - price) / price * 100.0
    # 1. Value Score (0-35): cap upside at +50% so crashing stocks don't dominate
    capped_up = uf.clamp(raw_up, -25.0, 50.0)
    val_score = ((capped_up + 25.0) / 75.0) * 35.0

    # Model dispersion & FCFF floor penalty
    models = v.get('models') or {}
    mvals = [val for val in models.values() if isinstance(val, (int, float)) and val > 0]
    m_spread = (max(mvals) / min(mvals)) if len(mvals) >= 2 else 1.5
    if m_spread > 2.2:
        val_score -= min(8.0, (m_spread - 2.2) * 4.0)
    fcff = models.get('fcffDcf')
    if not d['is_fin'] and fcff and fcff < price and raw_up > 15.0:
        val_score -= 6.0  # FCFF contradicts high upside

    # 2. Trend & Timing Score (0-45)
    trend_score = 0.0
    if t['wk'] > t['wd']:
        trend_score += 12.0
        if t['w_golden'] and t['wk'] <= 55:
            trend_score += 3.0
    elif t['wk'] < 25 and t['wk'] < t['wd']:
        trend_score -= 6.0  # active weekly freefall

    if t['dk'] > t['dd']:
        trend_score += 6.0
    if t['above_ma20']:
        trend_score += 8.0
    if t['above_ma60']:
        trend_score += 7.0
    if t['ma60_slope'] > 0:
        trend_score += 5.0
    elif t['ma60_slope'] < -3.0:
        trend_score -= 5.0

    # Relative Strength vs Universe median 3M & 6M-skip-1M return
    rs_3m = t['ret_3m'] - med_ret3m
    if rs_3m > 0:
        trend_score += min(7.0, rs_3m * 0.35)
    elif rs_3m < -15.0:
        trend_score -= min(10.0, (-rs_3m - 15.0) * 0.4)
    rs_6m = t['ret_6m_skip1m'] - med_ret6m
    trend_score += uf.clamp(rs_6m * 0.15, -5.0, 5.0)

    # Avoid extreme falling knives (> -20% in 3M AND below MA20 AND weekly KD bear)
    is_knife = (t['ret_3m'] < -20.0 and not t['above_ma20'] and t['wk'] < t['wd'])
    if is_knife:
        trend_score -= 12.0

    # 3. Fundamental Quality Score (0-20)
    qual_score = (d.get('q_score', 3) / 5.0) * 16.0
    if t['dd_52w'] > -20.0:
        qual_score += 4.0
    elif t['dd_52w'] < -35.0:
        qual_score -= 4.0

    total = uf.clamp(val_score + trend_score + qual_score, 0.0, 100.0)
    return {
        'total': total, 'val': val_score, 'trend': trend_score, 'qual': qual_score,
        'raw_up': raw_up, 'is_knife': is_knife, 'm_spread': m_spread, 'industry': d['industry'],
    }


def pick_top_k(scored_list, k=10, max_per_ind=None):
    picked = []
    ind_cnt = {}
    for item in scored_list:
        ind = item.get('industry') or 'Unknown'
        if max_per_ind is not None and ind_cnt.get(ind, 0) >= max_per_ind:
            continue
        picked.append(item)
        ind_cnt[ind] = ind_cnt.get(ind, 0) + 1
        if len(picked) >= k:
            break
    return picked


def run_rolling_backtest(cache, horizon_months=1, top_k=10):
    # Monthly rebalance dates from 2023-04-01 through 2026-11-01
    dates = []
    y, m = 2023, 4
    while (y, m) <= (2026, 11):
        dates.append((y, m, f'{y:04d}-{m:02d}-01'))
        m += 1
        if m > 12:
            m = 1
            y += 1

    strats = {
        'Bench_EW': [],
        'Old_PureFV_Top10': [],
        'FV_Plus_TrendGate': [],
        'New_Composite_Top10': [],
        'New_Composite_SecCap2': [],
    }
    step = horizon_months
    rebal_indices = list(range(0, len(dates) - horizon_months, step))

    for i in rebal_indices:
        y0, m0, d0 = dates[i]
        _, _, d1 = dates[i + horizon_months]
        # Zero look-ahead FY mapping: April..Dec uses prior year FY; Jan..Mar uses year-2 FY
        fy = str(y0 - 1) if m0 >= 4 else str(y0 - 2)
        pit, valued, tech_map = build_pit_snapshot(cache, fy, d0)
        if len(valued) < 30:
            continue

        # Compute forward returns strictly from d0 to d1
        fwd = {}
        for code in valued:
            daily = cache[code].get('daily') or []
            i0 = tech_map[code]['idx']
            i1 = daily_idx_at_date(daily, d1)
            if i1 <= i0:
                continue
            adj0, adj1 = daily[i0][5], daily[i1][5]
            if adj0 > 0 and adj1 > 0:
                fwd[code] = (adj1 / adj0) - 1.0

        valid_codes = [c for c in valued if c in fwd and valued[c].get('fairValue') and valued[c]['fairValue'] > 0]
        if len(valid_codes) < 25:
            continue

        med_ret3m = statistics.median(tech_map[c]['ret_3m'] for c in valid_codes)
        med_ret6m = statistics.median(tech_map[c]['ret_6m_skip1m'] for c in valid_codes)

        # 1. Benchmark Equal-Weight
        strats['Bench_EW'].append(statistics.mean(fwd[c] for c in valid_codes))

        # 2. Old Leaderboard: Pure FV Upside Top 10
        by_fv = sorted(
            [{'code': c, 'industry': pit[c]['industry'], 'score': (valued[c]['fairValue'] - pit[c]['price']) / pit[c]['price']}
             for c in valid_codes],
            key=lambda x: x['score'], reverse=True,
        )
        p_old = pick_top_k(by_fv, top_k)
        strats['Old_PureFV_Top10'].append(statistics.mean(fwd[x['code']] for x in p_old))

        # 3. Pure FV Upside + Simple Trend Gate (Weekly K>D or Price>20MA, and not falling knife)
        gated = [
            x for x in by_fv
            if (tech_map[x['code']]['wk'] > tech_map[x['code']]['wd'] or tech_map[x['code']]['above_ma20'])
            and tech_map[x['code']]['ret_3m'] > -20.0
        ]
        p_gated = pick_top_k(gated if len(gated) >= top_k else by_fv, top_k)
        strats['FV_Plus_TrendGate'].append(statistics.mean(fwd[x['code']] for x in p_gated))

        # 4 & 5. New Actionable Multi-Factor Composite (no cap vs Sector Cap = 2)
        comp_items = []
        for c in valid_codes:
            sc = score_composite(c, pit[c], valued[c], tech_map[c], med_ret3m, med_ret6m)
            if sc is not None:
                comp_items.append({'code': c, 'industry': pit[c]['industry'], 'score': sc['total'], 'raw_up': sc['raw_up']})
        comp_items.sort(key=lambda x: x['score'], reverse=True)

        p_comp = pick_top_k(comp_items, top_k)
        p_comp_cap = pick_top_k(comp_items, top_k, max_per_ind=2)
        strats['New_Composite_Top10'].append(statistics.mean(fwd[x['code']] for x in p_comp))
        strats['New_Composite_SecCap2'].append(statistics.mean(fwd[x['code']] for x in p_comp_cap))

    print('\n' + '=' * 94)
    print(f'ROLLING {horizon_months}M REBALANCE OUT-OF-SAMPLE BACKTEST (2023-04 -> 2026-11, {len(strats["Bench_EW"])} periods, Top {top_k})')
    print('=' * 94)
    print(f'{"Strategy":24s} | {"CumRet":>8s} | {"AnnRet":>7s} | {"AvgPer":>7s} | {"WinRate":>7s} | {"Sharpe":>6s} | {"MaxDD":>7s}')
    print('-' * 94)
    periods_per_yr = 12.0 / horizon_months
    for name, rets in strats.items():
        if not rets:
            continue
        eq = 1.0
        peak = 1.0
        max_dd = 0.0
        for r in rets:
            eq *= (1.0 + r)
            if eq > peak:
                peak = eq
            dd = (eq / peak) - 1.0
            if dd < max_dd:
                max_dd = dd
        cum = (eq - 1.0) * 100.0
        years = len(rets) / periods_per_yr
        ann = ((eq ** (1.0 / years)) - 1.0) * 100.0 if years > 0 else 0.0
        avg_p = statistics.mean(rets) * 100.0
        std_p = statistics.stdev(rets) if len(rets) > 1 else 0.0
        sharpe = (statistics.mean(rets) / std_p) * math.sqrt(periods_per_yr) if std_p > 0 else 0.0
        win = sum(1 for r in rets if r > 0) / len(rets) * 100.0
        print(f'{name:24s} | {cum:+7.1f}% | {ann:+6.1f}% | {avg_p:+6.2f}% | {win:6.1f}% | {sharpe:+6.2f} | {max_dd*100:+6.1f}%')

    # Also show recent 6-month / 12-month sub-period performance (2025-11 -> 2026-11)
    if len(strats['Bench_EW']) >= 4:
        k_rec = min(len(strats['Bench_EW']), max(3, int(round(12 / horizon_months))))
        print(f'\n  [Recent {k_rec} periods (~last 12M) cumulative return]:')
        for name, rets in strats.items():
            sub = rets[-k_rec:]
            eq = 1.0
            for r in sub:
                eq *= (1.0 + r)
            print(f'    {name:24s}: {(eq - 1.0)*100:+7.1f}% (avg/period {statistics.mean(sub)*100:+.2f}%)')


def run_annual_backtest(cache):
    cohorts = [
        ('2022', '2023-04-01', '2024-04-01', '2023→2024 (12M)'),
        ('2023', '2024-04-01', '2025-04-01', '2024→2025 (12M)'),
        ('2024', '2025-04-01', '2026-04-01', '2025→2026 (12M)'),
        ('2025', '2026-04-01', '2026-12-24', '2026 YTD (9M)'),
    ]
    print('=' * 84)
    print('OUT-OF-SAMPLE ANNUAL EMPIRICAL BACKTEST OF 6-MODEL ENGINE (ZERO LOOK-AHEAD)')
    print('=' * 84)
    print(f'{"Cohort":18s} | {"N":>3s} | {"MedV/P":>6s} | {"MedAPE":>7s} | {"±30%":>6s} | {"RankIC":>7s} | {"MedQ1":>7s} | {"MedQ5":>7s}')
    print('-' * 84)
    ics, apes, in30s, vps = [], [], [], []
    total_obs = 0
    for fy, fdate, edate, label in cohorts:
        pit, valued, tech_map = build_pit_snapshot(cache, fy, fdate)
        rows = []
        for c, v in valued.items():
            if not v.get('fairValue') or v['fairValue'] <= 0:
                continue
            daily = cache[c].get('daily') or []
            i0 = tech_map[c]['idx']
            i1 = daily_idx_at_date(daily, edate)
            if i1 <= i0:
                continue
            ret = (daily[i1][5] / daily[i0][5]) - 1.0
            rows.append((v['fairValue'] / pit[c]['price'], ret))
        if len(rows) < 10:
            continue
        med_vp = statistics.median(x[0] for x in rows)
        med_ape = statistics.median(abs(x[0] - 1.0) for x in rows) * 100
        in30 = sum(1 for x in rows if abs(x[0] - 1.0) <= 0.30) / len(rows) * 100
        ic = spearman_corr([x[0] for x in rows], [x[1] for x in rows])
        sr = sorted(rows, key=lambda x: x[0], reverse=True)
        k = max(5, len(sr) // 5)
        q1_med = statistics.median(x[1] for x in sr[:k]) * 100
        q5_med = statistics.median(x[1] for x in sr[-k:]) * 100
        ics.append(ic); apes.append(med_ape); in30s.append(in30); vps.append(med_vp); total_obs += len(rows)
        print(f'{label:18s} | {len(rows):3d} | {med_vp:6.2f} | {med_ape:6.1f}% | {in30:5.1f}% | {ic:+7.3f} | {q1_med:+6.1f}% | {q5_med:+6.1f}%')
    print('-' * 84)
    if vps:
        print(f'{"AVERAGE":18s} | {total_obs:3d} | {statistics.mean(vps):6.2f} | '
              f'{statistics.mean(apes):6.1f}% | {statistics.mean(in30s):5.1f}% | {statistics.mean(ics):+7.3f} |')


def main():
    parser = argparse.ArgumentParser(description='Out-of-sample backtest for valuation & composite ranking')
    parser.add_argument('--refresh', action='store_true', help='Force fresh download from Yahoo Finance')
    parser.add_argument('--mode', choices=['all', 'annual', 'monthly'], default='all')
    args = parser.parse_args()

    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    if args.refresh or not os.path.exists(CACHE_PATH):
        cache = fetch_historical_cache(root)
    else:
        with open(CACHE_PATH, 'r', encoding='utf-8') as f:
            cache = json.load(f)

    if args.mode in ('all', 'annual'):
        run_annual_backtest(cache)
    if args.mode in ('all', 'monthly'):
        run_rolling_backtest(cache, horizon_months=1, top_k=10)
        run_rolling_backtest(cache, horizon_months=3, top_k=10)


if __name__ == '__main__':
    main()

