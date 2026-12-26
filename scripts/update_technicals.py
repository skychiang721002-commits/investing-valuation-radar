#!/usr/bin/env python3
"""
Daily & Weekly Taiwan Top 350+ Technical Indicators (KD 9,3,3) Auto-Updater

Pure Python 3 standard library. Zero paid API keys.
Reads the Taiwan stock universe from data/fundamentals.json and fetches 1 year
of daily OHLC bars from Yahoo Finance chart API (single request per stock) to
compute Taiwan-standard Stochastic Oscillator KD (9, 3, 3) on BOTH:
  - Daily bars  (日線 KD 9,3,3)
  - Weekly bars (週線 KD 9,3,3, resampled by ISO calendar week Mon-Fri)

Formula:
  RSV_t = (Close_t - LowestLow_9) / (HighestHigh_9 - LowestLow_9) * 100
  K_t   = (2/3) * K_{t-1} + (1/3) * RSV_t   (initial K = 50)
  D_t   = (2/3) * D_{t-1} + (1/3) * K_t     (initial D = 50)

Output: data/technicals.json
"""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
import json
import os
import sys
import time
import urllib.request

TW_TZ = timezone(timedelta(hours=8))
UA = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                  '(KHTML, like Gecko) Chrome/120.0 Safari/537.36',
    'Accept': 'application/json,text/plain,*/*',
}
VERSION = '2.17.0'


def fetch_ohlc(code, info):
    sym = info.get('symbol') or (f"{code}.TWO" if info.get('market') == 'TPEX' else f"{code}.TW")
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{sym}?interval=1d&range=1y"
    req = urllib.request.Request(url, headers=UA)
    for attempt in range(2):
        try:
            with urllib.request.urlopen(req, timeout=14) as resp:
                data = json.loads(resp.read().decode('utf-8', 'ignore'))
            result_list = (data.get('chart') or {}).get('result') or []
            if not result_list:
                return code, None, 'empty_result'
            res = result_list[0]
            ts = res.get('timestamp') or []
            q = (res.get('indicators') or {}).get('quote', [{}])[0]
            highs = q.get('high') or []
            lows = q.get('low') or []
            closes = q.get('close') or []
            vols = q.get('volume') or []

            # Deduplicate by TW trading date (keep latest bar if Yahoo emits duplicate intraday entry)
            by_date = {}
            for t, h, l, c, v in zip(ts, highs, lows, closes, vols):
                if h is None or l is None or c is None or c <= 0:
                    continue
                d_str = datetime.fromtimestamp(t, TW_TZ).strftime('%Y-%m-%d')
                by_date[d_str] = (d_str, float(h), float(l), float(c), int(v or 0))

            rows = [by_date[k] for k in sorted(by_date.keys())]
            if len(rows) < 20:
                return code, None, 'too_few_bars'
            return code, rows, None
        except Exception as e:  # noqa: BLE001
            if attempt == 1:
                return code, None, str(e)
            time.sleep(0.5)
    return code, None, 'unknown'


def resample_weekly(daily_rows):
    """Aggregate sorted daily OHLC tuples (date, h, l, c, v) into ISO calendar week bars."""
    weeks = {}
    order = []
    for d_str, h, l, c, v in daily_rows:
        dt = datetime.strptime(d_str, '%Y-%m-%d')
        iso = dt.isocalendar()
        wk_key = (iso[0], iso[1])
        if wk_key not in weeks:
            weeks[wk_key] = [d_str, h, l, c, v]
            order.append(wk_key)
        else:
            cur = weeks[wk_key]
            cur[0] = d_str  # latest trading date in that week
            if h > cur[1]:
                cur[1] = h
            if l < cur[2]:
                cur[2] = l
            cur[3] = c      # week's closing price
            cur[4] += v     # week's cumulative volume
    return [tuple(weeks[k]) for k in order]


def compute_kd_series(rows, period=9):
    """Taiwan-standard KD (9, 3, 3)."""
    k_val = 50.0
    d_val = 50.0
    series = []
    for i in range(len(rows)):
        d_str, h, l, c, v = rows[i]
        if i < period - 1:
            continue
        win = rows[i - period + 1 : i + 1]
        hh = max(r[1] for r in win)
        ll = min(r[2] for r in win)
        rsv = 50.0 if hh == ll else ((c - ll) / (hh - ll) * 100.0)
        k_val = (2.0 / 3.0) * k_val + (1.0 / 3.0) * rsv
        d_val = (2.0 / 3.0) * d_val + (1.0 / 3.0) * k_val
        series.append({
            'date': d_str,
            'close': c,
            'vol': v,
            'rsv': round(rsv, 2),
            'k': round(k_val, 2),
            'd': round(d_val, 2),
        })
    return series


def extract_kd_signals(rows, period=9):
    """Compute KD(9,3,3) state and recent crossover signals for a given bar series (daily or weekly)."""
    series = compute_kd_series(rows, period=period)
    if len(series) < 6:
        return None

    cur = series[-1]
    prev = series[-2]
    gap = round(cur['k'] - cur['d'], 2)
    k_slope = round(cur['k'] - prev['k'], 2)

    # Detect most recent Golden Cross within last 5 bars (still maintaining K > D)
    golden_cross = None
    if cur['k'] > cur['d']:
        for offset in range(min(5, len(series) - 1)):
            idx = len(series) - 1 - offset
            b_cur = series[idx]
            b_prev = series[idx - 1]
            if b_prev['k'] <= b_prev['d'] and b_cur['k'] > b_cur['d'] and b_cur['k'] > b_prev['k']:
                golden_cross = {
                    'barsAgo': offset,
                    'daysAgo': offset,
                    'date': b_cur['date'],
                    'prevK': b_prev['k'],
                    'prevD': b_prev['d'],
                    'crossK': b_cur['k'],
                    'crossD': b_cur['d'],
                    'level': round(min(b_prev['k'], b_cur['d']), 2),
                }
                break

    # Detect most recent Death Cross within last 5 bars (still maintaining K < D)
    death_cross = None
    if cur['k'] < cur['d']:
        for offset in range(min(5, len(series) - 1)):
            idx = len(series) - 1 - offset
            b_cur = series[idx]
            b_prev = series[idx - 1]
            if b_prev['k'] >= b_prev['d'] and b_cur['k'] < b_cur['d'] and b_cur['k'] < b_prev['k']:
                death_cross = {
                    'barsAgo': offset,
                    'daysAgo': offset,
                    'date': b_cur['date'],
                    'prevK': b_prev['k'],
                    'prevD': b_prev['d'],
                    'crossK': b_cur['k'],
                    'crossD': b_cur['d'],
                    'level': round(max(b_prev['k'], b_cur['d']), 2),
                }
                break

    # Approaching cross signals (ready to trigger on next bar)
    near_golden = (
        cur['k'] <= cur['d']
        and cur['k'] > prev['k']
        and (cur['d'] - cur['k']) <= 5.0
        and prev['k'] <= 30.0
    )
    near_death = (
        cur['k'] >= cur['d']
        and cur['k'] < prev['k']
        and (cur['k'] - cur['d']) <= 5.0
        and prev['k'] >= 70.0
    )

    recent_kd = [[b['date'][5:], b['k'], b['d']] for b in series[-5:]]

    return {
        'date': cur['date'],
        'rsv': cur['rsv'],
        'k': cur['k'],
        'd': cur['d'],
        'prevK': prev['k'],
        'prevD': prev['d'],
        'gap': gap,
        'kSlope': k_slope,
        'goldenCross': golden_cross,
        'deathCross': death_cross,
        'nearGolden': near_golden,
        'nearDeath': near_death,
        'recentKD': recent_kd,
    }


def fetch_institutional_flows_5d():
    """Fetch last 5 trading days of official TWSE T86 & TPEX institutional investor net buy/sell (in shares)."""
    today = datetime.now(TW_TZ).date()
    twse_days = 0
    tpex_days = 0
    flows = {}

    def pnum(x):
        try:
            return int(str(x).replace(',', '').strip())
        except (TypeError, ValueError):
            return 0

    for offset in range(0, 16):
        if twse_days >= 5 and tpex_days >= 5:
            break
        d = today - timedelta(days=offset)
        if d.weekday() >= 5:
            continue
        ymd = d.strftime('%Y%m%d')
        ymd_slash = d.strftime('%Y/%m/%d')

        if twse_days < 5:
            try:
                url = f'https://www.twse.com.tw/rwd/zh/fund/T86?response=json&date={ymd}&selectType=ALLBUT0999'
                req = urllib.request.Request(url, headers=UA)
                with urllib.request.urlopen(req, timeout=10) as resp:
                    js = json.loads(resp.read().decode('utf-8', 'ignore'))
                if js.get('stat') == 'OK' and js.get('data'):
                    twse_days += 1
                    for row in js['data']:
                        code = str(row[0]).strip()
                        if not code or len(row) < 12:
                            continue
                        f_net = pnum(row[4]) + pnum(row[7])
                        t_net = pnum(row[10])
                        tot = pnum(row[18]) if len(row) > 18 else (f_net + t_net + pnum(row[11]))
                        rec = flows.setdefault(code, {'days': 0, 'foreign': 0, 'trust': 0, 'total': 0, 'buyDays': 0})
                        rec['days'] += 1
                        rec['foreign'] += f_net
                        rec['trust'] += t_net
                        rec['total'] += tot
                        if (f_net + t_net) > 0:
                            rec['buyDays'] += 1
            except Exception as e:  # noqa: BLE001
                print(f'  Warning TWSE T86 {ymd}: {e}', file=sys.stderr)

        if tpex_days < 5:
            try:
                url = f'https://www.tpex.org.tw/www/zh-tw/insti/dailyTrade?type=Daily&sect=EW&date={ymd_slash}&response=json'
                req = urllib.request.Request(url, headers=UA)
                with urllib.request.urlopen(req, timeout=10) as resp:
                    js = json.loads(resp.read().decode('utf-8', 'ignore'))
                tbl = (js.get('tables') or [{}])[0]
                rows = tbl.get('data') or []
                if rows:
                    tpex_days += 1
                    for row in rows:
                        code = str(row[0]).strip()
                        if not code or len(row) < 24:
                            continue
                        f_net = pnum(row[10])
                        t_net = pnum(row[13])
                        tot = pnum(row[23])
                        rec = flows.setdefault(code, {'days': 0, 'foreign': 0, 'trust': 0, 'total': 0, 'buyDays': 0})
                        rec['days'] += 1
                        rec['foreign'] += f_net
                        rec['trust'] += t_net
                        rec['total'] += tot
                        if (f_net + t_net) > 0:
                            rec['buyDays'] += 1
            except Exception as e:  # noqa: BLE001
                print(f'  Warning TPEX insti {ymd_slash}: {e}', file=sys.stderr)

    # Convert shares -> lots (張 = 1,000 shares) for concise Taiwan investor display
    out = {}
    for code, rec in flows.items():
        f_lots = round(rec['foreign'] / 1000.0)
        t_lots = round(rec['trust'] / 1000.0)
        tot_lots = round(rec['total'] / 1000.0)
        core_lots = f_lots + t_lots
        if rec['buyDays'] >= 4 and core_lots > 0:
            label = '法人連買'
        elif core_lots > 0:
            label = '法人偏買'
        elif rec['buyDays'] <= 1 and core_lots < 0:
            label = '法人連賣'
        elif core_lots < 0:
            label = '法人偏賣'
        else:
            label = '法人中性'
        out[code] = {
            'days': rec['days'],
            'foreignLots': f_lots,
            'trustLots': t_lots,
            'totalLots': tot_lots,
            'buyDays': rec['buyDays'],
            'label': label,
        }
    print(f'Institutional 5D flows fetched: {len(out)} stocks (TWSE {twse_days}d, TPEX {tpex_days}d)')
    return out


def analyze_stock(code, info, daily_rows):
    daily_sig = extract_kd_signals(daily_rows, period=9)
    if not daily_sig:
        return None

    weekly_rows = resample_weekly(daily_rows)
    weekly_sig = extract_kd_signals(weekly_rows, period=9)

    cur_d = daily_rows[-1]
    prev_d = daily_rows[-2]
    price = round(cur_d[3], 2)
    prev_close = round(prev_d[3], 2)
    chg_pct = round((price / prev_close - 1.0) * 100.0, 2) if prev_close > 0 else 0.0

    # Moving averages, momentum & drawdown structure from 1y daily bars (zero extra API calls)
    closes = [r[3] for r in daily_rows]
    ma20 = round(sum(closes[-20:]) / 20.0, 2) if len(closes) >= 20 else price
    ma60 = round(sum(closes[-60:]) / 60.0, 2) if len(closes) >= 60 else ma20
    ma60_prev = (sum(closes[-65:-5]) / 60.0) if len(closes) >= 65 else ma60
    ma60_slope = round(((ma60 / ma60_prev) - 1.0) * 100.0, 2) if ma60_prev > 0 else 0.0
    above_ma20 = price >= ma20
    above_ma60 = price >= ma60

    ret_1m = round((closes[-1] / closes[-21] - 1.0) * 100.0, 2) if len(closes) >= 22 else None
    ret_3m = round((closes[-1] / closes[-63] - 1.0) * 100.0, 2) if len(closes) >= 64 else ret_1m
    ret_6m_skip1m = round((closes[-21] / closes[-126] - 1.0) * 100.0, 2) if len(closes) >= 127 else ret_3m
    hi_52w = max(closes)
    dd_52w = round((price / hi_52w - 1.0) * 100.0, 2) if hi_52w > 0 else 0.0

    wk_bull = bool(weekly_sig and weekly_sig['k'] > weekly_sig['d'])
    dk_bull = bool(daily_sig['k'] > daily_sig['d'])
    is_knife = bool((ret_3m is not None and ret_3m < -18.0) and (not above_ma20) and (not wk_bull))
    if wk_bull and above_ma20 and above_ma60:
        trend_state, trend_label = 'bull', '多頭趨勢'
    elif is_knife:
        trend_state, trend_label = 'knife', '空頭接刀警戒'
    elif wk_bull or (above_ma20 and dk_bull):
        trend_state, trend_label = 'turn', '止跌轉強'
    else:
        trend_state, trend_label = 'weak', '弱勢整理'

    trend_info = {
        'ma20': ma20,
        'ma60': ma60,
        'aboveMa20': above_ma20,
        'aboveMa60': above_ma60,
        'ma60Slope': ma60_slope,
        'ret1m': ret_1m,
        'ret3m': ret_3m,
        'ret6mSkip1m': ret_6m_skip1m,
        'dd52w': dd_52w,
        'isFallingKnife': is_knife,
        'state': trend_state,
        'label': trend_label,
    }

    # Keep top-level daily aliases for backward compatibility + structured daily/weekly/trend sub-objects
    return {
        'code': code,
        'name': info.get('name', code),
        'market': info.get('market', 'TWSE'),
        'sector': info.get('sector') or '',
        'date': cur_d[0],
        'price': price,
        'prevClose': prev_close,
        'chgPct': chg_pct,
        'volume': cur_d[4],
        'rsv': daily_sig['rsv'],
        'k': daily_sig['k'],
        'd': daily_sig['d'],
        'prevK': daily_sig['prevK'],
        'prevD': daily_sig['prevD'],
        'gap': daily_sig['gap'],
        'kSlope': daily_sig['kSlope'],
        'goldenCross': daily_sig['goldenCross'],
        'deathCross': daily_sig['deathCross'],
        'nearGolden': daily_sig['nearGolden'],
        'nearDeath': daily_sig['nearDeath'],
        'recentKD': daily_sig['recentKD'],
        'daily': daily_sig,
        'weekly': weekly_sig,
        'trend': trend_info,
    }


def build_tf_summary(tf_items, latest_date):
    return {
        'total': len(tf_items),
        'latestDate': latest_date,
        'bullishCount': sum(1 for v in tf_items if v['k'] > v['d']),
        'bearishCount': sum(1 for v in tf_items if v['k'] < v['d']),
        'oversoldCount': sum(1 for v in tf_items if v['k'] < 20),
        'overboughtCount': sum(1 for v in tf_items if v['k'] > 80),
        'lowGolden3': sum(
            1 for v in tf_items
            if v['goldenCross'] and v['goldenCross']['barsAgo'] <= 2 and v['goldenCross']['level'] <= 25
        ),
        'lowGolden3_35': sum(
            1 for v in tf_items
            if v['goldenCross'] and v['goldenCross']['barsAgo'] <= 2 and v['goldenCross']['level'] <= 35
        ),
        'highDeath3': sum(
            1 for v in tf_items
            if v['deathCross'] and v['deathCross']['barsAgo'] <= 2 and v['deathCross']['level'] >= 60
        ),
        'highDeath3_70': sum(
            1 for v in tf_items
            if v['deathCross'] and v['deathCross']['barsAgo'] <= 2 and v['deathCross']['level'] >= 70
        ),
        'nearGoldenCount': sum(1 for v in tf_items if v['nearGolden']),
        'nearDeathCount': sum(1 for v in tf_items if v['nearDeath']),
    }


def main():
    parser = argparse.ArgumentParser(description='Update daily & weekly Taiwan Top 350+ KD(9,3,3), MA trend & institutional flows.')
    parser.add_argument('--workers', type=int, default=12, help='Concurrent fetch workers')
    args = parser.parse_args()

    root_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    fund_path = os.path.join(root_dir, 'data', 'fundamentals.json')
    out_path = os.path.join(root_dir, 'data', 'technicals.json')

    if not os.path.exists(fund_path):
        print(f'Error: {fund_path} not found.', file=sys.stderr)
        sys.exit(1)

    with open(fund_path, 'r', encoding='utf-8') as f:
        fund_data = json.load(f)

    tw_stocks = {
        code: info
        for code, info in (fund_data.get('stocks') or {}).items()
        if info.get('market') in ('TWSE', 'TPEX')
    }

    print(f'Scanning Daily & Weekly KD(9,3,3) + Trend/MA + Institutional Flows for {len(tw_stocks)} Taiwan stocks...')
    t0 = time.time()
    out_stocks = {}
    errors = []

    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as ex:
        futs = {ex.submit(fetch_ohlc, code, info): code for code, info in tw_stocks.items()}
        for fut in as_completed(futs):
            code, rows, err = fut.result()
            if err or not rows:
                errors.append((code, err))
                continue
            rec = analyze_stock(code, tw_stocks[code], rows)
            if rec:
                out_stocks[code] = rec

    # Cross-sectional Relative Strength (RS vs universe median) + 5-day institutional flows
    r3_vals = sorted(v['trend']['ret3m'] for v in out_stocks.values() if v.get('trend') and v['trend'].get('ret3m') is not None)
    r6_vals = sorted(v['trend']['ret6mSkip1m'] for v in out_stocks.values() if v.get('trend') and v['trend'].get('ret6mSkip1m') is not None)
    med_r3 = r3_vals[len(r3_vals) // 2] if r3_vals else 0.0
    med_r6 = r6_vals[len(r6_vals) // 2] if r6_vals else 0.0
    inst_flows = fetch_institutional_flows_5d()

    for code, rec in out_stocks.items():
        tr = rec.get('trend')
        if tr:
            if tr.get('ret3m') is not None:
                tr['rs3m'] = round(tr['ret3m'] - med_r3, 2)
            if tr.get('ret6mSkip1m') is not None:
                tr['rs6mSkip1m'] = round(tr['ret6mSkip1m'] - med_r6, 2)
        if code in inst_flows:
            rec['inst5d'] = inst_flows[code]

    now_tw = datetime.now(TW_TZ)
    values = list(out_stocks.values())
    date_counts = {}
    for v in values:
        date_counts[v['date']] = date_counts.get(v['date'], 0) + 1
    latest_date = max(date_counts.items(), key=lambda x: x[1])[0] if date_counts else now_tw.strftime('%Y-%m-%d')

    daily_items = [v['daily'] for v in values if v.get('daily')]
    weekly_items = [v['weekly'] for v in values if v.get('weekly')]
    daily_sum = build_tf_summary(daily_items, latest_date)
    weekly_sum = build_tf_summary(weekly_items, latest_date)

    summary = {
        **daily_sum,
        'lowGolden3d': daily_sum['lowGolden3'],
        'highDeath3d': daily_sum['highDeath3'],
        'daily': daily_sum,
        'weekly': weekly_sum,
        'medianRet3m': round(med_r3, 2),
        'medianRet6mSkip1m': round(med_r6, 2),
        'knifeCount': sum(1 for v in values if (v.get('trend') or {}).get('isFallingKnife')),
        'bullTrendCount': sum(1 for v in values if (v.get('trend') or {}).get('state') == 'bull'),
        'instCovered': sum(1 for v in values if v.get('inst5d')),
    }

    payload = {
        'version': '2.18.0',
        'indicator': 'KD(9,3,3) 日線／週線 ＋ 均線趨勢／三大法人5日籌碼',
        'updatedAt': now_tw.strftime('%Y-%m-%d %H:%M:%S'),
        'timestamp': int(now_tw.timestamp()),
        'latestDate': latest_date,
        'summary': summary,
        'stocks': dict(sorted(out_stocks.items())),
    }

    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(out_path, 'w', encoding='utf-8') as f:
        json.dump(payload, f, ensure_ascii=False, separators=(',', ':'))

    elapsed = round(time.time() - t0, 1)
    print(
        f"Done in {elapsed}s -> {out_path} | {len(values)}/{len(tw_stocks)} stocks (errors: {len(errors)}) | latest={latest_date}\n"
        f"  Daily : bull={daily_sum['bullishCount']}, bear={daily_sum['bearishCount']}, lowGolden(<=25,3d)={daily_sum['lowGolden3']}, highDeath(>=60,3d)={daily_sum['highDeath3']}\n"
        f"  Weekly: bull={weekly_sum['bullishCount']}, bear={weekly_sum['bearishCount']}, lowGolden(<=25,3w)={weekly_sum['lowGolden3']}, highDeath(>=60,3w)={weekly_sum['highDeath3']}\n"
        f"  Trend : bullTrend={summary['bullTrendCount']}, fallingKnives={summary['knifeCount']}, med3M={med_r3:+.2f}%, inst5d={summary['instCovered']}"
    )


if __name__ == '__main__':
    main()

