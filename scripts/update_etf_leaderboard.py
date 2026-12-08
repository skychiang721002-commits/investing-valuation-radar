#!/usr/bin/env python3
"""
Passive ETF Series Backtest Leaderboard Auto-Updater (1Y / 5Y / 10Y Total Return CAGR)

Pure Python 3 standard library. Zero paid API keys.
Fetches up to 11+ years of split- & dividend-adjusted daily history (`adjclose` +
`events=div`) from Yahoo Finance Chart API for 44 flagship Taiwan & Global/US
passive ETFs and computes:
  - Total Return Annualized CAGR (1Y / 3Y / 5Y / 10Y / Since Inception)
  - Cumulative Total Return (1Y / 5Y / 10Y)
  - Risk Metrics: Max Drawdown (5Y / Full), Annualized Volatility, Sharpe Ratio
  - Trailing 12-Month Real Dividend Yield (from actual cash dividend events)
  - Monthly Normalized Total-Return NAV Series (for SVG overlay PK & DCA simulator)
  - Structured Stock Selection Strategy Metadata (Index, Rules, Rebalance, Risks)

Output: data/etf_leaderboard.json
"""

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
import json
import math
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
VERSION = '2.18.0'
RISK_FREE_RATE = 1.5  # % uniform benchmark for cross-ETF Sharpe comparison

# 44 Curated Flagship Passive ETFs (Taiwan + Global/US)
ETF_CATALOG = [
    # ==================== 1. 台股市值型核心 (marketCap) ====================
    {
        'code': '0050',
        'symbol': '0050.TW',
        'name': '元大台灣50',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'marketCap',
        'indexName': '臺灣50指數',
        'inceptionYear': 2003,
        'expenseRatio': 0.15,
        'divFreq': '半年配',
        'holdingsCount': '50 檔',
        'rebalanceFreq': '每年 3/6/9/12 月季審',
        'strategyTags': ['市值加權', '台股前50大', '無單股上限'],
        'strategySummary': '直接挑選台灣證交所上市總市值前 50 大企業，採自由流通市值加權且不設單一成分股權重上限，完整反映台股權值龍頭與半導體產業成長動能。',
        'fitFor': '核心長期資產配置、想直接參與台股大盤與權值股複利的投資人',
        'riskNote': '單一持股（台積電）權重偏高，科技產業集中度大，景氣修正時波動較明顯。',
    },
    {
        'code': '006208',
        'symbol': '006208.TW',
        'name': '富邦台50',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'marketCap',
        'indexName': '臺灣50指數',
        'inceptionYear': 2012,
        'expenseRatio': 0.23,
        'divFreq': '半年配',
        'holdingsCount': '50 檔',
        'rebalanceFreq': '每年 3/6/9/12 月季審',
        'strategyTags': ['市值加權', '台股前50大', '低費用替代'],
        'strategySummary': '與 0050 追蹤完全相同的臺灣 50 指數，納入台股總市值排名前 50 大上市公司並依流通市值加權，長期績效幾乎貼合 0050。',
        'fitFor': '追求與大盤龍頭同步成長、偏好定期定額累積市值部位的投資人',
        'riskNote': '成分股與 0050 高度一致，同樣承擔權值股集中與科技循環風險。',
    },
    {
        'code': '00692',
        'symbol': '00692.TW',
        'name': '富邦公司治理',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'marketCap',
        'indexName': '臺灣公司治理100指數',
        'inceptionYear': 2017,
        'expenseRatio': 0.25,
        'divFreq': '半年配',
        'holdingsCount': '100 檔',
        'rebalanceFreq': '每年 7 月定審',
        'strategyTags': ['公司治理前20%', '市值加權', '百檔分散'],
        'strategySummary': '先篩選證交所公司治理評鑑前 20% 企業，再以流動性、每股淨值不低於面額、稅後淨利與營收成長率排名前 100 檔，最後以市值加權。',
        'fitFor': '想買大盤市值型但希望多一層公司治理把關、持股更分散的投資人',
        'riskNote': '仍以台積電與大型電子權值股為主軸，與 0050 相關度高。',
    },
    {
        'code': '00850',
        'symbol': '00850.TW',
        'name': '元大臺灣ESG永續',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'marketCap',
        'indexName': '臺灣永續指數',
        'inceptionYear': 2019,
        'expenseRatio': 0.36,
        'divFreq': '季配',
        'holdingsCount': '約 90 檔',
        'rebalanceFreq': '每年 6/12 月半年審',
        'strategyTags': ['ESG永續評分', '單股上限30%', '季配市值型'],
        'strategySummary': '依富時羅素 ESG 評分搭配近 12 個月 ROE 為正篩選台股企業，並設定單一成分股權重上限 30%，兼顧大盤市值成長與風險分散。',
        'fitFor': '想配置市值型 ETF 又希望降低台積電單一持股比重且有季配現金流者',
        'riskNote': '當最大權值股大幅飆漲時，30% 上限可能使漲幅略遜於無上限的 0050。',
    },
    {
        'code': '00922',
        'symbol': '00922.TW',
        'name': '國泰台灣領袖50',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'marketCap',
        'indexName': 'MSCI台灣領袖50精選指數',
        'inceptionYear': 2023,
        'expenseRatio': 0.28,
        'divFreq': '半年配',
        'holdingsCount': '50 檔',
        'rebalanceFreq': '每年 5/11 月半年審',
        'strategyTags': ['市值+低碳轉型', 'EPS為正', '單股上限30%'],
        'strategySummary': '自 MSCI 台灣指數挑選近四季 EPS 為正、排除爭議產業並納入低碳轉型評分的前 50 大領袖股，設單股權重上限 30% 避免過度集中。',
        'fitFor': '偏好新一代親民價位市值型、重視獲利濾網與均衡產業配置者',
        'riskNote': '成立時間較短尚未滿 5 年，長期空頭循環表現仍待持續觀察。',
    },
    {
        'code': '00923',
        'symbol': '00923.TW',
        'name': '群益台ESG低碳50',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'marketCap',
        'indexName': '臺灣ESG低碳50指數',
        'inceptionYear': 2023,
        'expenseRatio': 0.39,
        'divFreq': '半年配',
        'holdingsCount': '50 檔',
        'rebalanceFreq': '每年 6/12 月半年審',
        'strategyTags': ['排除高碳排', 'ROE獲利濾網', '單股上限30%'],
        'strategySummary': '以永續評級與碳密度剔除高碳排產業（如水泥、鋼鐵、塑化），要求近一年 ROE 為正後取市值前 50 大，單股上限 30% 聚焦低排成長龍頭。',
        'fitFor': '看好科技與金融低碳龍頭、想避開傳統高耗能循環股的投資人',
        'riskNote': '刻意排除原物料與部分傳產，若通膨帶動傳產大漲時較難受惠。',
    },
    {
        'code': '0051',
        'symbol': '0051.TW',
        'name': '元大中型100',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'marketCap',
        'indexName': '臺灣中型100指數',
        'inceptionYear': 2006,
        'expenseRatio': 0.56,
        'divFreq': '年配',
        'holdingsCount': '100 檔',
        'rebalanceFreq': '每年 3/6/9/12 月季審',
        'strategyTags': ['市值第51~150名', '中大型成長股', '互補0050'],
        'strategySummary': '納入台股總市值排名第 51 至第 150 名的中大型企業，完整補齊 0050 以外的次龍頭與潛力黑馬，採自由流通市值加權。',
        'fitFor': '已持有 0050/006208，想搭配中大型股擴展成「全台灣前 150 大」配置者',
        'riskNote': '成交量較大型旗艦 ETF 小，單一年度波動幅度通常高於大盤權值股。',
    },
    {
        'code': '006204',
        'symbol': '006204.TW',
        'name': '永豐臺灣加權',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'marketCap',
        'indexName': '發行量加權股價指數 (TAIEX)',
        'inceptionYear': 2011,
        'expenseRatio': 0.45,
        'divFreq': '年配',
        'holdingsCount': '約 200+ 檔',
        'rebalanceFreq': '隨加權指數動態抽樣',
        'strategyTags': ['追蹤大盤加權', '全市場抽樣', '涵蓋中小型'],
        'strategySummary': '直接追蹤台灣加權股價指數（大盤），透過最佳化抽樣涵蓋上市大中小型股，是最接近「買進整個台股大盤」的被動指數工具。',
        'fitFor': '信仰純粹全市場指數化投資、不只想買前 50 大的長期投資人',
        'riskNote': '日均成交量偏低，下單須注意買賣價差，建議使用限價單分批布局。',
    },
    {
        'code': '0057',
        'symbol': '0057.TW',
        'name': '富邦摩台',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'marketCap',
        'indexName': 'MSCI台灣指數',
        'inceptionYear': 2008,
        'expenseRatio': 0.48,
        'divFreq': '年配',
        'holdingsCount': '約 85~90 檔',
        'rebalanceFreq': '每年 2/5/8/11 月季審',
        'strategyTags': ['MSCI外資基準', '大中型涵蓋', '市值加權'],
        'strategySummary': '追蹤外資機構最常採用的 MSCI 台灣指數，涵蓋台股約 85% 自由流通市值，同時納入大型與具代表性的中型權值股。',
        'fitFor': '想貼近外資被動資金流向與 MSCI 季度調整效應的長期投資人',
        'riskNote': '流動性相較 0050 / 006208 較低，大額進出須留意折溢價。',
    },

    # ==================== 2. 台股高股息系列 (dividend) ====================
    {
        'code': '0056',
        'symbol': '0056.TW',
        'name': '元大高股息',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'dividend',
        'indexName': '臺灣高股息指數',
        'inceptionYear': 2007,
        'expenseRatio': 0.46,
        'divFreq': '季配',
        'holdingsCount': '50 檔',
        'rebalanceFreq': '每年 6/12 月半年審',
        'strategyTags': ['預測未來一年殖利率', '從前150大挑50檔', '殖利率加權'],
        'strategySummary': '從臺灣 50 與中型 100 共 150 檔成分股中，以「預測未來一年現金股利殖利率」最高者挑選 50 檔，並依現金股利殖利率加權，為台股歷史最悠久高股息 ETF。',
        'fitFor': '重視長期配息紀錄、希望透過預測型高息選股取得穩定現金流者',
        'riskNote': '預測殖利率可能納入景氣循環高峰股（如航運、原物料），需留意景氣反轉波動。',
    },
    {
        'code': '00878',
        'symbol': '00878.TW',
        'name': '國泰永續高股息',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'dividend',
        'indexName': 'MSCI臺灣ESG永續高股息精選30指數',
        'inceptionYear': 2020,
        'expenseRatio': 0.42,
        'divFreq': '季配',
        'holdingsCount': '30 檔',
        'rebalanceFreq': '每年 5/11 月半年審',
        'strategyTags': ['過去+近一年殖利率', 'ESG評級BB以上', '穩健低周轉'],
        'strategySummary': '先以 MSCI ESG 評級 BB 以上及近四季 EPS 為正把關，再以「過去三年平均＋近一年年化殖利率」綜合股利分數挑選前 30 檔，換股溫和、偏重防禦金融與電腦代工。',
        'fitFor': '追求配息平穩、換股成本低、波動度低於大盤的存股族',
        'riskNote': '選股偏重歷史配息紀錄，在多頭急攻行情下資本利得爆發力較溫和。',
    },
    {
        'code': '00713',
        'symbol': '00713.TW',
        'name': '元大台灣高息低波',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'dividend',
        'indexName': '臺灣指數公司特選高股息低波動指數',
        'inceptionYear': 2017,
        'expenseRatio': 0.48,
        'divFreq': '季配',
        'holdingsCount': '50 檔',
        'rebalanceFreq': '每年 6/12 月半年審',
        'strategyTags': ['高息+低波動', '獲利與本益比因子', '最小變異數加權'],
        'strategySummary': '結合股利率、營運穩定度、權益報酬率、價格動能與本益比篩選，並透過「最小變異數最佳化」決定權重，刻意壓低組合整體波動與空頭回撤。',
        'fitFor': '最在意抗跌能力與高夏普值（低波動高效率報酬）的穩健配置者',
        'riskNote': '半年度換股會自動逢高調節漲多股、逢低買入低位階股，多頭末端容易提前減碼飆股。',
    },
    {
        'code': '00919',
        'symbol': '00919.TW',
        'name': '群益台灣精選高息',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'dividend',
        'indexName': '臺灣精選高息指數',
        'inceptionYear': 2022,
        'expenseRatio': 0.44,
        'divFreq': '季配',
        'holdingsCount': '30 檔',
        'rebalanceFreq': '每年 5/12 月半年審',
        'strategyTags': ['5月卡位已宣告股利', '12月EPS成長預估', '精準高息'],
        'strategySummary': '採「兩段式精準高息」：每年 5 月鎖定董事會已宣告的真實高股利率個股卡位除權息，12 月改用前三季 EPS 成長率預估明年配息潛力提前布局。',
        'fitFor': '追求高現金殖利率、希望兼顧已宣告股利與隔年成長動能的配息族',
        'riskNote': '30 檔持股較集中且周轉率偏高，需留意配息來源與貼息風險。',
    },
    {
        'code': '00929',
        'symbol': '00929.TW',
        'name': '復華台灣科技優息',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'dividend',
        'indexName': '特選臺灣科技優息指數',
        'inceptionYear': 2023,
        'expenseRatio': 0.45,
        'divFreq': '月配',
        'holdingsCount': '40 檔',
        'rebalanceFreq': '每年 6 月定審',
        'strategyTags': ['100%電子科技股', '月月配息', 'ROE/波動/本益比過濾'],
        'strategySummary': '專注台灣上市櫃電子科技類股，透過 ROE、現金股利變異係數、低波動、本益比與殖利率五重指標挑出 40 檔具配息實力的科技股，首創台股月配高息風潮。',
        'fitFor': '想要每月穩定現金流同時看好台灣科技供應鏈的投資人',
        'riskNote': '100% 集中於科技電子產業，缺乏金融與傳產防禦緩衝，科技修正期波動較大。',
    },
    {
        'code': '00915',
        'symbol': '00915.TW',
        'name': '凱基優選高股息30',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'dividend',
        'indexName': '臺灣多因子優選高股息30指數',
        'inceptionYear': 2022,
        'expenseRatio': 0.52,
        'divFreq': '季配',
        'holdingsCount': '30 檔',
        'rebalanceFreq': '每年 6/12 月半年審',
        'strategyTags': ['下行風險濾網', '獲利品質+低波', '股息+價差兼顧'],
        'strategySummary': '以獲利能力、ROA/ROE 品質指標與「下行風險（只罰下跌波動）」淘汰弱勢與賺股息賠價差的標的，再依股息指標排序挑選 30 檔高息優質股。',
        'fitFor': '不只看配息率、更在乎「含息總報酬與抗跌體質」的高息投資人',
        'riskNote': '持股檔數 30 檔相對精簡，換股時單一產業權重變化幅度較大。',
    },
    {
        'code': '00918',
        'symbol': '00918.TW',
        'name': '大華優利高填息30',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'dividend',
        'indexName': '特選臺灣優利高填息30指數',
        'inceptionYear': 2022,
        'expenseRatio': 0.49,
        'divFreq': '季配',
        'holdingsCount': '30 檔',
        'rebalanceFreq': '每年 6/12 月半年審',
        'strategyTags': ['歷史填息次數濾網', '股利率排序', '防止賺息賠價差'],
        'strategySummary': '從市值前 150 大企業中要求近四季獲利為正，再同時考量「股利率」與「過去 15 次歷史填息完成率」挑選 30 檔，專攻能真正完成填息的標的。',
        'fitFor': '擔心領了股息卻長期貼息、重視填息紀錄的高股息存股族',
        'riskNote': '歷史填息表現不保證未來必然填息，仍須留意單季景氣變化。',
    },
    {
        'code': '00701',
        'symbol': '00701.TW',
        'name': '國泰股利精選30',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'dividend',
        'indexName': '臺灣低波動股利精選30指數',
        'inceptionYear': 2017,
        'expenseRatio': 0.44,
        'divFreq': '半年配',
        'holdingsCount': '30 檔',
        'rebalanceFreq': '每年 11 月定審',
        'strategyTags': ['低Beta防禦', '金融+電信重倉', '極低波動'],
        'strategySummary': '篩選流動性佳且近四季獲利穩健之企業，挑出低 Beta 低波動且具穩定配息紀錄的 30 檔個股，成分股高度配置於大型金控、中華電等防禦權值股。',
        'fitFor': '風險承受度低、追求極度平穩淨值曲線的防禦型存股配置',
        'riskNote': '電子成長股比重偏低，在科技大牛市中績效容易明顯落後市值型 ETF。',
    },
    {
        'code': '00900',
        'symbol': '00900.TW',
        'name': '富邦特選高股息30',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'dividend',
        'indexName': '特選臺灣高股息30指數',
        'inceptionYear': 2021,
        'expenseRatio': 0.55,
        'divFreq': '月配',
        'holdingsCount': '30 檔',
        'rebalanceFreq': '每年 4/7/12 月三次審',
        'strategyTags': ['一年三次換股', '精準鎖定除息旺季', '高周轉追息'],
        'strategySummary': '每年 4、7、12 月三次大規模調整成分股，精準針對台股除息旺季（上半年與下半年）切換至即將除息的高殖利率個股，最大化帳面股息收入。',
        'fitFor': '專注高配息現金流、理解高換股機制運作邏輯的投資人',
        'riskNote': '每年三次換股周轉率高，交易手續費與證交稅等隱性內扣成本較高。',
    },
    {
        'code': '00940',
        'symbol': '00940.TW',
        'name': '元大台灣價值高息',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'dividend',
        'indexName': '臺灣價值高息指數',
        'inceptionYear': 2024,
        'expenseRatio': 0.45,
        'divFreq': '月配',
        'holdingsCount': '50 檔',
        'rebalanceFreq': '每年 5/11 月半年審',
        'strategyTags': ['巴菲特價值指標', '自由現金流/本益比', '月配50檔'],
        'strategySummary': '融入自由現金流量收益率、本益比、負債比、毛利率成長與 ROE 等價值投資指標，從前 300 大市值股挑出 50 檔低估值高息股，單股上限 8%。',
        'fitFor': '偏好價值選股理念、親民票面與月月配息的長期存股族',
        'riskNote': '掛牌時間較短（2024 年成立），尚無 5 年與 10 年完整多空回測紀錄。',
    },

    # ==================== 3. 台股科技 / 半導體 / 主題 (tech) ====================
    {
        'code': '0052',
        'symbol': '0052.TW',
        'name': '富邦科技',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'tech',
        'indexName': '臺灣資訊科技指數',
        'inceptionYear': 2006,
        'expenseRatio': 0.25,
        'divFreq': '年配',
        'holdingsCount': '約 35~40 檔',
        'rebalanceFreq': '每年 3/6/9/12 月季審',
        'strategyTags': ['純科技市值加權', '高含積量', '10年超強動能'],
        'strategySummary': '從臺灣 50 與中型 100 之中專挑「資訊科技產業」企業並依流通市值加權，完整聚焦台積電、聯發科、鴻海、廣達等台灣最強科技核心。',
        'fitFor': '極度看好台灣半導體與 AI 科技硬體長期競爭力、願承受高波動者',
        'riskNote': '單一持股台積電權重常超過 60%，屬於高集中度攻擊型科技 ETF。',
    },
    {
        'code': '0053',
        'symbol': '0053.TW',
        'name': '元大電子',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'tech',
        'indexName': '臺灣證券交易所電子類股指數',
        'inceptionYear': 2007,
        'expenseRatio': 0.51,
        'divFreq': '年配',
        'holdingsCount': '約 40 檔',
        'rebalanceFreq': '動態調整追蹤電子類指',
        'strategyTags': ['全電子類股龍頭', '市值加權', '老牌科技ETF'],
        'strategySummary': '追蹤證交所電子類股指數，涵蓋半導體、電腦週邊、電子零組件與光電等台灣上市電子龍頭，與 0052 同屬高成長純電子核心。',
        'fitFor': '想一次打包台灣整體電子科技供應鏈的長線成長型投資人',
        'riskNote': '成交量較 0052 小，且同樣高度受全球科技股景氣與單一權值股左右。',
    },
    {
        'code': '00881',
        'symbol': '00881.TW',
        'name': '國泰台灣科技龍頭',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'tech',
        'indexName': '臺灣5G+通訊指數',
        'inceptionYear': 2020,
        'expenseRatio': 0.45,
        'divFreq': '半年配',
        'holdingsCount': '30 檔',
        'rebalanceFreq': '每年 4/10 月半年審',
        'strategyTags': ['AI/5G科技龍頭', '單股上限30%', '半年配科技'],
        'strategySummary': '聚焦 AI 伺服器、5G 通訊與半導體供應鏈，篩選近四季獲利為正且流動性佳的 30 檔台灣科技大廠，設單股上限 30% 讓聯發科、鴻海、廣達等龍頭權重更均衡。',
        'fitFor': '想投資台灣 AI 與科技國家隊、但希望比 0052 權重更均衡且有半年配者',
        'riskNote': '全數重壓科技供應鏈，當全球科技股回檔時跌幅通常大於大盤。',
    },
    {
        'code': '00891',
        'symbol': '00891.TW',
        'name': '中信關鍵半導體',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'tech',
        'indexName': 'ICE FactSet臺灣ESG永續關鍵半導體指數',
        'inceptionYear': 2021,
        'expenseRatio': 0.48,
        'divFreq': '季配',
        'holdingsCount': '30 檔',
        'rebalanceFreq': '每年 1/4/7/10 月季審',
        'strategyTags': ['純半導體上中下游', '單股上限20%', '季配半導體'],
        'strategySummary': '涵蓋 IC 設計、晶圓代工、封測與設備材料共 30 檔台灣關鍵半導體廠，採流通市值加權並設單股上限 20%，兼顧龍頭與二線 IC 設計彈性。',
        'fitFor': '看好台灣半導體產業鏈整體爆發力且喜歡季配機制的投資人',
        'riskNote': '半導體具明顯庫存週期循環，景氣反轉時回撤幅度較大。',
    },
    {
        'code': '00892',
        'symbol': '00892.TW',
        'name': '富邦台灣半導體',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'tech',
        'indexName': 'ICE FactSet台灣核心半導體指數',
        'inceptionYear': 2021,
        'expenseRatio': 0.48,
        'divFreq': '半年配',
        'holdingsCount': '30 檔',
        'rebalanceFreq': '每年 4/10 月半年審',
        'strategyTags': ['GPA毛利獲利因子', '單股上限25%', '核心半導體'],
        'strategySummary': '以「GPA（毛利除以總資產）」獲利效率因子篩選台灣上中下游 30 檔核心半導體廠，台積電上限 25%、其餘個股上限 6%，強化基本面獲利品質。',
        'fitFor': '想投資半導體產業且看重高毛利基本面篩選的成長型投資人',
        'riskNote': '單一產業集中風險高，須留意全球半導體資本支出循環。',
    },
    {
        'code': '0055',
        'symbol': '0055.TW',
        'name': '元大MSCI金融',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'tech',
        'indexName': 'MSCI臺灣金融指數',
        'inceptionYear': 2007,
        'expenseRatio': 0.56,
        'divFreq': '年配',
        'holdingsCount': '約 17 檔',
        'rebalanceFreq': '每年 2/5/8/11 月季審',
        'strategyTags': ['一籃子大型金控', '低科技相關度', '金融存股'],
        'strategySummary': '一次涵蓋富邦金、國泰金、中信金、兆豐金、玉山金等台灣主要上市金控與大型銀行，依市值加權，可作為平衡科技股比重過高的金融核心。',
        'fitFor': '想存金融股但不想壓單一金控、或用來平衡科技股配置的投資人',
        'riskNote': '受利率週期、壽險債券評價與金融監管政策影響顯著。',
    },
    {
        'code': '00733',
        'symbol': '00733.TW',
        'name': '富邦臺灣中小',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'tech',
        'indexName': '臺灣指數公司中小型A級動能50指數',
        'inceptionYear': 2018,
        'expenseRatio': 0.95,
        'divFreq': '半年配',
        'holdingsCount': '50 檔',
        'rebalanceFreq': '每年 1/4/7/10 月季審',
        'strategyTags': ['排除前50大權值', 'Alpha動能選股', '高彈性飆股策略'],
        'strategySummary': '刻意排除台股前 50 大權值股，專從中小型股中以「Alpha 超額報酬動能」與波動率篩選 50 檔強勢黑馬，每季汰弱留強，屬於積極型動能策略。',
        'fitFor': '已有大型市值部位、想撥出小比例衛星資金追逐中小型動能超額報酬者',
        'riskNote': '季換股周轉率極高、內扣與交易成本顯著，盤整或空頭期回撤劇烈。',
    },

    # ==================== 4. 台股掛牌海外美股指數 (overseas) ====================
    {
        'code': '00646',
        'symbol': '00646.TW',
        'name': '元大S&P500',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'overseas',
        'indexName': 'S&P 500 標普500指數',
        'inceptionYear': 2015,
        'expenseRatio': 0.50,
        'divFreq': '不配息',
        'holdingsCount': '500 檔',
        'rebalanceFreq': '每季委員會審核',
        'strategyTags': ['美國前500大龍頭', '新台幣直買', '股息自動再投入'],
        'strategySummary': '免開海外券商即可用新台幣直接投資美國市值前 500 大跨國企業，涵蓋科技、醫療、金融、消費全產業；不配息設計將股息直接滾入淨值複利。',
        'fitFor': '想將資產分散至美國大盤、偏好台股帳戶一鍵買進且免配息稅務困擾者',
        'riskNote': '承擔新台幣對美元匯率波動，且總費用率高於美股原股 VOO。',
    },
    {
        'code': '00662',
        'symbol': '00662.TW',
        'name': '富邦NASDAQ',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'overseas',
        'indexName': 'NASDAQ-100 那斯達克100指數',
        'inceptionYear': 2016,
        'expenseRatio': 0.45,
        'divFreq': '不配息',
        'holdingsCount': '100 檔',
        'rebalanceFreq': '每年 12 月定審・季調權重',
        'strategyTags': ['美國百大創新龍頭', '排除金融股', '不配息純複利'],
        'strategySummary': '追蹤那斯達克交易所市值前 100 大非金融企業（如蘋果、微軟、輝達、亞馬遜、Alphabet、Meta），新台幣交易且不配息直接累積資本利得。',
        'fitFor': '看好全球 AI、雲端與消費科技巨頭長期複利的積極型配置者',
        'riskNote': '科技與成長股比重極高，升息循環時回撤幅度大於標普 500。',
    },
    {
        'code': '00757',
        'symbol': '00757.TW',
        'name': '統一FANG+',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'overseas',
        'indexName': 'NYSE FANG+ 尖牙股指數',
        'inceptionYear': 2018,
        'expenseRatio': 1.05,
        'divFreq': '不配息',
        'holdingsCount': '10 檔',
        'rebalanceFreq': '每年 3/6/9/12 月季調等權重',
        'strategyTags': ['全球10大AI科技巨頭', '每季10%等權重', '極致攻擊型'],
        'strategySummary': '精選全球最具代表性的 10 檔頂尖科技與 AI 巨頭（如輝達、微軟、蘋果、Meta、亞馬遜、Alphabet、博通、Netflix 等），每季重新平衡回 10% 等權重，自動高賣低買。',
        'fitFor': '追求極致長期成長爆發力、願意承擔大幅度震盪的衛星攻擊部位',
        'riskNote': '僅持有 10 檔單一科技主題股，波動與最大回撤遠高於大盤，不宜過度重押。',
    },
    {
        'code': '00830',
        'symbol': '00830.TW',
        'name': '國泰費城半導體',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'overseas',
        'indexName': 'PHLX 費城半導體指數 (SOX)',
        'inceptionYear': 2019,
        'expenseRatio': 0.55,
        'divFreq': '年配',
        'holdingsCount': '30 檔',
        'rebalanceFreq': '每年 9 月定審・季調權重',
        'strategyTags': ['美股30大晶片巨頭', 'AI算力核心', '高Beta主題'],
        'strategySummary': '追蹤全球最具指標性的費城半導體指數，涵蓋輝達、博通、AMD、ASML、台積電 ADR、高通、應用材料等 30 檔全球半導體設計與設備龍頭。',
        'fitFor': '想直接用台幣投資全球 AI 晶片與半導體設備核心的積極型投資人',
        'riskNote': '高度景氣循環且波動劇烈，空頭年份曾出現逾 40% 回撤。',
    },

    # ==================== 5. 債券防禦系列 (bond) ====================
    {
        'code': '00679B',
        'symbol': '00679B.TWO',
        'name': '元大美債20年',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'bond',
        'indexName': 'ICE 美國政府20+年期債券指數',
        'inceptionYear': 2017,
        'expenseRatio': 0.16,
        'divFreq': '季配',
        'holdingsCount': '約 40 檔美債',
        'rebalanceFreq': '每月月底調整',
        'strategyTags': ['美國公債最高信評', '長天期高存續期', '股債避險'],
        'strategySummary': '投資剩餘到期日 20 年以上的美國政府公債，具備幾乎零違約風險特性與高存續期間（約 16~17 年），在經濟衰退或降息循環時具強大資本利得與股市避險效果。',
        'fitFor': '股債平衡配置、尋求景氣衰退避風港與季配債息收入的投資人',
        'riskNote': '長天期債券對利率極度敏感，高通膨升息期（如 2022-2023）跌幅可達股災等級，且含匯率風險。',
    },
    {
        'code': '00687B',
        'symbol': '00687B.TWO',
        'name': '國泰20年美債',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'bond',
        'indexName': '彭博20年期(以上)美國公債指數',
        'inceptionYear': 2017,
        'expenseRatio': 0.16,
        'divFreq': '季配',
        'holdingsCount': '約 40 檔美債',
        'rebalanceFreq': '每月月底調整',
        'strategyTags': ['美國長天期公債', '折溢價控制佳', '降息受惠'],
        'strategySummary': '追蹤彭博 20 年期以上美國政府公債指數，結構與 00679B 相近，提供純粹美國長債曝險與每季領息機制，並以穩定流動性與折溢價控管著稱。',
        'fitFor': '配置長天期美債平衡股票風險、建立穩定美元債息來源的投資人',
        'riskNote': '同樣面臨美債殖利率上行風險與美元兌新台幣匯率波動。',
    },
    {
        'code': '00720B',
        'symbol': '00720B.TWO',
        'name': '元大投資級公司債',
        'market': 'TW',
        'currency': 'TWD',
        'category': 'bond',
        'indexName': '彭博美國20+年期BBB公司債流動性指數',
        'inceptionYear': 2018,
        'expenseRatio': 0.25,
        'divFreq': '季配',
        'holdingsCount': '約 100+ 檔企業債',
        'rebalanceFreq': '每月月底調整',
        'strategyTags': ['投資等級企業債', '息收高於美債', '長天期信用債'],
        'strategySummary': '投資美國大型跨國企業發行的 20 年期以上 BBB 級投資等級公司債，藉由承擔適度信用利差，換取高於美國公債的債息殖利率。',
        'fitFor': '希望在投資等級安全邊際內拉高固定收益現金流的債券配置者',
        'riskNote': '同時受利率與企業信用利差影響，股市大跌時避險效果略弱於純美國公債。',
    },
    {
        'code': 'BND',
        'symbol': 'BND',
        'name': 'Vanguard 美國總體債券',
        'market': 'US',
        'currency': 'USD',
        'category': 'bond',
        'indexName': 'Bloomberg U.S. Aggregate Float Adjusted Index',
        'inceptionYear': 2007,
        'expenseRatio': 0.03,
        'divFreq': '月配',
        'holdingsCount': '逾 11,000 檔',
        'rebalanceFreq': '每月動態調整',
        'strategyTags': ['全美投資級債市', '中天期低波動', '超低內扣0.03%'],
        'strategySummary': '一次打包美國公債、機構房貸擔保債（MBS）與投資等級公司債逾萬檔債券，平均存續期間約 6 年，是經典「股債 60/40 配置」的標準債券核心。',
        'fitFor': '建立長期全球股債資產配置、需要低波動穩定月配息防禦部位者',
        'riskNote': '報酬潛力保守，長期抗通膨能力弱於股票，適合當資產配置壓艙石。',
    },
    {
        'code': 'TLT',
        'symbol': 'TLT',
        'name': 'iShares 20年+美債',
        'market': 'US',
        'currency': 'USD',
        'category': 'bond',
        'indexName': 'ICE U.S. Treasury 20+ Year Bond Index',
        'inceptionYear': 2002,
        'expenseRatio': 0.15,
        'divFreq': '月配',
        'holdingsCount': '約 40 檔美債',
        'rebalanceFreq': '每月月底調整',
        'strategyTags': ['全球最具代表長債ETF', '月配息', '美元原股'],
        'strategySummary': '全球規模最大、流動性最高的 20 年期以上美國公債 ETF（即台灣 00679B 的美股原型），提供最直接的美元長天期公債利率曝險與月配息。',
        'fitFor': '有美元部位、想直接以原股操作長天期美債波段或股災避險的投資人',
        'riskNote': '對美國通膨與聯準會利率路徑極度敏感，波動不亞於股票指數。',
    },

    # ==================== 6. 美股 / 全球經典被動 ETF (usCore) ====================
    {
        'code': 'VOO',
        'symbol': 'VOO',
        'name': 'Vanguard S&P 500',
        'market': 'US',
        'currency': 'USD',
        'category': 'usCore',
        'indexName': 'S&P 500 Index',
        'inceptionYear': 2010,
        'expenseRatio': 0.03,
        'divFreq': '季配',
        'holdingsCount': '500 檔',
        'rebalanceFreq': '委員會季度審核',
        'strategyTags': ['巴菲特推薦標竿', '超低費用0.03%', '美國500大龍頭'],
        'strategySummary': '追蹤美國標普 500 指數，納入全美最具獲利實力與市值規模的 500 家跨國巨頭，以僅 0.03% 極致低內扣費用完整複製美國資本市場百年複利。',
        'fitFor': '任何想以極低成本長期核心配置美國大盤的指數投資人',
        'riskNote': '單一國家（美國）市場風險，且台灣投資人領取美股股息須預扣 30% 稅款。',
    },
    {
        'code': 'VTI',
        'symbol': 'VTI',
        'name': 'Vanguard 美國全市場',
        'market': 'US',
        'currency': 'USD',
        'category': 'usCore',
        'indexName': 'CRSP US Total Market Index',
        'inceptionYear': 2001,
        'expenseRatio': 0.03,
        'divFreq': '季配',
        'holdingsCount': '約 3,600 檔',
        'rebalanceFreq': '每季審核',
        'strategyTags': ['全美大中小型全包', '超低費用0.03%', '市值加權'],
        'strategySummary': '涵蓋美國上市大、中、小型與微型企業共逾 3,600 檔股票，幾乎 100% 覆蓋美國可投資股票市場，在擁有標普 500 核心之餘額外納入中小型潛力股。',
        'fitFor': '信奉約翰柏格「買下整個市場」、想一檔涵蓋全美國股票的長期投資人',
        'riskNote': '中小型股約占 15% 權重，短期走勢與 VOO 高度相近但略增微幅波動。',
    },
    {
        'code': 'VT',
        'symbol': 'VT',
        'name': 'Vanguard 全世界股票',
        'market': 'US',
        'currency': 'USD',
        'category': 'usCore',
        'indexName': 'FTSE Global All Cap Index',
        'inceptionYear': 2008,
        'expenseRatio': 0.07,
        'divFreq': '季配',
        'holdingsCount': '逾 9,700 檔',
        'rebalanceFreq': '每年 3/9 月半年審',
        'strategyTags': ['一檔買下全世界', '美+歐+日+新興市場', '自動隨國力換血'],
        'strategySummary': '依全球市值加權一次投資近萬檔股票，涵蓋美國（約 60%+）、歐洲、日本、台灣與新興市場，完全無須猜測未來 20 年哪個國家最強，系統自動動態調整權重。',
        'fitFor': '極簡派「一檔退休」全球分散投資人，徹底消除單一國家風險',
        'riskNote': '在美股獨強的十年期間，報酬率通常略低於純美股 VOO / QQQ。',
    },
    {
        'code': 'QQQ',
        'symbol': 'QQQ',
        'name': 'Invesco 那斯達克100',
        'market': 'US',
        'currency': 'USD',
        'category': 'usCore',
        'indexName': 'NASDAQ-100 Index',
        'inceptionYear': 1999,
        'expenseRatio': 0.20,
        'divFreq': '季配',
        'holdingsCount': '100 檔',
        'rebalanceFreq': '每年 12 月定審・季調權重',
        'strategyTags': ['全球創新科技引擎', '百年頂級成長', '高流動性'],
        'strategySummary': '納入那斯達克交易所市值前 100 大非金融龍頭，高度聚焦人工智慧、雲端運算、消費科技與生技創新巨頭，過去十年年化報酬稱霸大型指數。',
        'fitFor': '追求高長期複利成長、能承受科技股 25~35% 週期性回撤的成長型投資人',
        'riskNote': '估值對利率敏感，網路泡沫或暴力升息年曾出現逾 30% 以上顯著回撤。',
    },
    {
        'code': 'SOXX',
        'symbol': 'SOXX',
        'name': 'iShares 半導體ETF',
        'market': 'US',
        'currency': 'USD',
        'category': 'usCore',
        'indexName': 'NYSE Semiconductor Index',
        'inceptionYear': 2001,
        'expenseRatio': 0.35,
        'divFreq': '季配',
        'holdingsCount': '30 檔',
        'rebalanceFreq': '每年審核・季調權重',
        'strategyTags': ['美國上市30大晶片廠', '單股上限8%', '權重較分散'],
        'strategySummary': '精選於美國上市的 30 檔全球半導體設計、製造與設備龍頭，採調整後市值加權並設前五大持股上限 8%（其餘 4%），相較 SMH 分散度更高。',
        'fitFor': '看好全球半導體長線成長、希望降低單一巨頭過度集中的投資人',
        'riskNote': '單一產業景氣循環明顯，波動度顯著高於標普 500 與那斯達克 100。',
    },
    {
        'code': 'SMH',
        'symbol': 'SMH',
        'name': 'VanEck 半導體ETF',
        'market': 'US',
        'currency': 'USD',
        'category': 'usCore',
        'indexName': 'MVIS US Listed Semiconductor 25 Index',
        'inceptionYear': 2011,
        'expenseRatio': 0.35,
        'divFreq': '年配',
        'holdingsCount': '25 檔',
        'rebalanceFreq': '每半年審核・季調權重',
        'strategyTags': ['強者恆強重壓龍頭', '輝達+台積電ADR核心', '25檔精銳'],
        'strategySummary': '精選美國上市市值與流動性最強的 25 檔全球半導體龍頭，單股上限高達 20%，讓輝達與台積電 ADR 等超級贏家充分發揮複利動能。',
        'fitFor': '認同半導體產業「贏家通吃」特性、追求極致龍頭動能的積極配置者',
        'riskNote': '前 2~3 大持股合計權重極高，若龍頭成長放緩將直接衝擊淨值。',
    },
    {
        'code': 'SCHD',
        'symbol': 'SCHD',
        'name': 'Schwab 美國股息百強',
        'market': 'US',
        'currency': 'USD',
        'category': 'usCore',
        'indexName': 'Dow Jones U.S. Dividend 100 Index',
        'inceptionYear': 2011,
        'expenseRatio': 0.06,
        'divFreq': '季配',
        'holdingsCount': '100 檔',
        'rebalanceFreq': '每年 3 月定審・季調權重',
        'strategyTags': ['連10年配息', '現金流+ROE+股息成長', '美股高息標竿'],
        'strategySummary': '要求連續 10 年穩定配息，再依「自由現金流/總負債、ROE、殖利率、5 年股息成長率」四大基本面分數挑出 100 檔優質現金牛，單股上限 4%，兼顧配息品質與抗跌力。',
        'fitFor': '想配置美股防禦價值股與穩定股息成長、平衡科技成長股波動者',
        'riskNote': '科技巨頭比重極低，AI 狂潮等純成長多頭年份容易落後 VOO 與 QQQ。',
    },
    {
        'code': 'VIG',
        'symbol': 'VIG',
        'name': 'Vanguard 股息成長',
        'market': 'US',
        'currency': 'USD',
        'category': 'usCore',
        'indexName': 'S&P U.S. Dividend Growers Index',
        'inceptionYear': 2006,
        'expenseRatio': 0.06,
        'divFreq': '季配',
        'holdingsCount': '約 330 檔',
        'rebalanceFreq': '每年 3 月定審',
        'strategyTags': ['連10年股息成長', '剔除最高息前25%防陷阱', '品質防禦'],
        'strategySummary': '鎖定「連續 10 年以上每年調升現金股利」的美國優質企業，並刻意剔除殖利率最高的前 25% 以避開高息價值陷阱，選出具備護城河的穩健複利股。',
        'fitFor': '重視企業長期獲利品質、希望配息逐年成長且下檔保護較佳者',
        'riskNote': '帳面現金殖利率通常僅 1.5%~2%，重點在「股息成長＋資本增值」而非領高息。',
    },
    {
        'code': 'VYM',
        'symbol': 'VYM',
        'name': 'Vanguard 美國高股息',
        'market': 'US',
        'currency': 'USD',
        'category': 'usCore',
        'indexName': 'FTSE High Dividend Yield Index',
        'inceptionYear': 2006,
        'expenseRatio': 0.06,
        'divFreq': '季配',
        'holdingsCount': '約 530 檔',
        'rebalanceFreq': '每年 3/9 月半年審',
        'strategyTags': ['美股逾500檔分散高息', '超低內扣0.06%', '大型價值股'],
        'strategySummary': '排除 REITs 後從美股預測未來 12 個月股利率高於市場中位數的企業中，依市值加權納入逾 500 檔大型價值股，覆蓋銀行、能源、民生必需品與工業龍頭。',
        'fitFor': '想用極低費用高度分散投資美國大型價值與高息股的穩健配置者',
        'riskNote': '台灣投資人持有美股高息 ETF 須留意 30% 股息預扣稅對實領殖利率的影響。',
    },
]


def repair_unadjusted_splits(rows, divs, split_events):
    """
    Yahoo Finance occasionally omits retroactive split-adjustment on Taiwan ETFs
    that recently underwent splits (e.g. 0052 7:1, 00662 5:1, 0053 9:1), leaving
    an impossible >38% single-session cliff in adjclose.
    Detect any such cliff, match against Yahoo's split event (within +/-14 days)
    or nearest integer split factor >= 2, and divide prior adjclose & pre-split
    dividends by that exact factor.
    """
    if len(rows) < 2:
        return rows, divs

    adj_rows = [list(r) for r in rows]
    adj_divs = [list(dv) for dv in divs]

    for i in range(1, len(adj_rows)):
        prev_adj = adj_rows[i - 1][2]
        cur_adj = adj_rows[i][2]
        if prev_adj <= 0 or cur_adj <= 0:
            continue
        if (cur_adj / prev_adj) < 0.62:
            raw_ratio = prev_adj / cur_adj
            cur_dt = datetime.strptime(adj_rows[i][0], '%Y-%m-%d')
            factor = None
            for sp_d_str, sp_ratio in split_events:
                sp_dt = datetime.strptime(sp_d_str, '%Y-%m-%d')
                if abs((cur_dt - sp_dt).days) <= 14 and sp_ratio >= 1.5:
                    factor = sp_ratio
                    break
            if factor is None:
                factor = float(max(2, int(round(raw_ratio))))
            # Retroactively adjust all bars prior to index i
            for j in range(i):
                adj_rows[j][2] = adj_rows[j][2] / factor
                # Keep prevClose consistent if split happened on very last bar
                if j == len(adj_rows) - 2 and i == len(adj_rows) - 1:
                    adj_rows[j][1] = adj_rows[j][1] / factor
            # Adjust pre-split dividend cash amounts if unadjusted
            split_date_str = adj_rows[i][0]
            for dv in adj_divs:
                if dv[0] < split_date_str:
                    dv[1] = dv[1] / factor

    return [tuple(r) for r in adj_rows], [tuple(dv) for dv in adj_divs]


def fetch_etf_history(meta):
    sym = meta['symbol']
    hosts = ['query1.finance.yahoo.com', 'query2.finance.yahoo.com']
    last_err = None
    for attempt in range(4):
        host = hosts[attempt % len(hosts)]
        url = f"https://{host}/v8/finance/chart/{sym}?interval=1d&range=11y&events=div,split"
        req = urllib.request.Request(url, headers=UA)
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                data = json.loads(resp.read().decode('utf-8', 'ignore'))
            res_list = (data.get('chart') or {}).get('result') or []
            if not res_list:
                return meta, None, 'empty_result'
            res = res_list[0]
            ts_list = res.get('timestamp') or []
            q = (res.get('indicators') or {}).get('quote', [{}])[0]
            closes = q.get('close') or []
            adj_list = ((res.get('indicators') or {}).get('adjclose') or [{}])[0].get('adjclose') or []
            events = res.get('events') or {}
            divs_map = events.get('dividends') or {}
            splits_map = events.get('splits') or {}

            # Deduplicate by date (UTC+8 for TW, UTC for US)
            tz = TW_TZ if meta['market'] == 'TW' else timezone.utc
            by_date = {}
            for i, t in enumerate(ts_list):
                c = closes[i] if i < len(closes) else None
                a = adj_list[i] if i < len(adj_list) else c
                if a is None or a <= 0:
                    continue
                c_val = float(c) if (c is not None and c > 0) else float(a)
                d_str = datetime.fromtimestamp(t, tz).strftime('%Y-%m-%d')
                by_date[d_str] = (d_str, c_val, float(a))

            rows = [by_date[k] for k in sorted(by_date.keys())]
            if len(rows) < 20:
                return meta, None, 'too_few_bars'

            div_events = []
            for k, dv in divs_map.items():
                amt = dv.get('amount')
                dt_ts = dv.get('date')
                if amt is not None and amt > 0 and dt_ts:
                    d_str = datetime.fromtimestamp(dt_ts, tz).strftime('%Y-%m-%d')
                    div_events.append((d_str, float(amt)))
            div_events.sort()

            split_events = []
            for k, sp in splits_map.items():
                num = sp.get('numerator')
                den = sp.get('denominator') or 1.0
                dt_ts = sp.get('date')
                if num and den and dt_ts:
                    d_str = datetime.fromtimestamp(dt_ts, tz).strftime('%Y-%m-%d')
                    split_events.append((d_str, float(num) / float(den)))

            rows, div_events = repair_unadjusted_splits(rows, div_events, split_events)
            return meta, {'rows': rows, 'divs': div_events}, None
        except Exception as e:  # noqa: BLE001
            last_err = str(e)
            time.sleep(0.8 * (attempt + 1))
    return meta, None, last_err or 'unknown'


def find_point_on_or_before(rows, target_date_str):
    """Binary search for latest row with date <= target_date_str."""
    lo, hi = 0, len(rows) - 1
    ans = -1
    while lo <= hi:
        mid = (lo + hi) // 2
        if rows[mid][0] <= target_date_str:
            ans = mid
            lo = mid + 1
        else:
            hi = mid - 1
    return ans


def compute_period_metrics(rows, years):
    """
    Compute exact Total-Return CAGR and Cumulative Return over `years`.
    Requires actual history span to cover at least 94% of requested `years`
    (e.g., >= 9.4 years for 10Y, >= 4.7 years for 5Y, >= 0.94 years for 1Y)
    so young ETFs are honestly marked null rather than misleadingly extrapolated.
    """
    last_d_str, _, last_adj = rows[-1]
    last_dt = datetime.strptime(last_d_str, '%Y-%m-%d')
    first_dt = datetime.strptime(rows[0][0], '%Y-%m-%d')
    avail_years = (last_dt - first_dt).days / 365.25
    if avail_years < years * 0.94:
        return None, None

    target_dt = last_dt - timedelta(days=int(round(years * 365.25)))
    idx = find_point_on_or_before(rows, target_dt.strftime('%Y-%m-%d'))
    if idx < 0:
        idx = 0
    start_d_str, _, start_adj = rows[idx]
    if start_adj <= 0:
        return None, None
    actual_years = (last_dt - datetime.strptime(start_d_str, '%Y-%m-%d')).days / 365.25
    if actual_years < years * 0.92:
        return None, None

    total_mult = last_adj / start_adj
    cagr = (total_mult ** (1.0 / actual_years) - 1.0) * 100.0
    cum = (total_mult - 1.0) * 100.0
    return round(cagr, 2), round(cum, 2)


def compute_mdd(rows_slice):
    if len(rows_slice) < 2:
        return None
    peak = rows_slice[0][2]
    max_dd = 0.0
    for _, _, adj in rows_slice:
        if adj > peak:
            peak = adj
        if peak > 0:
            dd = (adj / peak - 1.0) * 100.0
            if dd < max_dd:
                max_dd = dd
    return round(max_dd, 2)


def build_monthly_series(rows):
    """Keep last trading day of each YYYY-MM (up to 125 months), normalized to 100."""
    by_ym = {}
    for d_str, _, adj in rows:
        by_ym[d_str[:7]] = adj
    yms = sorted(by_ym.keys())
    # Keep at most last 121 months (~10 years) for compact JSON & crisp charts
    if len(yms) > 121:
        yms = yms[-121:]
    if not yms:
        return []
    base = by_ym[yms[0]]
    if base <= 0:
        return []
    return [[ym, round(by_ym[ym] / base * 100.0, 2)] for ym in yms]


def compute_etf_record(meta, raw):
    rows = raw['rows']
    divs = raw['divs']

    first_d_str = rows[0][0]
    last_d_str, last_close, last_adj = rows[-1]
    prev_close = rows[-2][1] if len(rows) >= 2 else last_close
    chg_pct = round((last_close / prev_close - 1.0) * 100.0, 2) if prev_close > 0 else 0.0

    first_dt = datetime.strptime(first_d_str, '%Y-%m-%d')
    last_dt = datetime.strptime(last_d_str, '%Y-%m-%d')
    history_years = round((last_dt - first_dt).days / 365.25, 2)

    cagr1y, cum1y = compute_period_metrics(rows, 1)
    cagr3y, cum3y = compute_period_metrics(rows, 3)
    cagr5y, cum5y = compute_period_metrics(rows, 5)
    cagr10y, cum10y = compute_period_metrics(rows, 10)

    # Since-inception (within fetched 11Y window) annualized CAGR
    cagr_all = None
    if history_years >= 0.5 and rows[0][2] > 0:
        cagr_all = round(((last_adj / rows[0][2]) ** (1.0 / history_years) - 1.0) * 100.0, 2)

    # 5-Year slice for risk metrics (fallback to full available if < 5Y)
    five_y_ago = (last_dt - timedelta(days=int(round(5 * 365.25)))).strftime('%Y-%m-%d')
    idx_5y = max(0, find_point_on_or_before(rows, five_y_ago))
    rows_5y = rows[idx_5y:]

    mdd5y = compute_mdd(rows_5y)
    mdd10y = compute_mdd(rows)

    # Monthly returns over up to 5Y for Annualized Volatility & Sharpe Ratio
    monthly_all = build_monthly_series(rows)
    monthly_5y = monthly_all[-61:] if len(monthly_all) > 61 else monthly_all
    vol_ann = None
    sharpe = None
    if len(monthly_5y) >= 13:
        m_rets = []
        for i in range(1, len(monthly_5y)):
            p0 = monthly_5y[i - 1][1]
            p1 = monthly_5y[i][1]
            if p0 > 0:
                m_rets.append(p1 / p0 - 1.0)
        if len(m_rets) >= 12:
            mean_r = sum(m_rets) / len(m_rets)
            var_r = sum((x - mean_r) ** 2 for x in m_rets) / (len(m_rets) - 1)
            vol_ann = round(math.sqrt(var_r) * math.sqrt(12) * 100.0, 2)
            base_cagr = cagr5y if cagr5y is not None else (cagr3y if cagr3y is not None else cagr1y)
            if base_cagr is not None and vol_ann > 0:
                sharpe = round((base_cagr - RISK_FREE_RATE) / vol_ann, 2)

    # Trailing 12-Month Real Cash Dividend Yield (past 370 days to catch slight calendar shift)
    cutoff_12m = (last_dt - timedelta(days=370)).strftime('%Y-%m-%d')
    recent_divs = [amt for d_str, amt in divs if d_str >= cutoff_12m]
    div_sum_12m = round(sum(recent_divs), 4)
    div_yield_12m = None
    if meta['divFreq'] == '不配息':
        div_yield_12m = 0.0
    elif last_close > 0 and div_sum_12m > 0:
        y = round((div_sum_12m / last_close) * 100.0, 2)
        # Guard against rare Yahoo unadjusted split dividend anomalies (> 25%)
        div_yield_12m = y if y <= 25.0 else None

    return {
        'code': meta['code'],
        'symbol': meta['symbol'],
        'name': meta['name'],
        'market': meta['market'],
        'currency': meta['currency'],
        'category': meta['category'],
        'indexName': meta['indexName'],
        'inceptionYear': meta['inceptionYear'],
        'expenseRatio': meta['expenseRatio'],
        'divFreq': meta['divFreq'],
        'holdingsCount': meta['holdingsCount'],
        'rebalanceFreq': meta['rebalanceFreq'],
        'strategyTags': meta['strategyTags'],
        'strategySummary': meta['strategySummary'],
        'fitFor': meta['fitFor'],
        'riskNote': meta['riskNote'],
        'price': round(last_close, 2),
        'prevClose': round(prev_close, 2),
        'chgPct': chg_pct,
        'latestDate': last_d_str,
        'firstDate': first_d_str,
        'historyYears': history_years,
        'cagr1y': cagr1y,
        'cagr3y': cagr3y,
        'cagr5y': cagr5y,
        'cagr10y': cagr10y,
        'cagrAll': cagr_all,
        'cum1y': cum1y,
        'cum5y': cum5y,
        'cum10y': cum10y,
        'mdd5y': mdd5y,
        'mdd10y': mdd10y,
        'volAnn': vol_ann,
        'sharpe': sharpe,
        'divSum12m': div_sum_12m,
        'divCount12m': len(recent_divs),
        'divYield12m': div_yield_12m,
        'monthlyNav': monthly_all,
    }


def main():
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    out_path = os.path.join(repo_root, 'data', 'etf_leaderboard.json')

    print(f"[ETF Leaderboard] Fetching 11Y total-return history for {len(ETF_CATALOG)} passive ETFs...")
    t0 = time.time()
    results_by_code = {}
    errors = []

    with ThreadPoolExecutor(max_workers=4) as ex:
        futs = [ex.submit(fetch_etf_history, m) for m in ETF_CATALOG]
        for fut in as_completed(futs):
            meta, raw, err = fut.result()
            if err or not raw:
                errors.append((meta['code'], meta['symbol'], err))
                print(f"  [WARN] {meta['code']} ({meta['symbol']}): {err}")
                continue
            rec = compute_etf_record(meta, raw)
            results_by_code[meta['code']] = rec

    # Preserve catalog order
    etfs = [results_by_code[m['code']] for m in ETF_CATALOG if m['code'] in results_by_code]
    now_tw = datetime.now(TW_TZ)

    # Summary champions
    def top_by(field, market_filter=None):
        pool = [e for e in etfs if e.get(field) is not None and (market_filter is None or e['market'] == market_filter)]
        if not pool:
            return None
        best = max(pool, key=lambda x: x[field])
        return {'code': best['code'], 'name': best['name'], 'value': best[field]}

    payload = {
        'version': VERSION,
        'updatedAt': now_tw.strftime('%Y-%m-%d %H:%M:%S'),
        'timestamp': int(now_tw.timestamp()),
        'latestDate': max((e['latestDate'] for e in etfs), default=now_tw.strftime('%Y-%m-%d')),
        'methodology': '採用 Yahoo Finance 還原權息收盤價 (Adj Close) 計算含息年化總報酬率 (Total Return CAGR)，並同步計算最大回撤 (MDD)、年化波動率、夏普值 (Rf=1.5%) 與近 12 個月實領現金殖利率。',
        'total': len(etfs),
        'summary': {
            'top1y': top_by('cagr1y'),
            'top5y': top_by('cagr5y'),
            'top10y': top_by('cagr10y'),
            'top10yTw': top_by('cagr10y', 'TW'),
            'topSharpe': top_by('sharpe'),
            'count10y': sum(1 for e in etfs if e.get('cagr10y') is not None),
            'count5y': sum(1 for e in etfs if e.get('cagr5y') is not None),
            'count1y': sum(1 for e in etfs if e.get('cagr1y') is not None),
        },
        'etfs': etfs,
    }

    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(out_path, 'w', encoding='utf-8') as f:
        json.dump(payload, f, ensure_ascii=False, separators=(',', ':'))

    elapsed = time.time() - t0
    print(f"[ETF Leaderboard] Done in {elapsed:.1f}s -> {out_path} ({len(etfs)}/{len(ETF_CATALOG)} ETFs, {len(errors)} errors)")
    print(f"  Champions -> 1Y: {payload['summary']['top1y']} | 5Y: {payload['summary']['top5y']} | 10Y: {payload['summary']['top10y']}")
    return 0 if len(etfs) >= 30 else 1


if __name__ == '__main__':
    sys.exit(main())
