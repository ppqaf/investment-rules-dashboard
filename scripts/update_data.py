#!/usr/bin/env python3
"""
全周期个人投资规则与风控验证看板 — GitHub Actions 定时数据抓取引擎
零第三方依赖（仅使用 Python 3.12 标准库），无浏览器 CORS 限制。

数据源：
1. Yahoo Finance v8 Chart API：标普500(^GSPC)、纳指100(^NDX)、道指(^DJI)、
   原版道琼斯运输(^DJT)、VIX(^VIX)、10年美债(^TNX)、COMEX黄金(GC=F)、
   WTI原油(CL=F)、上证指数(000001.SS)、恒生指数(^HSI)、恒生科技(^HSTECH)、
   汇率(JPY=X, CNY=X)
2. 圣路易斯联储 FRED 官方 CSV：高收益债利差(BAMLH0A0HYM2)、
   10Y-2Y 收益率曲线(T10Y2Y)、10Y 美债(DGS10)、有效联邦基金利率(DFF)
3. 东方财富 Push2：A股上证/深证成交额（计算两市万亿成交额）及A/港指备份
4. CoinGecko / Binance Spot & Futures：BTC/ETH 现价、52周回撤、BTC.D 市占率、
   BTC 8h 永续资金费率
5. Alternative.me：加密恐慌贪婪指数 (0-100)
6. Frankfurter：USD/CNY、USD/JPY 汇率备份
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
SNAPSHOT_PATH = ROOT / "data" / "snapshot.json"
CST = timezone(timedelta(hours=8))

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
}

DEFAULT_SNAPSHOT: dict[str, Any] = {
    "meta": {
        "updatedAtUtc": "2026-12-23T00:00:00Z",
        "updatedAtCst": "2026-12-23 08:00 CST",
        "generator": "scripts/update_data.py",
        "successSources": 0,
        "totalSources": 6,
    },
    "peaks": {
        "spx": 7819.0,
        "ndx": 25300.0,
        "btc": 108000.0,
    },
    "market": {
        "fedCycle": "hiking",
        "us10y": 5.05,
        "hyOas": 358,
        "gold": 2680,
        "oil": 88,
        "goldStock": "normal",
        "yieldCurve": "normal",
        "recession": "no",
        "usdjpy": 160.2,
        "usdcny": 7.24,
        "month": 12,
        "megaIpo": "no",
        "sh": 3340,
        "cnVol": 1.45,
        "cn10y": 1.82,
        "cnPattern": "range",
        "cnTarget": "dividend",
        "hsi": 20250,
        "hstech": 4480,
        "hkDiv": 7.2,
        "hkTaxType": "hshare",
        "aDiv": 5.5,
        "hkTarget": "dividend",
        "spx": 7020,
        "spxDd": -10.2,
        "ndx": 22400,
        "ndxDd": -11.5,
        "spxPe": 21.5,
        "cape": 40.5,
        "buffett": 216,
        "gsPanic": 7.5,
        "dowTheory": "neutral",
        "vix": 21.0,
        "ndxDay": -1.2,
        "btc": 88500,
        "btcDd": -18.0,
        "eth": 2950,
        "btcd": 58.5,
        "cryptoFng": 38,
        "funding": 0.01,
        "btcLead": "sync",
        "cryptoLev": "spot",
    },
    "sources": [],
}


def http_get_text(url: str, timeout: int = 12) -> str:
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read().decode("utf-8", errors="replace")


def http_get_json(url: str, timeout: int = 12) -> Any:
    return json.loads(http_get_text(url, timeout=timeout))


def fetch_yahoo_series(symbol: str, range_str: str = "1y") -> dict[str, Any] | None:
    encoded = urllib.request.quote(symbol, safe="")
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{encoded}?range={range_str}&interval=1d"
    data = http_get_json(url, timeout=12)
    result = (data.get("chart", {}).get("result") or [None])[0]
    if not result:
        return None
    meta = result.get("meta", {})
    quotes = (result.get("indicators", {}).get("quote") or [{}])[0]
    closes = [c for c in (quotes.get("close") or []) if isinstance(c, (int, float))]
    highs = [h for h in (quotes.get("high") or []) if isinstance(h, (int, float))]
    if not closes:
        price = meta.get("regularMarketPrice")
        if price is None:
            return None
        closes = [float(price)]
    last = float(meta.get("regularMarketPrice") or closes[-1])
    prev = float(closes[-2]) if len(closes) >= 2 else float(meta.get("chartPreviousClose") or last)
    five_d_ago = float(closes[-6]) if len(closes) >= 6 else prev
    peak_52w = max(highs + closes + [last])
    day_pct = ((last - prev) / prev * 100.0) if prev else 0.0
    five_d_pct = ((last - five_d_ago) / five_d_ago * 100.0) if five_d_ago else 0.0
    dd_pct = min(0.0, (last - peak_52w) / peak_52w * 100.0) if peak_52w else 0.0
    return {
        "last": last,
        "prev": prev,
        "peak52w": peak_52w,
        "dayPct": round(day_pct, 2),
        "fiveDPct": round(five_d_pct, 2),
        "ddPct": round(dd_pct, 1),
    }


def fetch_fred_series(series_id: str, tail_n: int = 90) -> list[tuple[str, float]]:
    url = f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}"
    text = http_get_text(url, timeout=14)
    rows: list[tuple[str, float]] = []
    reader = csv.reader(io.StringIO(text))
    next(reader, None)
    for row in reader:
        if len(row) >= 2 and row[1] not in ("", "."):
            try:
                rows.append((row[0], float(row[1])))
            except ValueError:
                continue
    return rows[-tail_n:]


def load_existing() -> dict[str, Any]:
    if SNAPSHOT_PATH.exists():
        try:
            existing = json.loads(SNAPSHOT_PATH.read_text(encoding="utf-8"))
            merged = json.loads(json.dumps(DEFAULT_SNAPSHOT))
            merged["peaks"].update(existing.get("peaks", {}))
            merged["market"].update(existing.get("market", {}))
            return merged
        except Exception:
            pass
    return json.loads(json.dumps(DEFAULT_SNAPSHOT))


def parse_float(val: str) -> float | None:
    val = (val or "").strip()
    if not val:
        return None
    return float(val)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--fed-cycle", default="")
    parser.add_argument("--spx-pe", default="")
    parser.add_argument("--cape", default="")
    parser.add_argument("--buffett", default="")
    parser.add_argument("--gs-panic", default="")
    parser.add_argument("--cn10y", default="")
    parser.add_argument("--hk-div", default="")
    parser.add_argument("--a-div", default="")
    parser.add_argument("--recession", default="")
    parser.add_argument("--mega-ipo", default="")
    parser.add_argument("--override-json", default="")
    args = parser.parse_args()

    now_utc = datetime.now(timezone.utc)
    now_cst = now_utc.astimezone(CST)

    snap = load_existing()
    m = snap["market"]
    peaks = snap["peaks"]
    m["month"] = now_cst.month

    sources: list[dict[str, str]] = []
    ok_sources = 0

    # 1. Yahoo Finance: US / HK / CN / Gold / Oil / VIX / TNX / Dow Theory
    yahoo_ok = 0
    spx_info = ndx_info = dji_info = djt_info = gold_info = btc_y_info = None
    yahoo_map = {
        "spx": "^GSPC",
        "ndx": "^NDX",
        "dji": "^DJI",
        "djt": "^DJT",
        "vix": "^VIX",
        "tnx": "^TNX",
        "gold": "GC=F",
        "oil": "CL=F",
        "sh": "000001.SS",
        "hsi": "^HSI",
        "hstech": "^HSTECH",
        "usdjpy": "JPY=X",
        "usdcny": "CNY=X",
        "btc_y": "BTC-USD",
    }
    fetched_y: dict[str, dict[str, Any]] = {}
    for k, sym in yahoo_map.items():
        try:
            info = fetch_yahoo_series(sym, "1y")
            if info:
                fetched_y[k] = info
                yahoo_ok += 1
        except Exception:
            continue

    if "spx" in fetched_y:
        spx_info = fetched_y["spx"]
        m["spx"] = round(spx_info["last"])
        peaks["spx"] = round(max(peaks.get("spx", 0), spx_info["peak52w"]), 1)
        m["spxDd"] = round(min(0.0, (spx_info["last"] - peaks["spx"]) / peaks["spx"] * 100.0), 1)
    if "ndx" in fetched_y:
        ndx_info = fetched_y["ndx"]
        m["ndx"] = round(ndx_info["last"])
        peaks["ndx"] = round(max(peaks.get("ndx", 0), ndx_info["peak52w"]), 1)
        m["ndxDd"] = round(min(0.0, (ndx_info["last"] - peaks["ndx"]) / peaks["ndx"] * 100.0), 1)
        m["ndxDay"] = ndx_info["dayPct"]
    if "vix" in fetched_y:
        m["vix"] = round(fetched_y["vix"]["last"], 1)
        # Approximate GS Panic (0-10) smoothly from VIX if user didn't override
        v = m["vix"]
        m["gsPanic"] = round(max(1.0, min(10.0, (v - 11.0) / 2.6)), 1)
    if "tnx" in fetched_y:
        # ^TNX on Yahoo is already in percent (e.g. 4.52)
        tnx = fetched_y["tnx"]["last"]
        if tnx > 20:
            tnx = tnx / 10.0
        m["us10y"] = round(tnx, 2)
    if "gold" in fetched_y:
        gold_info = fetched_y["gold"]
        m["gold"] = round(gold_info["last"])
    if "oil" in fetched_y:
        m["oil"] = round(fetched_y["oil"]["last"], 1)
    if "sh" in fetched_y:
        m["sh"] = round(fetched_y["sh"]["last"])
    if "hsi" in fetched_y:
        m["hsi"] = round(fetched_y["hsi"]["last"])
    if "hstech" in fetched_y:
        m["hstech"] = round(fetched_y["hstech"]["last"])
    if "usdjpy" in fetched_y:
        m["usdjpy"] = round(fetched_y["usdjpy"]["last"], 1)
    if "usdcny" in fetched_y:
        m["usdcny"] = round(fetched_y["usdcny"]["last"], 2)
    if "btc_y" in fetched_y:
        btc_y_info = fetched_y["btc_y"]
        peaks["btc"] = round(max(peaks.get("btc", 0), btc_y_info["peak52w"]), 1)

    # Auto-detect Dow Theory (DJI vs Original 20-stock ^DJT)
    if "dji" in fetched_y and "djt" in fetched_y:
        dji_info, djt_info = fetched_y["dji"], fetched_y["djt"]
        if dji_info["ddPct"] >= -2.5 and djt_info["ddPct"] >= -2.5:
            m["dowTheory"] = "confirm_bull"
        elif dji_info["ddPct"] >= -3.0 and djt_info["ddPct"] <= -8.0:
            m["dowTheory"] = "divergence"
        else:
            m["dowTheory"] = "neutral"

    # Auto-detect Crisis Half-Time (Gold vs SPX 5-day correlation)
    if spx_info and gold_info:
        s5, g5 = spx_info["fiveDPct"], gold_info["fiveDPct"]
        if s5 <= -3.0 and g5 <= -2.0:
            m["goldStock"] = "both_drop"
        elif s5 <= -2.5 and g5 >= 1.5:
            m["goldStock"] = "stock_drop_gold_up"
        elif m["us10y"] >= 4.5 and g5 >= 2.0:
            m["goldStock"] = "gold_defies_rates"
        else:
            m["goldStock"] = "normal"

    if yahoo_ok > 0:
        ok_sources += 1
        sources.append({
            "name": "Yahoo Finance (美/港/A/金/油/道氏)",
            "status": "ok",
            "detail": f"同步 {yahoo_ok}/{len(yahoo_map)} 个标的 @ {now_cst.strftime('%m-%d %H:%M')}",
        })
    else:
        sources.append({
            "name": "Yahoo Finance (美/港/A/金/油/道氏)",
            "status": "err",
            "detail": "本轮抓取超时，保留上次有效快照",
        })

    # 2. FRED Official CSV: HY OAS, T10Y2Y, DGS10, DFF
    fred_ok = 0
    try:
        hy = fetch_fred_series("BAMLH0A0HYM2", 10)
        if hy:
            m["hyOas"] = round(hy[-1][1] * 100)
            fred_ok += 1
    except Exception:
        pass
    try:
        curve = fetch_fred_series("T10Y2Y", 65)
        if curve:
            latest_sp = curve[-1][1]
            was_inverted = any(v < 0 for _, v in curve[:-5])
            if latest_sp < 0:
                m["yieldCurve"] = "inverted"
            elif latest_sp >= 0 and was_inverted and latest_sp <= 0.45:
                m["yieldCurve"] = "uninverted"
            else:
                m["yieldCurve"] = "normal"
            fred_ok += 1
    except Exception:
        pass
    try:
        dgs10 = fetch_fred_series("DGS10", 5)
        if dgs10 and "tnx" not in fetched_y:
            m["us10y"] = round(dgs10[-1][1], 2)
            fred_ok += 1
    except Exception:
        pass
    try:
        dff = fetch_fred_series("DFF", 120)
        if len(dff) >= 30:
            diff_ff = dff[-1][1] - dff[0][1]
            if diff_ff >= 0.20:
                m["fedCycle"] = "hiking"
            elif diff_ff <= -0.20:
                m["fedCycle"] = "cutting"
            else:
                m["fedCycle"] = "pause"
            fred_ok += 1
    except Exception:
        pass

    if fred_ok > 0:
        ok_sources += 1
        sources.append({
            "name": "圣路易斯联储 FRED (利差/曲线/利率)",
            "status": "ok",
            "detail": f"HY OAS {m['hyOas']}bp · 曲线 {m['yieldCurve']} · 联邦周期 {m['fedCycle']}",
        })
    else:
        sources.append({
            "name": "圣路易斯联储 FRED (利差/曲线/利率)",
            "status": "err",
            "detail": "本轮抓取失败，保留上次有效快照",
        })

    # 3. Eastmoney Push2: A-share total turnover (trillion RMB) + SH/HSI backup
    em_ok = False
    try:
        em_url = (
            "https://push2.eastmoney.com/api/qt/ulist.np/get"
            "?fltt=2&invt=2&fields=f2,f3,f6,f12&secids=1.000001,0.399001,100.HSI,124.HSTECH"
        )
        em = http_get_json(em_url, timeout=10)
        diff = em.get("data", {}).get("diff") or []
        sh_amt = sz_amt = 0.0
        for item in diff:
            code = str(item.get("f12", ""))
            if code == "000001":
                if isinstance(item.get("f2"), (int, float)):
                    m["sh"] = round(item["f2"])
                sh_amt = float(item.get("f6") or 0)
            elif code == "399001":
                sz_amt = float(item.get("f6") or 0)
            elif code == "HSI" and isinstance(item.get("f2"), (int, float)):
                m["hsi"] = round(item["f2"])
            elif code == "HSTECH" and isinstance(item.get("f2"), (int, float)):
                m["hstech"] = round(item["f2"])
        if sh_amt + sz_amt > 1e11:
            m["cnVol"] = round((sh_amt + sz_amt) / 1e12, 2)
        em_ok = bool(diff)
    except Exception:
        pass

    if em_ok:
        ok_sources += 1
        sources.append({
            "name": "东方财富 Push2 (A股成交额/港指)",
            "status": "ok",
            "detail": f"上证 {m['sh']} · 两市成交额 {m['cnVol']}万亿",
        })
    else:
        sources.append({
            "name": "东方财富 Push2 (A股成交额/港指)",
            "status": "err",
            "detail": "海外节点偶发限流，已保留历史/Yahoo值",
        })

    # 4. Crypto Spot + BTC.D + Perpetual Funding Rate (CoinGecko & Binance)
    crypto_ok = False
    try:
        cg = http_get_json(
            "https://api.coingecko.com/api/v3/simple/price?ids=bitcoin,ethereum&vs_currencies=usd&include_24hr_change=true",
            timeout=10,
        )
        if cg.get("bitcoin", {}).get("usd"):
            m["btc"] = round(float(cg["bitcoin"]["usd"]))
            peaks["btc"] = round(max(peaks.get("btc", 0), float(m["btc"])), 1)
            m["btcDd"] = round(min(0.0, (m["btc"] - peaks["btc"]) / peaks["btc"] * 100.0), 1)
            crypto_ok = True
        if cg.get("ethereum", {}).get("usd"):
            m["eth"] = round(float(cg["ethereum"]["usd"]))
    except Exception:
        pass

    try:
        glb = http_get_json("https://api.coingecko.com/api/v3/global", timeout=10)
        btcd = glb.get("data", {}).get("market_cap_percentage", {}).get("btc")
        if isinstance(btcd, (int, float)):
            m["btcd"] = round(float(btcd), 1)
            crypto_ok = True
    except Exception:
        pass

    try:
        prem = http_get_json("https://fapi.binance.com/fapi/v1/premiumIndex?symbol=BTCUSDT", timeout=10)
        fr = prem.get("lastFundingRate")
        if fr is not None:
            m["funding"] = round(float(fr) * 100.0, 4)
            crypto_ok = True
        if not crypto_ok and prem.get("markPrice"):
            m["btc"] = round(float(prem["markPrice"]))
            crypto_ok = True
    except Exception:
        pass

    # Auto-detect BTC leading top/bottom relative to SPX
    if m["btcDd"] <= -18.0 and m["spxDd"] >= -4.0:
        m["btcLead"] = "lead_top"
    elif btc_y_info and spx_info and spx_info["fiveDPct"] <= -2.5 and btc_y_info["fiveDPct"] >= 1.5:
        m["btcLead"] = "lead_bottom"
    else:
        m["btcLead"] = "sync"

    if crypto_ok:
        ok_sources += 1
        sources.append({
            "name": "CoinGecko / Binance (BTC/ETH/费率)",
            "status": "ok",
            "detail": f"BTC ${m['btc']:,} · BTC.D {m['btcd']}% · 费率 {m['funding']:.3f}%",
        })
    else:
        sources.append({
            "name": "CoinGecko / Binance (BTC/ETH/费率)",
            "status": "err",
            "detail": "本轮限流，保留上次快照值",
        })

    # 5. Alternative.me Crypto Fear & Greed
    fng_ok = False
    try:
        fng = http_get_json("https://api.alternative.me/fng/?limit=1", timeout=10)
        val = int(fng["data"][0]["value"])
        m["cryptoFng"] = val
        fng_ok = True
    except Exception:
        pass

    if fng_ok:
        ok_sources += 1
        sources.append({
            "name": "Alternative.me (加密恐慌贪婪)",
            "status": "ok",
            "detail": f"指数 = {m['cryptoFng']} / 100",
        })
    else:
        sources.append({
            "name": "Alternative.me (加密恐慌贪婪)",
            "status": "err",
            "detail": "本轮抓取失败，保留上次快照",
        })

    # 6. Frankfurter FX backup
    fx_ok = False
    try:
        fx = http_get_json("https://api.frankfurter.app/latest?from=USD&to=CNY,JPY", timeout=10)
        rates = fx.get("rates", {})
        if rates.get("CNY"):
            m["usdcny"] = round(float(rates["CNY"]), 2)
            fx_ok = True
        if rates.get("JPY"):
            m["usdjpy"] = round(float(rates["JPY"]), 1)
            fx_ok = True
    except Exception:
        pass

    if fx_ok:
        ok_sources += 1
        sources.append({
            "name": "Frankfurter (外汇官方参考汇率)",
            "status": "ok",
            "detail": f"USD/CNY {m['usdcny']} · USD/JPY {m['usdjpy']}",
        })
    else:
        sources.append({
            "name": "Frankfurter (外汇官方参考汇率)",
            "status": "err",
            "detail": "本轮抓取失败，沿用 Yahoo/历史汇率",
        })

    # Apply Manual workflow_dispatch Overrides (highest precedence)
    if args.fed_cycle in ("hiking", "pause", "cutting"):
        m["fedCycle"] = args.fed_cycle
    if args.recession in ("no", "warning", "yes"):
        m["recession"] = args.recession
    if args.mega_ipo in ("no", "pre5", "post3"):
        m["megaIpo"] = args.mega_ipo
    for cli_val, key in [
        (args.spx_pe, "spxPe"),
        (args.cape, "cape"),
        (args.buffett, "buffett"),
        (args.gs_panic, "gsPanic"),
        (args.cn10y, "cn10y"),
        (args.hk_div, "hkDiv"),
        (args.a_div, "aDiv"),
    ]:
        parsed = parse_float(cli_val)
        if parsed is not None:
            m[key] = parsed

    if args.override_json.strip():
        try:
            extra = json.loads(args.override_json)
            if isinstance(extra, dict):
                m.update(extra)
        except Exception as exc:
            print(f"[WARN] Invalid override_json ignored: {exc}")

    snap["meta"] = {
        "updatedAtUtc": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "updatedAtCst": now_cst.strftime("%Y-%m-%d %H:%M CST"),
        "generator": "scripts/update_data.py",
        "successSources": ok_sources,
        "totalSources": 6,
    }
    snap["sources"] = sources

    SNAPSHOT_PATH.parent.mkdir(parents=True, exist_ok=True)
    SNAPSHOT_PATH.write_text(
        json.dumps(snap, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    print(f"Snapshot updated: {snap['meta']['updatedAtCst']} ({ok_sources}/6 sources OK)")


if __name__ == "__main__":
    main()
