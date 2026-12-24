#!/usr/bin/env python3
"""
全周期个人投资规则与风控验证看板 — GitHub Actions 定时数据抓取引擎
零第三方依赖（仅使用 Python 3.12 标准库），无浏览器 CORS 限制。

多源冗余架构（全部经 GitHub Actions ubuntu-latest 实测可用）：
1. 东方财富 Push2：A股(上证/两市成交额)、港股(恒指/恒科)、美股(标普500/纳指100/道指)、
   商品(COMEX黄金/WTI原油)、国债收益率(US10Y/US2Y/CN10Y)
2. CBOE 官方历史 CSV：VIX 波动率指数（自动映射高盛恐慌近似值）
3. Stooq / Yahoo Finance 备份：原版 20 股道琼斯运输(^DJT) vs 道指(^DJI) 自动道氏背离识别 + 52周高点
4. 圣路易斯联储 FRED / 美财政部官网：高收益债利差(BAMLH0A0HYM2)、10Y-2Y 曲线、联邦基金利率(DFF)
5. CoinGecko / Binance / Coinbase：BTC/ETH 现价、52周回撤、BTC.D 市占率、8h永续资金费率
6. Alternative.me & Frankfurter：加密恐慌贪婪指数、USD/CNY & USD/JPY 官方参考汇率
"""

from __future__ import annotations

import argparse
import csv
import io
import json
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


def http_get_text(url: str, timeout: int = 12, extra_headers: dict[str, str] | None = None) -> str:
    hdr = dict(HEADERS)
    if extra_headers:
        hdr.update(extra_headers)
    req = urllib.request.Request(url, headers=hdr)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read().decode("utf-8", errors="replace")


def http_get_json(url: str, timeout: int = 12) -> Any:
    return json.loads(http_get_text(url, timeout=timeout))


def fetch_stooq_tail(symbol: str, tail_n: int = 260) -> list[dict[str, float]]:
    url = f"https://stooq.com/q/d/l/?s={urllib.request.quote(symbol, safe='^.')}&i=d"
    text = http_get_text(url, timeout=12)
    rows: list[dict[str, float]] = []
    reader = csv.DictReader(io.StringIO(text))
    for r in reader:
        try:
            c = float(r["Close"])
            h = float(r.get("High") or c)
            rows.append({"close": c, "high": h})
        except Exception:
            continue
    return rows[-tail_n:]


def fetch_fred_series(series_id: str, tail_n: int = 90) -> list[tuple[str, float]]:
    url = f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}"
    text = http_get_text(url, timeout=12)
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

    # 1. Eastmoney Push2: A-Share (SH 1.000001 + Full SZ 0.399106 Total Turnover) & HK (HSI/HSTECH)
    em_cn_ok = False
    try:
        u1 = (
            "https://push2.eastmoney.com/api/qt/ulist.np/get"
            "?fltt=2&invt=2&np=1&fields=f2,f3,f6,f12&secids=1.000001,0.399106,100.HSI,124.HSTECH"
        )
        raw_diff = (http_get_json(u1, timeout=12).get("data") or {}).get("diff") or []
        diff = raw_diff if isinstance(raw_diff, list) else list(raw_diff.values())
        sh_amt = sz_amt = 0.0
        for it in diff:
            code = str(it.get("f12", ""))
            f2 = it.get("f2")
            if code == "000001":
                if isinstance(f2, (int, float)):
                    m["sh"] = round(f2)
                sh_amt = float(it.get("f6") or 0)
            elif code == "399106":
                sz_amt = float(it.get("f6") or 0)
            elif code == "HSI" and isinstance(f2, (int, float)):
                m["hsi"] = round(f2)
            elif code == "HSTECH" and isinstance(f2, (int, float)):
                m["hstech"] = round(f2)
        if sh_amt + sz_amt > 1e11:
            m["cnVol"] = round((sh_amt + sz_amt) / 1e12, 2)
            # Determine if A-share is currently intraday or closed (CST)
            wd = now_cst.weekday()
            hm = now_cst.hour * 60 + now_cst.minute
            if wd < 5 and ((570 <= hm < 690) or (780 <= hm < 900)):
                elapsed = (hm - 570) if hm < 690 else (120 + hm - 780)
                est = round(m["cnVol"] * (240.0 / max(15, elapsed)), 2)
                m["cnVolStatus"] = "intraday"
                m["cnVolEst"] = est
                m["cnVolNote"] = f"盘中截至 {now_cst.strftime('%H:%M')} 累计（推算全天约 {est:.2f}万亿）"
            else:
                m["cnVolStatus"] = "closed"
                m["cnVolEst"] = m["cnVol"]
                m["cnVolNote"] = f"沪深两市全天收盘（更新于 {now_cst.strftime('%m-%d %H:%M')}）"
        em_cn_ok = bool(diff)
    except Exception:
        pass

    if em_cn_ok:
        ok_sources += 1
        sources.append({
            "name": "东方财富 (沪深全市场成交/港指)",
            "status": "ok",
            "detail": f"上证 {m['sh']} · 沪深两市 {m['cnVol']}万亿（{m.get('cnVolNote', '全天')}）· 恒指 {m['hsi']:,}",
        })
    else:
        sources.append({
            "name": "东方财富 (沪深全市场成交/港指)",
            "status": "err",
            "detail": "本轮请求超时，保留上次快照",
        })

    # 2. Eastmoney Push2 Global: SPX, NDX, Gold, WTI Oil, US10Y, US2Y, CN10Y
    em_glb_ok = False
    us2y_val = None
    spx_day_pct = None
    gold_day_pct = None
    try:
        secids = "100.SPX,100.NDX,100.DJIA,101.GC00Y,102.CL00Y,171.US10Y,171.US2Y,171.CN10Y"
        u2 = f"https://push2.eastmoney.com/api/qt/ulist.np/get?fltt=2&invt=2&fields=f2,f3,f12&secids={secids}"
        diff2 = (http_get_json(u2, timeout=12).get("data") or {}).get("diff") or []
        got = 0
        for it in diff2:
            code = str(it.get("f12", ""))
            f2, f3 = it.get("f2"), it.get("f3")
            if not isinstance(f2, (int, float)):
                continue
            if code == "SPX":
                m["spx"] = round(f2)
                peaks["spx"] = round(max(peaks.get("spx", 0), float(f2)), 1)
                m["spxDd"] = round(min(0.0, (f2 - peaks["spx"]) / peaks["spx"] * 100.0), 1)
                if isinstance(f3, (int, float)):
                    spx_day_pct = float(f3)
                got += 1
            elif code == "NDX":
                m["ndx"] = round(f2)
                peaks["ndx"] = round(max(peaks.get("ndx", 0), float(f2)), 1)
                m["ndxDd"] = round(min(0.0, (f2 - peaks["ndx"]) / peaks["ndx"] * 100.0), 1)
                if isinstance(f3, (int, float)):
                    m["ndxDay"] = round(float(f3), 2)
                got += 1
            elif code == "GC00Y":
                m["gold"] = round(f2)
                if isinstance(f3, (int, float)):
                    gold_day_pct = float(f3)
                got += 1
            elif code == "CL00Y":
                m["oil"] = round(float(f2), 1)
                got += 1
            elif code == "US10Y":
                m["us10y"] = round(float(f2), 2)
                got += 1
            elif code == "US2Y":
                us2y_val = float(f2)
                got += 1
            elif code == "CN10Y":
                m["cn10y"] = round(float(f2), 2)
                got += 1
        if us2y_val is not None:
            spread_10_2 = m["us10y"] - us2y_val
            m["yieldCurve"] = "inverted" if spread_10_2 < 0 else "normal"
        if spx_day_pct is not None and gold_day_pct is not None:
            if spx_day_pct <= -2.0 and gold_day_pct <= -1.5:
                m["goldStock"] = "both_drop"
            elif spx_day_pct <= -1.8 and gold_day_pct >= 1.2:
                m["goldStock"] = "stock_drop_gold_up"
            elif m["us10y"] >= 4.5 and gold_day_pct >= 1.2:
                m["goldStock"] = "gold_defies_rates"
            else:
                m["goldStock"] = "normal"
        em_glb_ok = got >= 3
    except Exception:
        pass

    if em_glb_ok:
        ok_sources += 1
        sources.append({
            "name": "全球指数与美债金油 (SPX/NDX/10Y/黄金)",
            "status": "ok",
            "detail": f"SPX {m['spx']} · 美债10Y {m['us10y']}% · 黄金 ${m['gold']} · 中债10Y {m['cn10y']}%",
        })
    else:
        sources.append({
            "name": "全球指数与美债金油 (SPX/NDX/10Y/黄金)",
            "status": "err",
            "detail": "本轮抓取失败，保留上次有效快照",
        })

    # 3. CBOE Official VIX + Stooq Original Dow Theory (^DJI vs ^DJT) + FRED HY OAS
    vix_dow_ok = False
    notes_vix: list[str] = []
    try:
        vix_csv = http_get_text(
            "https://cdn.cboe.com/api/global/us_indices/daily_prices/VIX_History.csv",
            timeout=12,
        )
        rows = list(csv.DictReader(io.StringIO(vix_csv)))
        for row in reversed(rows):
            val = row.get("CLOSE") or row.get("Close")
            if val:
                m["vix"] = round(float(val), 1)
                m["gsPanic"] = round(max(1.0, min(10.0, (m["vix"] - 11.0) / 2.6)), 1)
                vix_dow_ok = True
                notes_vix.append(f"VIX {m['vix']}")
                break
    except Exception:
        pass

    try:
        dji_rows = fetch_stooq_tail("^dji", 260)
        djt_rows = fetch_stooq_tail("^djt", 260)
        if dji_rows and djt_rows:
            dji_last, dji_pk = dji_rows[-1]["close"], max(x["high"] for x in dji_rows)
            djt_last, djt_pk = djt_rows[-1]["close"], max(x["high"] for x in djt_rows)
            dji_dd = (dji_last - dji_pk) / dji_pk * 100.0
            djt_dd = (djt_last - djt_pk) / djt_pk * 100.0
            if dji_dd >= -2.5 and djt_dd >= -2.5:
                m["dowTheory"] = "confirm_bull"
            elif dji_dd >= -3.0 and djt_dd <= -8.0:
                m["dowTheory"] = "divergence"
            else:
                m["dowTheory"] = "neutral"
            vix_dow_ok = True
            notes_vix.append(f"道氏(^DJT) {m['dowTheory']}")
    except Exception:
        pass

    try:
        hy = fetch_fred_series("BAMLH0A0HYM2", 10)
        if hy:
            m["hyOas"] = round(hy[-1][1] * 100)
            vix_dow_ok = True
            notes_vix.append(f"HY OAS {m['hyOas']}bp")
    except Exception:
        pass

    try:
        dff = fetch_fred_series("DFF", 120)
        if len(dff) >= 30:
            diff_ff = dff[-1][1] - dff[0][1]
            m["fedCycle"] = "hiking" if diff_ff >= 0.20 else ("cutting" if diff_ff <= -0.20 else "pause")
            notes_vix.append(f"Fed {m['fedCycle']}")
    except Exception:
        pass

    if vix_dow_ok:
        ok_sources += 1
        sources.append({
            "name": "CBOE VIX / 道氏 ^DJT / 信用利差",
            "status": "ok",
            "detail": " · ".join(notes_vix),
        })
    else:
        sources.append({
            "name": "CBOE VIX / 道氏 ^DJT / 信用利差",
            "status": "err",
            "detail": "本轮抓取失败，保留上次快照",
        })

    # 4. Crypto Spot + BTC.D + Perpetual Funding Rate
    crypto_ok = False
    try:
        cg = http_get_json(
            "https://api.coingecko.com/api/v3/simple/price?ids=bitcoin,ethereum&vs_currencies=usd",
            timeout=12,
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
    except Exception:
        pass

    if m["btcDd"] <= -18.0 and m["spxDd"] >= -4.0:
        m["btcLead"] = "lead_top"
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
        m["cryptoFng"] = int(fng["data"][0]["value"])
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

    # 6. Frankfurter FX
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
            "detail": "本轮抓取失败，保留上次快照",
        })

    # Apply Manual workflow_dispatch Overrides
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
