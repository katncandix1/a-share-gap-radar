#!/usr/bin/env python3
"""
A股未补上涨缺口雷达 · 盘中每30分钟 & 收盘自动更新脚本（同花顺官方 Financial-API 实盘驱动）
核心栏目与数据输出：
  1. 缺口看板：全市场近20个交易日「标准A（未完全封闭）」跳空上涨缺口股（永久剔除全部 *ST/ST/退市股）
  2. 精选 (5只)：按当天收盘价（或盘中现价）可实际买入（严格剔除封死涨停股）、尾盘抢筹光头阳/N字反包突破+催化+业绩共振、第二天最有望大涨的 Top 5 金股（每日及每30min同步更新）
  3. 每日自选 (20只)：当日技术起爆+同花顺实时题材资金催化+业绩共振的 Top 20 关注股（每日及每30min同步更新）
  4. 历史自选归档：自动持久化保存并滚动展示「昨日自选」「前日自选」「3日自选」「4日自选」「5日自选」（各20只），并跟踪入选后累计表现
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import math
import os
import re
import subprocess
import threading
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

BASE_URL = "https://fuyao.aicubes.cn"
SH_TZ = timezone(timedelta(hours=8))

GAP_CANDIDATES_SQL = """
WITH mkt_cal AS (
    SELECT
        date,
        ROW_NUMBER() OVER (ORDER BY date DESC) AS mkt_rn
    FROM (SELECT DISTINCT date FROM v_daily_qfq)
    ORDER BY date DESC
    LIMIT 135
),
bars AS (
    SELECT
        k.thscode,
        k.date,
        c.mkt_rn,
        k.open,
        k.high,
        k.low,
        k.close,
        k.volume,
        k.turnover,
        LAG(k.high) OVER (PARTITION BY k.thscode ORDER BY k.date ASC) AS prev_high,
        MIN(k.low) OVER (
            PARTITION BY k.thscode
            ORDER BY k.date ASC
            ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING
        ) AS future_min_low
    FROM v_daily_qfq k
    JOIN mkt_cal c ON c.date = k.date
    WHERE k.volume > 0 AND k.open > 0 AND k.close > 0
),
active_today AS (
    SELECT b.thscode
    FROM bars b
    LEFT JOIN v_symbol s ON s.thscode = b.thscode
    WHERE b.mkt_rn = 1
      AND s.name IS NOT NULL
      AND UPPER(s.name) NOT LIKE '%ST%'
      AND s.name NOT LIKE '%ＳＴ%'
      AND s.name NOT LIKE '%退%'
),
gap_stocks AS (
    SELECT DISTINCT b.thscode
    FROM bars b
    JOIN active_today a ON a.thscode = b.thscode
    WHERE b.mkt_rn <= 20
      AND b.low > b.prev_high + 1e-6
      AND (b.future_min_low IS NULL OR b.future_min_low > b.prev_high + 1e-6)
)
SELECT
    b.thscode,
    COALESCE(s.name, b.thscode) AS name,
    CAST(b.date AS VARCHAR) AS date_str,
    ROUND(b.open, 2) AS o,
    ROUND(b.high, 2) AS h,
    ROUND(b.low, 2) AS l,
    ROUND(b.close, 2) AS c,
    ROUND(b.volume / 1e4, 1) AS vol_wan_shares,
    ROUND(b.turnover / 1e8, 2) AS amt_yi
FROM bars b
JOIN gap_stocks g ON g.thscode = b.thscode
LEFT JOIN v_symbol s ON s.thscode = b.thscode
ORDER BY b.thscode, b.date ASC;
"""


def is_st_or_delisting(name: str | None) -> bool:
    if not name:
        return True
    norm = unicodedata.normalize("NFKC", name).upper().strip()
    return ("ST" in norm) or ("退" in norm)


def limit_up_threshold_pct(thscode: str) -> float:
    if thscode.startswith(("30", "68")):
        return 19.3
    if thscode.startswith(("8", "4", "9")):
        return 28.5
    return 9.55


def load_api_key() -> str:
    env_val = os.environ.get("HITHINK_FINANCE_API_KEY", "").strip()
    if env_val:
        return env_val
    cred_file = Path.home() / ".config" / "hithink-finance" / "credentials.env"
    if cred_file.exists():
        for line in cred_file.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line.startswith("HITHINK_FINANCE_API_KEY="):
                return line.split("=", 1)[1].strip().strip('"').strip("'")
    return ""


_rate_lock = threading.Lock()
_last_call = 0.0


def api_get(path: str, params: dict[str, Any] | None, api_key: str, min_gap: float = 0.12) -> Any:
    global _last_call
    qs = urllib.parse.urlencode(params) if params else ""
    url = f"{BASE_URL}{path}?{qs}" if qs else f"{BASE_URL}{path}"
    req = urllib.request.Request(url, headers={"X-api-key": api_key, "Accept": "application/json"})

    for attempt in range(5):
        with _rate_lock:
            now = time.monotonic()
            wait = min_gap - (now - _last_call)
            if wait > 0:
                time.sleep(wait)
            _last_call = time.monotonic()
        try:
            with urllib.request.urlopen(req, timeout=22) as resp:
                body = json.loads(resp.read().decode("utf-8"))
                code = body.get("code")
                if code == 0:
                    return body.get("data")
                if code == 4001 and body.get("message") != "daily_limited":
                    with _rate_lock:
                        _last_call = max(_last_call, time.monotonic() + 1.2 * (attempt + 1))
                    time.sleep(1.2 * (attempt + 1))
                    continue
                if code in (1002, 1003, 3001, 3002, 3004):
                    return None
                raise RuntimeError(f"API {path} failed: code={code} msg={body.get('message')}")
        except urllib.error.HTTPError as exc:
            if exc.code in (429, 502, 503, 504) and attempt < 4:
                with _rate_lock:
                    _last_call = max(_last_call, time.monotonic() + 1.5 * (attempt + 1))
                time.sleep(1.5 * (attempt + 1))
                continue
            raise
        except (urllib.error.URLError, TimeoutError):
            if attempt < 4:
                time.sleep(1.2 * (attempt + 1))
                continue
            raise
    raise RuntimeError(f"Retries exhausted for {path}")


def supplement_today_snapshot_if_needed(
    db_path: Path,
    api_key: str,
    force_refresh: bool = False,
) -> tuple[str, str]:
    import duckdb
    from marketdb.calculations.adjustment import rebuild_adjustment_factors
    from marketdb.schema import rebuild_views

    probe = api_get("/api/a-share/prices/snapshot", {"limit": 1, "offset": 0}, api_key)
    ts_ms = (probe or {}).get("timestamp")
    if not ts_ms:
        return "", "live"
    snap_dt = datetime.fromtimestamp(ts_ms / 1000, tz=SH_TZ)
    snap_date = snap_dt.date()
    stamp_str = snap_dt.strftime("%Y-%m-%d %H:%M:%S")
    hm = snap_dt.hour * 100 + snap_dt.minute
    session_mode = "intraday" if (915 <= hm < 1500) else "live"

    con = duckdb.connect(str(db_path))
    max_row = con.execute("SELECT MAX(date) FROM raw_kline_daily").fetchone()
    local_max: date | None = max_row[0] if max_row else None

    need_upsert = False
    if local_max is None or snap_date > local_max:
        need_upsert = True
    elif snap_date == local_max and (force_refresh or session_mode == "intraday"):
        snap_cnt = con.execute(
            "SELECT COUNT(*) FROM raw_kline_daily WHERE date = ? AND source_batch_id LIKE 'snapshot-%'",
            [snap_date],
        ).fetchone()[0]
        if force_refresh or snap_cnt > 0:
            need_upsert = True

    if not need_upsert:
        con.close()
        return stamp_str, session_mode

    cal_data = api_get("/api/a-share/calendar/trading-days", None, api_key)
    trading_dates = {
        datetime.strptime(str(x["date"]), "%Y%m%d").date()
        for x in ((cal_data or {}).get("item") or [])
        if x.get("date")
    }
    if trading_dates and snap_date not in trading_dates:
        con.close()
        return str(local_max or snap_date), "live"

    print(
        f"[Snapshot Sync] Refreshing full-market snapshot for {snap_date} ({stamp_str}, mode={session_mode})...",
        flush=True,
    )
    all_rows: list[tuple[Any, ...]] = []
    offset = 0
    page_size = 500
    batch_id = f"snapshot-{snap_date.isoformat()}"

    while True:
        data = api_get("/api/a-share/prices/snapshot", {"limit": page_size, "offset": offset}, api_key, min_gap=0.10)
        items = (data or {}).get("item") or []
        if not items:
            break
        for it in items:
            vol = float(it.get("volume") or 0)
            o = float(it.get("open_price") or 0)
            h = float(it.get("high_price") or 0)
            l = float(it.get("low_price") or 0)
            c = float(it.get("last_price") or 0)
            amt = float(it.get("turnover") or 0)
            if vol > 0 and o > 0 and c > 0 and l > 0:
                all_rows.append((it["thscode"], snap_date, o, h, l, c, vol, amt, "CNY", "1d", "none", batch_id))
        offset += len(items)
        total = int((data or {}).get("total") or 0)
        if total and offset >= total:
            break

    if all_rows:
        import pandas as pd

        df_snap = pd.DataFrame(
            all_rows,
            columns=[
                "thscode", "date", "open", "high", "low", "close",
                "volume", "turnover", "currency", "interval", "adjusted", "source_batch_id",
            ],
        )
        con.execute("DELETE FROM raw_kline_daily WHERE date = ? AND source_batch_id LIKE 'snapshot-%'", [snap_date])
        con.register("tmp_snap_df", df_snap)
        con.execute("INSERT OR REPLACE INTO raw_kline_daily SELECT * FROM tmp_snap_df")
        con.unregister("tmp_snap_df")
        rebuild_adjustment_factors(con)
        rebuild_views(con)
        print(f"[Snapshot Sync] Upserted {len(all_rows)} active A-shares for {snap_date} and rebuilt QFQ views.", flush=True)

    con.close()
    return stamp_str, session_mode


def load_or_sync_sector_map(cache_file: Path, api_key: str, max_age_days: int = 7) -> tuple[dict[str, str], dict[str, str]]:
    if cache_file.exists():
        age_sec = time.time() - cache_file.stat().st_mtime
        if age_sec < max_age_days * 86400:
            cached = json.loads(cache_file.read_text(encoding="utf-8"))
            if cached.get("stock_to_sector"):
                return cached["stock_to_sector"], cached["sector_names"]

    data = api_get("/api/a-share-index/catalog/ths-index-list", {"tag": "industry"}, api_key)
    all_items = (data or {}).get("item") or []
    items = [sec for sec in all_items if str(sec.get("thscode", "")).startswith("881")] or all_items
    print(f"[Sector Sync] Syncing constituents for {len(items)} Tonghuashun 881xxx.TI industry indices (cached 7d)...")

    sector_names: dict[str, str] = {sec["thscode"]: sec["name"] for sec in items}
    stock_to_sector: dict[str, str] = {}

    def fetch_one(scode: str) -> tuple[str, list[str]]:
        cons = api_get("/api/a-share-index/constituents/ths-stock-list", {"thscode": scode}, api_key, min_gap=0.13)
        codes = [st["thscode"] for st in ((cons or {}).get("item") or []) if st.get("thscode")]
        return scode, codes

    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as ex:
        for scode, codes in ex.map(fetch_one, [sec["thscode"] for sec in items]):
            for c in codes:
                if c not in stock_to_sector:
                    stock_to_sector[c] = scode

    cache_file.parent.mkdir(parents=True, exist_ok=True)
    cache_file.write_text(
        json.dumps({"stock_to_sector": stock_to_sector, "sector_names": sector_names}, ensure_ascii=False),
        encoding="utf-8",
    )
    print(f"[Sector Sync] Mapped {len(stock_to_sector)} stocks across {len(sector_names)} Tonghuashun industries.")
    return stock_to_sector, sector_names


def fetch_sector_closes(
    sector_codes: list[str],
    sector_names: dict[str, str],
    dates: list[str],
    api_key: str,
    hist_cache_file: Path,
) -> dict[str, dict[str, Any]]:
    hist_end_date = dates[-2] if len(dates) >= 2 else dates[-1]
    raw_by_sec: dict[str, dict[str, float]] = {}

    if hist_cache_file.exists():
        try:
            cached = json.loads(hist_cache_file.read_text(encoding="utf-8"))
            if cached.get("start_date") == dates[0] and cached.get("hist_end_date") == hist_end_date:
                raw_by_sec = cached.get("raw_by_sec") or {}
        except Exception:
            raw_by_sec = {}

    missing_hist = [sc for sc in sector_codes if sc not in raw_by_sec]
    if missing_hist:
        start_dt = datetime.strptime(dates[0], "%Y-%m-%d").replace(tzinfo=SH_TZ)
        end_dt = datetime.strptime(dates[-1], "%Y-%m-%d").replace(hour=23, minute=59, tzinfo=SH_TZ)
        start_ms = int(start_dt.timestamp() * 1000)
        end_ms = int(end_dt.timestamp() * 1000)

        for i in range(0, len(missing_hist), 10):
            batch = missing_hist[i : i + 10]
            data = api_get(
                "/api/a-share-index/prices/historical-batch",
                {"thscodes": ",".join(batch), "interval": "1d", "start": start_ms, "end": end_ms},
                api_key,
            )
            for grp in (data or {}).get("item") or []:
                scode = grp["thscode"]
                by_date: dict[str, float] = {}
                for bar in grp.get("item") or []:
                    d_str = datetime.fromtimestamp(bar["date_ms"] / 1000, tz=SH_TZ).strftime("%Y-%m-%d")
                    by_date[d_str] = round(float(bar["close_price"]), 2)
                raw_by_sec[scode] = by_date

        hist_cache_file.parent.mkdir(parents=True, exist_ok=True)
        hist_cache_file.write_text(
            json.dumps(
                {"start_date": dates[0], "hist_end_date": hist_end_date, "raw_by_sec": raw_by_sec},
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )

    latest_d = dates[-1]
    for i in range(0, len(sector_codes), 50):
        batch = sector_codes[i : i + 50]
        snap = api_get("/api/a-share-index/prices/snapshot", {"thscodes": ",".join(batch)}, api_key)
        ts_ms = (snap or {}).get("timestamp")
        snap_d = datetime.fromtimestamp(ts_ms / 1000, tz=SH_TZ).strftime("%Y-%m-%d") if ts_ms else latest_d
        if snap_d == latest_d:
            for it in (snap or {}).get("item") or []:
                lp = float(it.get("last_price") or 0)
                if lp > 0:
                    raw_by_sec.setdefault(it["thscode"], {})[latest_d] = round(lp, 2)

    sectors_out: dict[str, dict[str, Any]] = {}
    for scode in sector_codes:
        by_date = raw_by_sec.get(scode) or {}
        if not by_date:
            continue
        aligned: list[float] = []
        last_val = next(iter(by_date.values()))
        for d_str in dates:
            if d_str in by_date:
                last_val = by_date[d_str]
            aligned.append(last_val)
        sectors_out[scode] = {
            "thscode": scode,
            "name": sector_names.get(scode, scode),
            "closes": aligned,
        }
    return sectors_out


def fetch_live_catalysts_and_capital(dates: list[str], api_key: str) -> dict[str, Any]:
    if not api_key:
        return {"anom": {}, "neg_anom": set(), "sky": {}, "hot": {}, "lu": {}, "lb": set(), "severe_mon": set(), "lhb": {}}

    anom_pos = api_get(
        "/api/a-share/special-data/anomaly-analysis-list",
        {"tag_codes": "LIMIT_UP,SHARP_RISE,RAPID_RALLY"},
        api_key,
    ) or {}
    anom_neg = api_get(
        "/api/a-share/special-data/anomaly-analysis-list",
        {"tag_codes": "LIMIT_DOWN,SHARP_FALL,RAPID_DECLINE"},
        api_key,
    ) or {}
    sky_d = api_get("/api/a-share/special-data/skyrocket-list", {"period": "day", "limit": 100}, api_key) or {}
    sky_h = api_get("/api/a-share/special-data/skyrocket-list", {"period": "hour", "limit": 100}, api_key) or {}
    hot_d = api_get("/api/a-share/special-data/hot-stock-list", {"period": "day", "limit": 100}, api_key) or {}
    lu_raw = api_get("/api/a-share/special-data/limit-up-pool", {"page": 1, "size": 200}, api_key) or {}
    lb_raw = api_get("/api/a-share/special-data/limit-break-pool", {"page": 1, "size": 200}, api_key) or {}
    mon_raw = api_get("/api/a-share/special-data/abnormal-monitor-list", {"state": "current", "page": 1, "size": 30}, api_key) or {}

    anom_map: dict[str, dict[str, Any]] = {}
    for x in anom_pos.get("item") or []:
        c = x.get("thscode")
        if c:
            anom_map[c] = x

    neg_anom_set = {x["thscode"] for x in (anom_neg.get("item") or []) if x.get("thscode")}

    sky_map: dict[str, dict[str, Any]] = {}
    for x in (sky_h.get("item") or []) + (sky_d.get("item") or []):
        c = x.get("thscode")
        if c and (c not in sky_map or int(x.get("rank") or 999) < int(sky_map[c].get("rank") or 999)):
            sky_map[c] = x

    hot_map = {x["thscode"]: x for x in (hot_d.get("item") or []) if x.get("thscode")}
    lu_map = {x["thscode"]: x for x in (lu_raw.get("item") or []) if x.get("thscode")}
    lb_set = {x["thscode"] for x in (lb_raw.get("item") or []) if x.get("thscode")}
    severe_mon_set = {
        x["thscode"]
        for x in (mon_raw.get("item") or [])
        if x.get("thscode") and x.get("monitor_type") in (1, 2)
    }

    lhb_map = _fetch_dragon_tiger_window(dates[-3:], api_key)

    return {
        "anom": anom_map,
        "neg_anom": neg_anom_set,
        "sky": sky_map,
        "hot": hot_map,
        "lu": lu_map,
        "lb": lb_set,
        "severe_mon": severe_mon_set,
        "lhb": lhb_map,
    }


def _fetch_dragon_tiger_window(date_list: list[str], api_key: str) -> dict[str, dict[str, Any]]:
    lhb_map: dict[str, dict[str, Any]] = {}
    for d_str in date_list:
        for btype in ("all", "org"):
            dt = api_get("/api/a-share/special-data/dragon-tiger-list", {"board_type": btype, "date": d_str}, api_key)
            if not dt:
                continue
            for it in dt.get("stock_items") or []:
                c = it.get("thscode")
                if not c:
                    continue
                cur = lhb_map.setdefault(
                    c,
                    {"date": d_str, "net_wan": 0.0, "org_net_wan": 0.0, "org_buy_num": 0, "reason": None, "concepts": []},
                )
                if d_str >= cur["date"]:
                    cur["date"] = d_str
                    if btype == "all" and it.get("net_value") is not None:
                        cur["net_wan"] = round(float(it.get("net_value") or 0) / 1e4, 1)
                    if it.get("org_net_value") is not None:
                        cur["org_net_wan"] = round(float(it.get("org_net_value") or 0) / 1e4, 1)
                    elif btype == "org" and it.get("net_value") is not None:
                        cur["org_net_wan"] = round(float(it.get("net_value") or 0) / 1e4, 1)
                    if it.get("org_buy_num"):
                        cur["org_buy_num"] = int(it["org_buy_num"])
                    if it.get("limit_reason"):
                        cur["reason"] = str(it["limit_reason"]).strip()
                    if it.get("concept_list"):
                        cur["concepts"] = [z["name"] for z in it["concept_list"] if z.get("name")][:3]
    return lhb_map


def fetch_historical_catalysts_for_date(target_date: str, window_dates_3d: list[str], api_key: str) -> dict[str, Any]:
    """Point-in-time historical catalysts (Limit-up themes, Limit-break traps, Hot-list history, Dragon-Tiger 3d) as of target_date."""
    if not api_key:
        return {"anom": {}, "neg_anom": set(), "sky": {}, "hot": {}, "lu": {}, "lb": set(), "severe_mon": set(), "lhb": {}}

    dt_sh = datetime.strptime(target_date, "%Y-%m-%d").replace(tzinfo=SH_TZ)
    date_ms = int(dt_sh.timestamp() * 1000)

    hot_raw = api_get("/api/a-share/special-data/hot-stock-list-history", {"date": target_date}, api_key) or {}
    lu_raw = api_get("/api/a-share/special-data/limit-up-pool", {"date_ms": date_ms, "page": 1, "size": 200}, api_key) or {}
    lb_raw = api_get("/api/a-share/special-data/limit-break-pool", {"date_ms": date_ms, "page": 1, "size": 200}, api_key) or {}
    lhb_map = _fetch_dragon_tiger_window(window_dates_3d, api_key)

    hot_map = {x["thscode"]: x for x in (hot_raw.get("item") or []) if x.get("thscode")}
    lu_map = {x["thscode"]: x for x in (lu_raw.get("item") or []) if x.get("thscode")}
    lb_set = {x["thscode"] for x in (lb_raw.get("item") or []) if x.get("thscode")}

    return {
        "anom": {},
        "neg_anom": set(),
        "sky": {},
        "hot": hot_map,
        "lu": lu_map,
        "lb": lb_set,
        "severe_mon": set(),
        "lhb": lhb_map,
    }


def fetch_valuations_batch(codes: list[str], api_key: str) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for i in range(0, len(codes), 100):
        batch = codes[i : i + 100]
        data = api_get("/api/a-share/valuations/snapshot", {"thscodes": ",".join(batch)}, api_key, min_gap=0.11)
        for it in (data or {}).get("item") or []:
            code = it.get("thscode")
            if not code:
                continue
            out[code] = {
                "name": it.get("name"),
                "pe_ttm": _safe_round(it.get("pe_ttm"), 2),
                "pe_mrq": _safe_round(it.get("pe_mrq"), 2),
                "pb_mrq": _safe_round(it.get("pb_mrq"), 2),
                "ps_ttm": _safe_round(it.get("ps_ttm"), 2),
                "pcf_ttm": _safe_round(it.get("pcf_ttm"), 2),
            }
    return out


def candidate_report_periods(ref_date: date) -> list[str]:
    y = ref_date.year
    m = ref_date.month
    if m >= 10:
        return [f"{y}-3", f"{y}-2"]
    if m >= 7:
        return [f"{y}-2", f"{y}-1"]
    if m >= 4:
        return [f"{y}-1", f"{y - 1}-4", f"{y - 1}-3"]
    return [f"{y - 1}-4", f"{y - 1}-3"]


def _safe_float(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        f = float(val)
        return f if math.isfinite(f) else None
    except (ValueError, TypeError):
        return None


def _safe_round(val: Any, ndigits: int = 2) -> float | None:
    f = _safe_float(val)
    return round(f, ndigits) if f is not None else None


def _parse_indicators_payload(data: dict[str, Any] | None, report: str) -> dict[str, Any] | None:
    if not data or not data.get("abilities"):
        return None
    flat: dict[str, float | None] = {}
    for ab in data.get("abilities") or []:
        for ind in ab.get("indicators") or []:
            idx_id = ind.get("index_id")
            if idx_id:
                flat[idx_id] = _safe_float(ind.get("value"))

    roe = flat.get("index_weighted_avg_roe")
    deduct_roe = flat.get("index_deduct_weighted_avg_roe")
    profit_yoy = (
        flat.get("calculate_parent_holder_net_profit_yoy_growth_ratio")
        if flat.get("calculate_parent_holder_net_profit_yoy_growth_ratio") is not None
        else flat.get("net_profit_yoy_growth_ratio")
    )
    rev_yoy = (
        flat.get("calculate_operating_income_yoy_growth_ratio")
        if flat.get("calculate_operating_income_yoy_growth_ratio") is not None
        else flat.get("operating_income_yoy_growth_ratio")
    )
    gross_margin = flat.get("sale_gross_margin")
    net_margin = flat.get("sale_net_interest_ratio")
    debt_ratio = flat.get("assets_debt_ratio")
    ocf_to_np = flat.get("net_profit_cash_content")

    if all(x is None for x in (roe, deduct_roe, profit_yoy, rev_yoy, gross_margin, net_margin)):
        return None

    y_str, q_str = report.split("-")
    rep_label = f"{y_str[-2:]}Q{q_str}"
    return {
        "report": report,
        "reportLabel": rep_label,
        "roe": _safe_round(roe, 2),
        "deductRoe": _safe_round(deduct_roe, 2),
        "profitYoy": _safe_round(profit_yoy, 2),
        "revYoy": _safe_round(rev_yoy, 2),
        "grossMargin": _safe_round(gross_margin, 2),
        "netMargin": _safe_round(net_margin, 2),
        "debtRatio": _safe_round(debt_ratio, 2),
        "ocfToNp": _safe_round(ocf_to_np, 1),
        "ts": int(time.time()),
    }


def load_or_fetch_financial_indicators(
    codes: list[str],
    ref_date: date,
    cache_file: Path,
    api_key: str,
    ttl_days: int = 10,
) -> dict[str, dict[str, Any]]:
    periods = candidate_report_periods(ref_date)
    primary_rep = periods[0]
    now_ts = time.time()

    cache: dict[str, dict[str, Any]] = {}
    if cache_file.exists():
        try:
            cache = json.loads(cache_file.read_text(encoding="utf-8"))
        except Exception:
            cache = {}

    to_fetch: list[str] = []
    for c in codes:
        entry = cache.get(c)
        if (
            entry
            and entry.get("report") in periods
            and (now_ts - float(entry.get("ts") or 0)) < ttl_days * 86400
        ):
            continue
        to_fetch.append(c)

    if to_fetch and api_key:
        print(
            f"[Fundamentals Sync] Fetching Tonghuashun {primary_rep} financial indicators for {len(to_fetch)} newly-entered stocks...",
            flush=True,
        )

        def fetch_one_fin(code: str) -> tuple[str, dict[str, Any]]:
            for rep in periods:
                raw = api_get("/api/a-share/financials/indicators", {"thscode": code, "report": rep}, api_key, min_gap=0.11)
                parsed = _parse_indicators_payload(raw, rep)
                if parsed is not None:
                    return code, parsed
            return code, {"report": primary_rep, "reportLabel": primary_rep, "ts": int(time.time())}

        done_cnt = 0
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
            futures = {ex.submit(fetch_one_fin, c): c for c in to_fetch}
            for fut in concurrent.futures.as_completed(futures):
                c, parsed = fut.result()
                cache[c] = parsed
                done_cnt += 1
                if done_cnt % 100 == 0 or done_cnt == len(to_fetch):
                    cache_file.parent.mkdir(parents=True, exist_ok=True)
                    cache_file.write_text(json.dumps(cache, ensure_ascii=False), encoding="utf-8")
                    print(f"[Fundamentals Sync] Progress {done_cnt}/{len(to_fetch)} cached.", flush=True)

    return {c: cache.get(c, {}) for c in codes}


def calc_sma_last(vals: list[float], period: int) -> float | None:
    if len(vals) < period:
        return None
    return sum(vals[-period:]) / period


def calc_wilder_rsi_last(closes: list[float], period: int = 14) -> float:
    n = len(closes)
    if n <= period:
        return 50.0
    g_sum = 0.0
    l_sum = 0.0
    for i in range(1, period + 1):
        d = closes[i] - closes[i - 1]
        if d >= 0:
            g_sum += d
        else:
            l_sum -= d
    avg_g = g_sum / period
    avg_l = l_sum / period
    for i in range(period + 1, n):
        d = closes[i] - closes[i - 1]
        avg_g = (avg_g * (period - 1) + (d if d > 0 else 0.0)) / period
        avg_l = (avg_l * (period - 1) + (-d if d < 0 else 0.0)) / period
    if avg_l == 0:
        return 100.0
    return 100.0 - 100.0 / (1.0 + avg_g / avg_l)


def summarize_gaps_note(bars: list[list[float]], dates: list[str]) -> tuple[list[dict[str, Any]], str]:
    n = len(bars)
    last_idx = n - 1
    start_20 = max(1, n - 20)
    gaps = []
    for i in range(start_20, n):
        if bars[i][4] <= 0:
            continue
        p_idx = i - 1
        while p_idx >= 0 and bars[p_idx][4] <= 0:
            p_idx -= 1
        if p_idx < 0:
            continue
        prev_h = bars[p_idx][1]
        low_t = bars[i][2]
        if low_t > prev_h + 1e-6:
            traded_lows = [bars[k][2] for k in range(i, n) if bars[k][4] > 0]
            min_low = min(traded_lows) if traded_lows else low_t
            if min_low > prev_h + 1e-6:
                lag = last_idx - i
                orig_w = low_t - prev_h
                rem_w = min_low - prev_h
                pct = (rem_w / prev_h) * 100.0
                retain = min(1.0, rem_w / orig_w) if orig_w > 0 else 1.0
                gaps.append({
                    "lag": lag,
                    "date": dates[i],
                    "mmdd": dates[i][5:].replace("-", "/"),
                    "bottom": prev_h,
                    "orig_top": low_t,
                    "remain_top": min_low,
                    "pct": pct,
                    "retain": retain,
                    "touched": min_low < low_t - 1e-6,
                })
    gaps.sort(key=lambda g: g["lag"])
    if not gaps:
        return [], ""
    g0 = gaps[0]
    lag_lbl = "今天(T)" if g0["lag"] == 0 else ("昨天(T-1)" if g0["lag"] == 1 else ("前天(T-2)" if g0["lag"] == 2 else f"T-{g0['lag']}"))
    touch_lbl = "回踩未封" if g0["touched"] else "未触及"
    note = f"最新缺口 {g0['date']} {lag_lbl} · 剩余 {g0['bottom']:.2f}-{g0['remain_top']:.2f} (+{g0['pct']:.2f}%, {touch_lbl})"
    if len(gaps) >= 2:
        note = f"20日内共{len(gaps)}个未补缺口 · " + note
    return gaps, note


def _compact_catalyst_text(raw_text: str | None, max_len: int = 115) -> str:
    if not raw_text:
        return ""
    cleaned = re.sub(r"\s+", " ", raw_text).strip()
    cleaned = re.sub(r"^(行业原因：|公司原因：)\s*", "", cleaned)
    if len(cleaned) <= max_len:
        return cleaned
    return cleaned[: max_len - 1].rstrip("，。；、 ") + "…"


def _fmt_wan_money(wan: float) -> str:
    if abs(wan) >= 10000:
        return f"{wan / 10000:.2f}亿"
    return f"{wan:.0f}万"


def score_immediate_breakout(
    stock: dict[str, Any],
    gaps: list[dict[str, Any]],
    sec_closes: list[float] | None,
    sec_name: str,
    sec_chg_1d: float,
    sec_anom_cnt: int,
    val_info: dict[str, Any],
    fin_info: dict[str, Any],
    catalysts: dict[str, Any],
) -> dict[str, Any]:
    """
    Compute BOTH:
      1) Daily Top-20 Immediate-Breakout Score (`totalScore` = tech 42 + catalyst 33 + fund 25)
      2) Dedicated Top-5 Close-Buy Next-Day Surge Score (`closeBuyScore` 0..100 + `eligibleTop5` + `closeBuyReason`)
         strictly requiring unsealed buyability at close (`chg_pct < limit_up_threshold` and NOT in `limit_up_pool`),
         high closing position (`close_pos >= 0.72` tail-session buying), N-wave reversal / fresh gap acceleration,
         strong volume/liquidity, and theme/capital/earnings resonance!
    """
    code = stock["thscode"]
    bars = stock["bars"]
    t_bars = [b for b in bars if b[4] > 0]
    closes = [b[3] for b in t_bars]
    o_now, h_now, l_now, c_now, _vol_now, amt_now = t_bars[-1]
    prev_bar = t_bars[-2] if len(t_bars) >= 2 else t_bars[-1]
    o_prev, h_prev, _l_prev, c_prev, _vol_prev, amt_prev = prev_bar

    chg_pct = ((c_now - c_prev) / c_prev) * 100.0 if c_prev > 0 else 0.0
    ret_5d = ((c_now - t_bars[-6][3]) / t_bars[-6][3]) * 100.0 if len(t_bars) >= 6 and t_bars[-6][3] > 0 else chg_pct
    close_pos = (c_now - l_now) / (h_now - l_now) if h_now > l_now + 1e-6 else 1.0
    upper_wick_pct = ((h_now - c_now) / c_prev) * 100.0 if c_prev > 0 else 0.0

    prev_amts = [b[5] for b in t_bars[-16:-1] if b[5] > 0]
    avg_amt = sum(prev_amts) / len(prev_amts) if prev_amts else amt_now
    vol_ratio = amt_now / avg_amt if avg_amt > 0 else 1.0
    amt_vs_yest = amt_now / amt_prev if amt_prev > 0 else 1.0

    high_20 = max(b[1] for b in t_bars[-20:])
    is_20d_breakout = c_now >= high_20 * 0.985
    near_20d_high = c_now >= high_20 * 0.955

    ma5 = calc_sma_last(closes, 5) or c_now
    ma5_prev = calc_sma_last(closes[:-1], 5) or ma5
    ma10 = calc_sma_last(closes, 10) or c_now
    ma20 = calc_sma_last(closes, 20) or c_now
    s_rsi = calc_wilder_rsi_last(closes, 14)

    if sec_closes and len(sec_closes) == len(bars):
        sec_rsi = calc_wilder_rsi_last(sec_closes, 14)
        traded_ratios = [b[3] / (sec_closes[i] or 1.0) for i, b in enumerate(bars) if b[4] > 0]
        rs_rsi = calc_wilder_rsi_last(traded_ratios, 14)
    else:
        sec_rsi = s_rsi
        rs_rsi = 50.0
    delta_rsi = s_rsi - sec_rsi

    if gaps:
        g0 = gaps[0]
        dist_gap = ((c_now - g0["remain_top"]) / g0["remain_top"]) * 100.0 if g0["remain_top"] > 0 else 0.0
        best_gap_pct = max(g["pct"] for g in gaps)
    else:
        g0 = {"lag": 99, "pct": 0.0, "mmdd": "--", "remain_top": c_now, "bottom": c_now, "touched": True, "retain": 0.0}
        dist_gap = 0.0
        best_gap_pct = 0.0

    # --- 1. Technical Breakout Posture (0..42) ---
    pos_pts = close_pos * 5.6
    if upper_wick_pct >= 3.2 and close_pos < 0.50:
        pos_pts -= 4.5

    if 3.2 <= chg_pct <= 9.6:
        chg_pts = 6.2
    elif 9.6 < chg_pct <= 20.5:
        chg_pts = 5.6
    elif 1.8 <= chg_pct < 3.2:
        chg_pts = 4.6
    elif 0.5 <= chg_pct < 1.8:
        chg_pts = 2.4
    else:
        chg_pts = 0.0

    brk_pts = 3.2 if is_20d_breakout else (2.0 if near_20d_high else 0.5)
    attack_pts = max(0.0, min(15.0, pos_pts + chg_pts + brk_pts))

    if not gaps:
        gap_pts = 0.0
    else:
        if g0["lag"] == 0:
            g_fresh = 5.5
        elif g0["lag"] <= 3:
            g_fresh = 4.8
        elif g0["lag"] <= 10 and chg_pct >= 2.2:
            g_fresh = 4.5
        else:
            g_fresh = 2.0
        g_width = min(4.5, best_gap_pct * 1.15 + (1.3 if len(gaps) >= 2 else 0.0))
        gap_pts = min(10.0, g_fresh + g_width)

    tr_pts = 0.0
    if c_now >= ma5 >= ma10 >= ma20:
        tr_pts = 5.8
    elif c_now >= ma5 and c_now >= ma10 and c_now >= ma20:
        tr_pts = 4.6
    elif c_now >= ma5 and c_now >= ma20:
        tr_pts = 3.0
    if ma5 > ma5_prev:
        tr_pts += 1.2

    if 1.25 <= vol_ratio <= 4.2 and chg_pct > 0:
        vr_pts = 4.0
    elif 0.95 <= vol_ratio < 1.25 and chg_pct > 0:
        vr_pts = 2.5
    elif 4.2 < vol_ratio <= 6.2 and chg_pct > 0:
        vr_pts = 2.5
    else:
        vr_pts = 0.6
    trend_vol_pts = min(11.0, tr_pts + vr_pts)

    alpha_pts = min(
        6.0,
        max(0.0, delta_rsi * 0.32)
        + (1.4 if 53.0 <= s_rsi <= 79.0 else 0.0)
        + (0.8 if rs_rsi >= 58.0 else 0.0),
    )

    tech_score = round(attack_pts + gap_pts + trend_vol_pts + alpha_pts, 1)

    # --- 2. Catalyst, Smart-Money Capital & Sector Wind (0..33) ---
    anom_it = catalysts["anom"].get(code)
    in_neg_anom = code in catalysts["neg_anom"]
    lu_it = catalysts["lu"].get(code)
    in_lb = code in catalysts["lb"]
    in_severe_mon = code in catalysts["severe_mon"]
    sky_it = catalysts["sky"].get(code)
    hot_it = catalysts["hot"].get(code)
    lhb_it = catalysts["lhb"].get(code)

    cat_pts = 0.0
    cat_keywords: list[str] = []
    catalyst_detail = ""

    if anom_it:
        cat_pts += 11.5
        for kw in anom_it.get("keyword_list") or []:
            if kw and kw not in cat_keywords:
                cat_keywords.append(str(kw))
        catalyst_detail = _compact_catalyst_text(anom_it.get("analysis_content"))

    cont_cnt = int((lu_it or {}).get("continue_day_cnt") or 0)
    if lu_it:
        if cont_cnt <= 1:
            cat_pts = max(cat_pts, 12.2)
        elif cont_cnt == 2:
            cat_pts = max(cat_pts, 10.8)
        else:
            cat_pts = max(cat_pts, 3.5)
        if lu_it.get("limit_up_reason"):
            for kw in str(lu_it["limit_up_reason"]).split("+"):
                kw = kw.strip()
                if kw and kw not in cat_keywords:
                    cat_keywords.append(kw)

    lhb_pts = 0.0
    if lhb_it:
        org_w = lhb_it["org_net_wan"]
        net_w = lhb_it["net_wan"]
        if org_w >= 1500:
            lhb_pts += 9.5
        elif org_w >= 400:
            lhb_pts += 6.5
        if net_w >= 4000:
            lhb_pts += 7.5
        elif net_w >= 1200:
            lhb_pts += 5.0
        if net_w <= -1800 or org_w <= -1200:
            lhb_pts -= 15.0
        if not cat_keywords and lhb_it.get("reason"):
            for kw in str(lhb_it["reason"]).split("+")[:3]:
                if kw and kw not in cat_keywords:
                    cat_keywords.append(kw)
        if not cat_keywords and lhb_it.get("concepts"):
            cat_keywords.extend(lhb_it["concepts"][:2])
    lhb_pts = min(10.0, lhb_pts)

    heat_pts = 0.0
    if sky_it:
        heat_pts += 5.2 if int(sky_it.get("rank") or 99) <= 30 else 3.6
    if hot_it:
        heat_pts += 4.5 if int(hot_it.get("rank") or 99) <= 30 else 3.0
    heat_pts = min(6.5, heat_pts)

    sec_wind_pts = 0.0
    if sec_chg_1d >= 1.5:
        sec_wind_pts += 2.8
    elif sec_chg_1d >= 0.7:
        sec_wind_pts += 1.6
    if sec_anom_cnt >= 4:
        sec_wind_pts += 2.2
    elif sec_anom_cnt >= 2:
        sec_wind_pts += 1.2
    sec_wind_pts = min(4.5, sec_wind_pts)

    catalyst_score = round(max(0.0, min(33.0, cat_pts + lhb_pts + heat_pts + sec_wind_pts)), 1)

    # --- 3. Fundamental Earnings & Valuation Resonance (0..25) ---
    pe_ttm = val_info.get("pe_ttm")
    pb_mrq = val_info.get("pb_mrq")
    roe = fin_info.get("roe")
    deduct_roe = fin_info.get("deductRoe")
    core_roe = deduct_roe if deduct_roe is not None else roe
    profit_yoy = fin_info.get("profitYoy")
    rev_yoy = fin_info.get("revYoy")
    gross_margin = fin_info.get("grossMargin")
    debt_ratio = fin_info.get("debtRatio")

    f_pts = 0.0
    if core_roe is not None:
        if core_roe >= 10.0:
            f_pts += 7.5
        elif core_roe >= 5.0:
            f_pts += 5.8
        elif core_roe > 0:
            f_pts += 3.5
        elif core_roe < -5.0:
            f_pts -= 4.0

    if profit_yoy is not None:
        if profit_yoy >= 40.0:
            f_pts += 8.0
        elif profit_yoy >= 15.0:
            f_pts += 5.8
        elif profit_yoy > 0:
            f_pts += 3.2
        elif profit_yoy < -35.0:
            f_pts -= 3.5

    if rev_yoy is not None:
        if rev_yoy >= 25.0:
            f_pts += 4.8
        elif rev_yoy >= 10.0:
            f_pts += 3.4
        elif rev_yoy > 0:
            f_pts += 1.8
        elif rev_yoy < -20.0:
            f_pts -= 2.0

    if pe_ttm is not None and 0 < pe_ttm <= 35.0:
        f_pts += 4.7
    elif pe_ttm is not None and 35.0 < pe_ttm <= 68.0:
        f_pts += 3.8
    elif pe_ttm is not None and 68.0 < pe_ttm <= 130.0:
        f_pts += 2.0

    fund_score = round(max(0.0, min(25.0, f_pts)), 1)

    # --- 4. Risk Traps & Multi-Factor Resonance ---
    risk_flags: list[str] = []
    if in_lb:
        risk_flags.append("今日涨停曾炸板回落")
    if upper_wick_pct >= 3.8 and close_pos < 0.45:
        risk_flags.append("长上影冲高回落抛压")
    if lhb_it and lhb_it["org_net_wan"] <= -1200:
        risk_flags.append(f"龙虎榜机构净卖出{_fmt_wan_money(abs(lhb_it['org_net_wan']))}")
    elif lhb_it and lhb_it["net_wan"] <= -1800:
        risk_flags.append(f"龙虎榜净卖出{_fmt_wan_money(abs(lhb_it['net_wan']))}")
    if in_severe_mon:
        risk_flags.append("交易所严重异动监控")
    if cont_cnt >= 3 or ret_5d > 28.0:
        risk_flags.append("短期连板/涨幅过大防核按钮")
    if in_neg_anom:
        risk_flags.append("当日大跌/跳水异动")

    is_one_word_unbuyable = (abs(h_now - l_now) < 1e-4) and chg_pct > 8.5
    if is_one_word_unbuyable:
        risk_flags.append("全天一字板缺乏换手买点")

    earnings_collapsing = (
        (profit_yoy is not None and profit_yoy < -30.0)
        and (rev_yoy is not None and rev_yoy < -15.0)
    )

    has_direct_catalyst = (
        (anom_it is not None)
        or (lu_it is not None)
        or (sky_it is not None)
        or (hot_it is not None)
        or (lhb_it is not None and (lhb_it["net_wan"] >= 1000 or lhb_it["org_net_wan"] >= 400))
    )
    has_strong_earnings = (
        (pe_ttm is not None and pe_ttm > 0)
        and (core_roe is not None and core_roe >= 5.0)
        and ((profit_yoy is not None and profit_yoy >= 20.0) or (rev_yoy is not None and rev_yoy >= 20.0))
    )
    has_positive_earnings = (
        ((profit_yoy is not None and profit_yoy >= 10.0) or (rev_yoy is not None and rev_yoy >= 12.0))
        and (core_roe is None or core_roe > 0)
    )

    synergy_pts = 0.0
    if has_direct_catalyst and has_positive_earnings and chg_pct >= 2.0:
        synergy_pts = 5.5
    elif has_strong_earnings and is_20d_breakout and vol_ratio >= 1.25 and chg_pct >= 2.5:
        synergy_pts = 4.5

    trap_penalty = 16.0 if (risk_flags or earnings_collapsing) else 0.0
    total_score = round(max(10.0, min(99.5, tech_score + catalyst_score + fund_score + synergy_pts - trap_penalty)), 1)

    eligible_top20 = (
        bool(gaps)
        and (len(risk_flags) == 0)
        and (not earnings_collapsing)
        and (chg_pct >= 1.8 and c_now >= o_now)
        and (close_pos >= 0.50)
        and (c_now >= ma5 and c_now >= ma10)
        and (delta_rsi > 0)
        and (dist_gap <= 28.0)
        and (amt_now >= 0.8)
        and ((core_roe is None) or core_roe > -2.0)
        and (has_direct_catalyst or (has_strong_earnings and chg_pct >= 2.5 and vol_ratio >= 1.15))
    )

    # --- 5. Dedicated "精选 5 只：按当天收盘价买入，第二天能大涨" Model (`closeBuyScore`) ---
    lim_thresh = limit_up_threshold_pct(code)
    is_limit_sealed = ((lu_it is not None) and not in_lb) or (chg_pct >= lim_thresh)
    is_yang_fanbao = (
        (c_prev < o_prev or (len(t_bars) >= 3 and c_prev < t_bars[-3][3]))
        and (c_now > h_prev)
        and (close_pos >= 0.78)
        and (amt_vs_yest >= 1.12)
    )

    # Top-5 Close-Buy score (0..100) specifically calibrated for buyable-at-close next-day surge:
    cb_tail_pts = max(0.0, min(13.0, ((close_pos - 0.55) / 0.45) * 13.0))
    if code.startswith(("30", "68")):
        cb_chg_pts = 9.0 if (3.5 <= chg_pct <= 15.0) else (6.5 if (2.2 <= chg_pct < 3.5 or 15.0 < chg_pct < lim_thresh) else 0.0)
    else:
        cb_chg_pts = 9.0 if (2.8 <= chg_pct <= 8.8) else (6.5 if (2.0 <= chg_pct < 2.8 or 8.8 < chg_pct < lim_thresh) else 0.0)

    cb_struct_pts = 0.0
    if is_yang_fanbao:
        cb_struct_pts += 8.5  # Empirically #1 next-day surge pattern in 110-day DuckDB backtest!
    if 1 <= g0["lag"] <= 4:
        cb_struct_pts += 4.5  # Fresh gap 1-4d relay acceleration
    elif g0["lag"] == 0 and c_now >= o_now * 1.012:
        cb_struct_pts += 4.0  # Today gap & climb
    if len(gaps) >= 2:
        cb_struct_pts += 2.5
    if is_20d_breakout:
        cb_struct_pts += 3.5
    cb_struct_pts = min(16.0, cb_struct_pts)

    cb_vol_pts = 0.0
    if 1.25 <= vol_ratio <= 4.2:
        cb_vol_pts += 9.5
    elif 1.0 <= vol_ratio < 1.25 or 4.2 < vol_ratio <= 5.5:
        cb_vol_pts += 6.0
    if amt_vs_yest >= 1.15:
        cb_vol_pts += 5.0
    if 2.0 <= amt_now <= 75.0:
        cb_vol_pts += 5.5
    elif 1.2 <= amt_now < 2.0 or amt_now > 75.0:
        cb_vol_pts += 3.5
    cb_vol_pts = min(20.0, cb_vol_pts)

    cb_cat_pts = min(24.0, catalyst_score * 0.82 + (3.0 if sec_chg_1d >= 1.2 else 0.0))
    cb_fund_pts = min(18.0, fund_score * 0.76)

    close_buy_score = round(
        max(10.0, min(99.5, cb_tail_pts + cb_chg_pts + cb_struct_pts + cb_vol_pts + cb_cat_pts + cb_fund_pts - trap_penalty)),
        1,
    )

    eligible_top5 = (
        bool(gaps)
        and (not is_limit_sealed)  # MUST be actually buyable at closing/current price!
        and (len(risk_flags) == 0)
        and (not earnings_collapsing)
        and (chg_pct >= 2.2 and c_now > o_now)
        and (close_pos >= 0.72)    # Closing near high of day = active tail-session accumulation!
        and (c_now >= ma5 and c_now >= ma10 and c_now >= ma20)
        and (delta_rsi > 0)
        and (ret_5d <= 24.0 and dist_gap <= 24.0)
        and (amt_now >= 1.4 and vol_ratio >= 1.05)
        and ((core_roe is None) or core_roe > 0)
        and (has_direct_catalyst or has_strong_earnings or is_yang_fanbao or sec_chg_1d >= 1.2)
    )

    # Setup classification
    if is_yang_fanbao and not is_limit_sealed:
        setup_label = "N字反包抢筹"
    elif has_direct_catalyst and has_positive_earnings and not is_limit_sealed:
        setup_label = "三维共振突破"
    elif has_direct_catalyst and has_positive_earnings and is_limit_sealed:
        setup_label = "三维共振首板"
    elif is_limit_sealed and lhb_it and (lhb_it["org_net_wan"] >= 500 or lhb_it["net_wan"] >= 2000):
        setup_label = "主力抢筹首板"
    elif has_direct_catalyst and not is_limit_sealed:
        setup_label = "强催化主升买点"
    elif has_strong_earnings and not is_limit_sealed:
        setup_label = "业绩共振起爆"
    elif is_limit_sealed:
        setup_label = "风口首板起爆"
    else:
        setup_label = "缺口多头趋势"

    # Build badges
    tags: list[str] = []
    for kw in cat_keywords[:2]:
        tags.append(f"🔥{kw}")
    if is_yang_fanbao and not is_limit_sealed:
        tags.append("N字放量反包")
    if lhb_it and lhb_it["org_net_wan"] >= 500:
        tags.append(f"机构净买{_fmt_wan_money(lhb_it['org_net_wan'])}")
    elif lhb_it and lhb_it["net_wan"] >= 1500:
        tags.append(f"龙虎榜净买{_fmt_wan_money(lhb_it['net_wan'])}")
    if sky_it and int(sky_it.get("rank") or 999) <= 60:
        tags.append(f"飙升榜#{sky_it['rank']}")
    elif hot_it and int(hot_it.get("rank") or 999) <= 60:
        tags.append(f"热股榜#{hot_it['rank']}")
    if vol_ratio >= 1.3 and chg_pct > 0:
        tags.append(f"放量{vol_ratio:.1f}倍")
    if is_20d_breakout:
        tags.append("创20日新高")
    elif c_now >= ma5 >= ma10 >= ma20:
        tags.append("均线多头")
    if profit_yoy is not None and profit_yoy >= 25.0:
        tags.append(f"净利+{profit_yoy:.0f}%")
    elif rev_yoy is not None and rev_yoy >= 25.0:
        tags.append(f"营收+{rev_yoy:.0f}%")

    summary_parts: list[str] = []
    if cat_keywords:
        summary_parts.append("题材催化：" + " / ".join(cat_keywords[:3]))
    if catalyst_detail:
        summary_parts.append(catalyst_detail)
    if lhb_it and (lhb_it["org_net_wan"] > 0 or lhb_it["net_wan"] > 0):
        lhb_bits = []
        if lhb_it["net_wan"] > 0:
            lhb_bits.append(f"龙虎榜净买入{_fmt_wan_money(lhb_it['net_wan'])}")
        if lhb_it["org_net_wan"] > 0:
            lhb_bits.append(f"机构席位净买{_fmt_wan_money(lhb_it['org_net_wan'])}")
        summary_parts.append("资金抢筹：" + "，".join(lhb_bits))
    if sky_it or hot_it:
        h_bits = []
        if sky_it:
            h_bits.append(f"同花顺人气飙升榜第{sky_it['rank']}名")
        if hot_it:
            h_bits.append(f"热股榜第{hot_it['rank']}名")
        summary_parts.append("市场热度：" + "、".join(h_bits))
    if not summary_parts and has_strong_earnings:
        summary_parts.append(
            f"业绩与技术共振：{sec_name}板块领涨（较行业RSI +{delta_rsi:.1f}），放量{vol_ratio:.2f}倍突破，季报归母净利同比{profit_yoy:+.1f}%、营收同比{(rev_yoy or 0):+.1f}%"
        )

    catalyst_summary = "；".join(summary_parts) if summary_parts else ""

    cb_bits = [
        f"收盘可买(今日+{chg_pct:.2f}%未封板，日内收盘高位{close_pos * 100:.0f}%尾盘抢筹)",
        f"成交{amt_now:.1f}亿(量比{vol_ratio:.2f}x)",
    ]
    if is_yang_fanbao:
        cb_bits.append("分歧洗盘后放量阳反包突破昨高")
    elif is_20d_breakout:
        cb_bits.append("放量突破20日平台新高上方无套牢盘")
    if cat_keywords:
        cb_bits.append("催化：" + "/".join(cat_keywords[:3]))
    elif profit_yoy is not None and profit_yoy > 15:
        cb_bits.append(f"季报净利同比+{profit_yoy:.1f}%业绩共振")
    close_buy_reason = " · ".join(cb_bits)

    return {
        "techScore": tech_score,
        "catalystScore": catalyst_score,
        "fundScore": fund_score,
        "totalScore": total_score,
        "closeBuyScore": close_buy_score,
        "closeBuyReason": close_buy_reason,
        "setupLabel": setup_label,
        "catalystSummary": catalyst_summary,
        "riskFlags": risk_flags,
        "volRatio": round(vol_ratio, 2),
        "closePos": round(close_pos, 2),
        "eligibleTop20": eligible_top20,
        "eligibleTop5": eligible_top5,
        "isLimitSealed": is_limit_sealed,
        "tags": tags[:6],
        "fundamentals": {
            "report": fin_info.get("reportLabel") or "最新季报",
            "peTtm": pe_ttm,
            "pbMrq": pb_mrq,
            "psTtm": val_info.get("ps_ttm"),
            "roe": roe,
            "deductRoe": deduct_roe,
            "profitYoy": profit_yoy,
            "revYoy": rev_yoy,
            "grossMargin": gross_margin,
            "debtRatio": debt_ratio,
        },
    }


def select_top20_picks(stocks: list[dict[str, Any]], max_per_sector: int = 3) -> list[str]:
    eligible = [s for s in stocks if s.get("_eligibleTop20")]
    eligible.sort(key=lambda s: (s["totalScore"], s["catalystScore"] + s["techScore"], s["fundScore"]), reverse=True)

    picked: list[dict[str, Any]] = []
    sec_counts: dict[str, int] = {}
    for s in eligible:
        sc = s["sectorCode"]
        if sec_counts.get(sc, 0) >= max_per_sector:
            continue
        picked.append(s)
        sec_counts[sc] = sec_counts.get(sc, 0) + 1
        if len(picked) == 20:
            break

    if len(picked) < 20:
        picked_codes = {s["thscode"] for s in picked}
        safe_rest = [
            s
            for s in sorted(stocks, key=lambda x: x["totalScore"], reverse=True)
            if s["thscode"] not in picked_codes and not s.get("riskFlags") and s.get("inGapBoard", True)
        ]
        for s in safe_rest:
            picked.append(s)
            if len(picked) == 20:
                break

    top20_codes: list[str] = []
    for rank, s in enumerate(picked, start=1):
        s["pickRank"] = rank
        top20_codes.append(s["thscode"])
    return top20_codes


def select_top5_close_buy_picks(stocks: list[dict[str, Any]]) -> list[str]:
    """
    Select the Top 5 "按当天收盘价买入，第二天能大涨" core picks across ALL unfilled-gap stocks:
      - 100% unsealed at close (buyable!)
      - Max 1 per Tonghuashun L2 sector on first pass (diversifying across top 5 leading themes), max 2 fallback
    """
    eligible = [s for s in stocks if s.get("_eligibleTop5") and s.get("inGapBoard", True)]
    eligible.sort(key=lambda s: (s["closeBuyScore"], s["totalScore"]), reverse=True)

    picked: list[dict[str, Any]] = []
    sec_counts: dict[str, int] = {}
    for s in eligible:
        sc = s["sectorCode"]
        if sec_counts.get(sc, 0) >= 1:
            continue
        picked.append(s)
        sec_counts[sc] = 1
        if len(picked) == 5:
            break

    if len(picked) < 5:
        picked_codes = {s["thscode"] for s in picked}
        for s in eligible:
            if s["thscode"] in picked_codes:
                continue
            sc = s["sectorCode"]
            if sec_counts.get(sc, 0) >= 2:
                continue
            picked.append(s)
            sec_counts[sc] = sec_counts.get(sc, 0) + 1
            if len(picked) == 5:
                break

    if len(picked) < 5:
        picked_codes = {s["thscode"] for s in picked}
        fallback = [
            s
            for s in sorted(stocks, key=lambda x: x["closeBuyScore"], reverse=True)
            if s["thscode"] not in picked_codes
            and not s.get("_isLimitSealed")
            and not s.get("riskFlags")
            and s.get("inGapBoard", True)
        ]
        for s in fallback:
            picked.append(s)
            if len(picked) == 5:
                break

    top5_codes: list[str] = []
    for rank, s in enumerate(picked, start=1):
        s["top5Rank"] = rank
        top5_codes.append(s["thscode"])
    return top5_codes


def _serialize_watchlist_entries(codes: list[str], by_code: dict[str, dict[str, Any]], pick_date: str, is_top5: bool = False) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for rank, c in enumerate(codes, start=1):
        s = by_code.get(c)
        if not s:
            continue
        t_bars = [b for b in s["bars"] if b[4] > 0]
        pick_close = t_bars[-1][3] if t_bars else 0.0
        items.append({
            "rank": rank,
            "thscode": c,
            "name": s["name"],
            "pickDate": pick_date,
            "pickClose": round(pick_close, 2),
            "score": s["closeBuyScore"] if is_top5 else s["totalScore"],
            "setupLabel": s["setupLabel"],
            "tags": s.get("tags", [])[:4],
        })
    return items


def backfill_historical_day_top20(
    db_path: Path,
    target_date: str,
    all_dates_up_to_target: list[str],
    stock_to_sector: dict[str, str],
    sectors_full: dict[str, dict[str, Any]],
    full_dates: list[str],
    valuations_cache: dict[str, dict[str, Any]],
    fin_cache_file: Path,
    api_key: str,
) -> list[dict[str, Any]]:
    """
    Strictly point-in-time historical selection of the 20 stocks as of `target_date` (no future bars > target_date!).
    Used once to seed T-1..T-5 if not already saved in `data/watchlist_history.json`.
    """
    import duckdb

    print(f"[History Seed] Backfilling point-in-time 20-stock watchlist for {target_date}...", flush=True)
    con = duckdb.connect(str(db_path), read_only=True)
    sql = f"""
    WITH mkt_cal AS (
        SELECT date, ROW_NUMBER() OVER (ORDER BY date DESC) AS mkt_rn
        FROM (SELECT DISTINCT date FROM v_daily_qfq WHERE CAST(date AS VARCHAR) <= '{target_date}')
        ORDER BY date DESC
        LIMIT 80
    ),
    bars AS (
        SELECT
            k.thscode, k.date, c.mkt_rn,
            k.open, k.high, k.low, k.close, k.volume, k.turnover,
            LAG(k.high) OVER (PARTITION BY k.thscode ORDER BY k.date ASC) AS prev_high,
            MIN(k.low) OVER (
                PARTITION BY k.thscode ORDER BY k.date ASC
                ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING
            ) AS future_min_low
        FROM v_daily_qfq k
        JOIN mkt_cal c ON c.date = k.date
        WHERE k.volume > 0 AND k.open > 0 AND k.close > 0
    ),
    active_d AS (
        SELECT b.thscode
        FROM bars b
        LEFT JOIN v_symbol s ON s.thscode = b.thscode
        WHERE b.mkt_rn = 1
          AND s.name IS NOT NULL
          AND UPPER(s.name) NOT LIKE '%ST%'
          AND s.name NOT LIKE '%ＳＴ%'
          AND s.name NOT LIKE '%退%'
    ),
    gap_stocks AS (
        SELECT DISTINCT b.thscode
        FROM bars b
        JOIN active_d a ON a.thscode = b.thscode
        WHERE b.mkt_rn <= 20
          AND b.low > b.prev_high + 1e-6
          AND (b.future_min_low IS NULL OR b.future_min_low > b.prev_high + 1e-6)
    )
    SELECT
        b.thscode, COALESCE(s.name, b.thscode) AS name, CAST(b.date AS VARCHAR) AS date_str,
        ROUND(b.open, 2), ROUND(b.high, 2), ROUND(b.low, 2), ROUND(b.close, 2),
        ROUND(b.volume / 1e4, 1), ROUND(b.turnover / 1e8, 2)
    FROM bars b
    JOIN gap_stocks g ON g.thscode = b.thscode
    LEFT JOIN v_symbol s ON s.thscode = b.thscode
    ORDER BY b.thscode, b.date ASC;
    """
    rows = con.execute(sql).fetchall()
    con.close()

    sub_dates = all_dates_up_to_target[-80:]
    end_idx_in_full = full_dates.index(target_date) + 1
    start_idx_in_full = end_idx_in_full - len(sub_dates)

    by_st: dict[str, dict[str, Any]] = {}
    for thscode, name, d_str, o, h, l, c, vw, ay in rows:
        if is_st_or_delisting(name):
            continue
        ent = by_st.setdefault(thscode, {"thscode": thscode, "name": name, "by_date": {}})
        ent["by_date"][d_str] = [float(o), float(h), float(l), float(c), float(vw), float(ay)]

    prelim: list[tuple[dict[str, Any], list[dict[str, Any]]]] = []
    for code, info in by_st.items():
        if target_date not in info["by_date"] or len(info["by_date"]) < 5:
            continue
        first_real = next(info["by_date"][d] for d in sub_dates if d in info["by_date"])
        aligned = []
        last_b = None
        for d_str in sub_dates:
            if d_str in info["by_date"]:
                last_b = info["by_date"][d_str]
                aligned.append(last_b)
            elif last_b is not None:
                aligned.append([last_b[3], last_b[1], last_b[2], last_b[3], 0.0, 0.0])
            else:
                p0 = first_real[0]
                aligned.append([p0, p0, p0, p0, 0.0, 0.0])
        gaps, note = summarize_gaps_note(aligned, sub_dates)
        if not gaps:
            continue
        scode = stock_to_sector.get(code, "000300.SH")
        prelim.append(({"thscode": code, "name": info["name"], "sectorCode": scode, "note": note, "bars": aligned, "inGapBoard": True}, gaps))

    codes = [s["thscode"] for s, _ in prelim]
    missing_vals = [c for c in codes if c not in valuations_cache]
    if missing_vals and api_key:
        valuations_cache.update(fetch_valuations_batch(missing_vals, api_key))

    ref_d = datetime.strptime(target_date, "%Y-%m-%d").date()
    fin_map = load_or_fetch_financial_indicators(codes, ref_d, fin_cache_file, api_key) if codes else {}
    hist_cats = fetch_historical_catalysts_for_date(target_date, sub_dates[-3:], api_key)

    sec_chg_d: dict[str, float] = {}
    for sc, sdata in sectors_full.items():
        cl = (sdata.get("closes") or [])[start_idx_in_full:end_idx_in_full]
        sec_chg_d[sc] = ((cl[-1] - cl[-2]) / cl[-2] * 100.0) if len(cl) >= 2 and cl[-2] > 0 else 0.0

    sec_acnt_d: dict[str, int] = {}
    for s, _ in prelim:
        if s["thscode"] in hist_cats["lu"] or s["thscode"] in hist_cats["hot"]:
            sec_acnt_d[s["sectorCode"]] = sec_acnt_d.get(s["sectorCode"], 0) + 1

    day_stocks: list[dict[str, Any]] = []
    for s, gaps in prelim:
        c = s["thscode"]
        live_nm = (valuations_cache.get(c) or {}).get("name")
        if live_nm and is_st_or_delisting(live_nm):
            continue
        sc = s["sectorCode"]
        sec_obj = sectors_full.get(sc) or {}
        sec_cl_slice = (sec_obj.get("closes") or [])[start_idx_in_full:end_idx_in_full]
        scored = score_immediate_breakout(
            s,
            gaps,
            sec_cl_slice if len(sec_cl_slice) == len(sub_dates) else None,
            sec_obj.get("name", sc),
            sec_chg_d.get(sc, 0.0),
            sec_acnt_d.get(sc, 0),
            valuations_cache.get(c) or {},
            fin_map.get(c) or {},
            hist_cats,
        )
        s["techScore"] = scored["techScore"]
        s["catalystScore"] = scored["catalystScore"]
        s["fundScore"] = scored["fundScore"]
        s["totalScore"] = scored["totalScore"]
        s["closeBuyScore"] = scored["closeBuyScore"]
        s["setupLabel"] = scored["setupLabel"]
        s["riskFlags"] = scored["riskFlags"]
        s["tags"] = scored["tags"]
        s["_eligibleTop20"] = scored["eligibleTop20"]
        day_stocks.append(s)

    top20_c = select_top20_picks(day_stocks, max_per_sector=3)
    by_c = {s["thscode"]: s for s in day_stocks}
    return _serialize_watchlist_entries(top20_c, by_c, target_date, is_top5=False)


def inject_payload_into_html(html_path: Path, payload: dict[str, Any], strip_root_style: bool = False) -> None:
    content = html_path.read_text(encoding="utf-8")
    compact_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    updated, count = re.subn(
        r"window\.MARKET_PAYLOAD\s*=\s*\{.*?\};",
        lambda _: f"window.MARKET_PAYLOAD = {compact_json};",
        content,
        count=1,
        flags=re.DOTALL,
    )
    if count == 0:
        raise RuntimeError(f"Could not locate window.MARKET_PAYLOAD in {html_path}")
    if strip_root_style:
        updated = re.sub(r"\s*<style>.*?</style>", "", updated, count=1, flags=re.DOTALL)
    html_path.write_text(updated, encoding="utf-8")


def ensure_duckdb_from_seed_if_missing(db_path: Path) -> None:
    if db_path.exists():
        return
    seed_dir = db_path.parent / "seed"
    req_files = [
        seed_dir / "dim_symbol.parquet",
        seed_dir / "raw_adjustment_events.parquet",
        seed_dir / "kline_recent.parquet",
    ]
    if not all(f.exists() for f in req_files):
        return

    import duckdb
    from marketdb.calculations.adjustment import rebuild_adjustment_factors
    from marketdb.schema import init_schema, rebuild_views

    print(f"[Seed Bootstrap] Initializing {db_path} from {seed_dir}...", flush=True)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(db_path))
    init_schema(con)
    con.execute(f"INSERT INTO dim_symbol SELECT * FROM read_parquet('{req_files[0].as_posix()}')")
    con.execute(f"INSERT INTO raw_adjustment_events SELECT * FROM read_parquet('{req_files[1].as_posix()}')")
    con.execute(f"INSERT INTO raw_kline_daily SELECT * FROM read_parquet('{req_files[2].as_posix()}')")
    rebuild_adjustment_factors(con)
    rebuild_views(con)
    con.close()
    print("[Seed Bootstrap] DuckDB initialized from 165-day seed.", flush=True)


def export_rolling_seed(db_path: Path) -> None:
    import duckdb

    seed_dir = db_path.parent / "seed"
    seed_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(db_path), read_only=True)
    con.execute(
        f"""
        COPY (
            SELECT k.* FROM raw_kline_daily k
            JOIN (SELECT DISTINCT date FROM raw_kline_daily ORDER BY date DESC LIMIT 165) d
              ON d.date = k.date
        ) TO '{(seed_dir / "kline_recent.parquet").as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD, COMPRESSION_LEVEL 9)
        """
    )
    con.execute(f"COPY dim_symbol TO '{(seed_dir / 'dim_symbol.parquet').as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    con.execute(
        f"COPY raw_adjustment_events TO '{(seed_dir / 'raw_adjustment_events.parquet').as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)"
    )
    con.close()
    print(f"[Seed Export] Updated rolling 165-day Parquet seed in {seed_dir}.", flush=True)


def run_once(args: argparse.Namespace, force_refresh_snapshot: bool = False, run_auto_sync: bool = False) -> dict[str, Any]:
    api_key = load_api_key()
    db_path = Path(args.db)

    ensure_duckdb_from_seed_if_missing(db_path)

    if run_auto_sync:
        env = os.environ.copy()
        if api_key:
            env["HITHINK_FINANCE_API_KEY"] = api_key
        subprocess.run(["marketdb", "auto-sync", "--db", str(db_path)], check=True, env=env)

    stamp_str = ""
    session_mode = "live"
    if api_key:
        stamp_str, session_mode = supplement_today_snapshot_if_needed(
            db_path, api_key, force_refresh=force_refresh_snapshot
        )

    if getattr(args, "export_seed", False) and db_path.exists():
        export_rolling_seed(db_path)

    import duckdb

    con = duckdb.connect(str(db_path), read_only=True)
    cal_rows = con.execute(
        "SELECT CAST(date AS VARCHAR) FROM (SELECT DISTINCT date FROM v_daily_qfq ORDER BY date DESC LIMIT 135) ORDER BY 1 ASC"
    ).fetchall()
    dates = [r[0] for r in cal_rows]
    if not dates:
        con.close()
        raise RuntimeError("v_daily_qfq is empty; run `marketdb auto-sync` first.")

    rows = con.execute(GAP_CANDIDATES_SQL).fetchall()
    con.close()

    by_stock: dict[str, dict[str, Any]] = {}
    for thscode, name, date_str, o, h, l, c, vol_w, amt_y in rows:
        if is_st_or_delisting(name):
            continue
        entry = by_stock.setdefault(thscode, {"thscode": thscode, "name": name, "by_date": {}, "in_gap_board": True})
        entry["by_date"][date_str] = [float(o), float(h), float(l), float(c), float(vol_w), float(amt_y)]

    stock_to_sector: dict[str, str] = {}
    sector_names: dict[str, str] = {}
    if api_key:
        stock_to_sector, sector_names = load_or_sync_sector_map(db_path.parent / "sector_map_cache.json", api_key)

    fallback_sector = "000300.SH"
    sector_names.setdefault(fallback_sector, "沪深300基准")

    # Load or seed rolling 5-day watchlist history (`data/watchlist_history.json`)
    hist_file = db_path.parent / "watchlist_history.json"
    watchlist_hist: dict[str, dict[str, Any]] = {}
    if hist_file.exists():
        try:
            watchlist_hist = json.loads(hist_file.read_text(encoding="utf-8"))
        except Exception:
            watchlist_hist = {}

    # Import exact 2026-12-21 picks if present in /tmp/exact_1221_top20.json and not yet in watchlist_hist
    exact_1221_p = Path("/tmp/exact_1221_top20.json")
    if "2026-12-21" not in watchlist_hist and exact_1221_p.exists():
        watchlist_hist["2026-12-21"] = {
            "date": "2026-12-21",
            "top20": json.loads(exact_1221_p.read_text(encoding="utf-8")),
        }

    # Ensure all 90 L2 industries have sector closes available
    all_sec_codes = sorted(set(sector_names.keys()) | {stock_to_sector.get(c, fallback_sector) for c in by_stock})
    sectors_payload = (
        fetch_sector_closes(
            [sc for sc in all_sec_codes if sc != fallback_sector],
            sector_names,
            dates,
            api_key,
            db_path.parent / "sector_hist_cache.json",
        )
        if api_key and all_sec_codes
        else {}
    )

    valuations_map = fetch_valuations_batch(list(by_stock.keys()), api_key) if (api_key and by_stock) else {}
    fin_cache_file = db_path.parent / "fundamentals_cache.json"

    # Backfill any missing historical day among past 5 trading days (T-5..T-1)
    past_5_dates = dates[-6:-1] if len(dates) >= 6 else dates[:-1]
    hist_dirty = False
    for hd in past_5_dates:
        if hd not in watchlist_hist or not watchlist_hist[hd].get("top20"):
            idx_hd = dates.index(hd) + 1
            seeded_20 = backfill_historical_day_top20(
                db_path,
                hd,
                dates[:idx_hd],
                stock_to_sector,
                sectors_payload,
                dates,
                valuations_map,
                fin_cache_file,
                api_key,
            )
            watchlist_hist[hd] = {"date": hd, "top20": seeded_20}
            hist_dirty = True

    # Ensure every stock from the past 5 days' watchlists ALSO has its full 135-day bars up to today loaded!
    hist_needed_codes: set[str] = set()
    for hd in past_5_dates:
        for item in (watchlist_hist.get(hd) or {}).get("top20") or []:
            if item.get("thscode") and item["thscode"] not in by_stock:
                hist_needed_codes.add(item["thscode"])

    if hist_needed_codes:
        con = duckdb.connect(str(db_path), read_only=True)
        placeholders = ",".join(f"'{c}'" for c in sorted(hist_needed_codes))
        extra_rows = con.execute(
            f"""
            SELECT
                k.thscode, COALESCE(s.name, k.thscode) AS name, CAST(k.date AS VARCHAR) AS date_str,
                ROUND(k.open, 2), ROUND(k.high, 2), ROUND(k.low, 2), ROUND(k.close, 2),
                ROUND(k.volume / 1e4, 1), ROUND(k.turnover / 1e8, 2)
            FROM v_daily_qfq k
            LEFT JOIN v_symbol s ON s.thscode = k.thscode
            WHERE k.thscode IN ({placeholders})
              AND CAST(k.date AS VARCHAR) >= '{dates[0]}'
              AND k.volume > 0 AND k.open > 0 AND k.close > 0
            ORDER BY k.thscode, k.date ASC
            """
        ).fetchall()
        con.close()
        for thscode, name, d_str, o, h, l, c, vw, ay in extra_rows:
            if is_st_or_delisting(name):
                continue
            ent = by_stock.setdefault(thscode, {"thscode": thscode, "name": name, "by_date": {}, "in_gap_board": False})
            ent["by_date"][d_str] = [float(o), float(h), float(l), float(c), float(vw), float(ay)]

        extra_val_missing = [c for c in hist_needed_codes if c not in valuations_map]
        if extra_val_missing and api_key:
            valuations_map.update(fetch_valuations_batch(extra_val_missing, api_key))

    prelim_stocks: list[tuple[dict[str, Any], list[dict[str, Any]]]] = []
    for code, info in by_stock.items():
        if len(info["by_date"]) < 5:
            continue
        if info["in_gap_board"] and dates[-1] not in info["by_date"]:
            continue
        first_real = next(info["by_date"][d] for d in dates if d in info["by_date"])
        bars_aligned = []
        last_bar = None
        for d_str in dates:
            if d_str in info["by_date"]:
                last_bar = info["by_date"][d_str]
                bars_aligned.append(last_bar)
            elif last_bar is not None:
                c_prev = last_bar[3]
                bars_aligned.append([c_prev, last_bar[1], last_bar[2], c_prev, 0.0, 0.0])
            else:
                p0 = first_real[0]
                bars_aligned.append([p0, p0, p0, p0, 0.0, 0.0])
        if len(bars_aligned) != len(dates):
            continue

        gaps, note = summarize_gaps_note(bars_aligned, dates)
        in_gap_board = bool(info["in_gap_board"] and gaps)
        if not in_gap_board and code not in hist_needed_codes:
            continue

        live_name = (valuations_map.get(code) or {}).get("name")
        if live_name and is_st_or_delisting(live_name):
            continue

        scode = stock_to_sector.get(code, fallback_sector)
        prelim_stocks.append(
            (
                {
                    "thscode": code,
                    "name": live_name or info["name"],
                    "sectorCode": scode,
                    "inGapBoard": in_gap_board,
                    "note": note or "历史自选跟踪标的（前期缺口已回补）",
                    "bars": bars_aligned,
                },
                gaps,
            )
        )

    clean_codes = [s["thscode"] for s, _ in prelim_stocks]
    ref_date = datetime.strptime(dates[-1], "%Y-%m-%d").date()
    fin_map = load_or_fetch_financial_indicators(clean_codes, ref_date, fin_cache_file, api_key) if clean_codes else {}
    catalysts = fetch_live_catalysts_and_capital(dates, api_key)

    sec_chg_1d: dict[str, float] = {}
    for sc, sdata in sectors_payload.items():
        cl = sdata.get("closes") or []
        sec_chg_1d[sc] = ((cl[-1] - cl[-2]) / cl[-2] * 100.0) if len(cl) >= 2 and cl[-2] > 0 else 0.0

    sec_anom_cnt: dict[str, int] = {}
    for s, _ in prelim_stocks:
        if not s["inGapBoard"]:
            continue
        c = s["thscode"]
        if c in catalysts["anom"] or c in catalysts["lu"]:
            sec_anom_cnt[s["sectorCode"]] = sec_anom_cnt.get(s["sectorCode"], 0) + 1

    stocks_payload: list[dict[str, Any]] = []
    for s, gaps in prelim_stocks:
        code = s["thscode"]
        scode = s["sectorCode"]
        sec_obj = sectors_payload.get(scode) or {}
        scored = score_immediate_breakout(
            s,
            gaps,
            sec_obj.get("closes"),
            sec_obj.get("name", scode),
            sec_chg_1d.get(scode, 0.0),
            sec_anom_cnt.get(scode, 0),
            valuations_map.get(code) or {},
            fin_map.get(code) or {},
            catalysts,
        )
        s["techScore"] = scored["techScore"]
        s["catalystScore"] = scored["catalystScore"]
        s["fundScore"] = scored["fundScore"]
        s["totalScore"] = scored["totalScore"]
        s["closeBuyScore"] = scored["closeBuyScore"]
        s["closeBuyReason"] = scored["closeBuyReason"]
        s["setupLabel"] = scored["setupLabel"]
        s["catalystSummary"] = scored["catalystSummary"]
        s["riskFlags"] = scored["riskFlags"]
        s["volRatio"] = scored["volRatio"]
        s["closePos"] = scored["closePos"]
        s["tags"] = scored["tags"]
        s["fundamentals"] = scored["fundamentals"]
        s["pickRank"] = None
        s["top5Rank"] = None
        s["_eligibleTop20"] = scored["eligibleTop20"] and s["inGapBoard"]
        s["_eligibleTop5"] = scored["eligibleTop5"] and s["inGapBoard"]
        s["_isLimitSealed"] = scored["isLimitSealed"]
        stocks_payload.append(s)

    top20_codes = select_top20_picks(stocks_payload, max_per_sector=3)
    top5_codes = select_top5_close_buy_picks(stocks_payload)

    for s in stocks_payload:
        s.pop("_eligibleTop20", None)
        s.pop("_eligibleTop5", None)
        s.pop("_isLimitSealed", None)

    by_code_map = {s["thscode"]: s for s in stocks_payload}
    today_d = dates[-1]
    watchlist_hist[today_d] = {
        "date": today_d,
        "updatedAt": stamp_str or today_d,
        "top5": _serialize_watchlist_entries(top5_codes, by_code_map, today_d, is_top5=True),
        "top20": _serialize_watchlist_entries(top20_codes, by_code_map, today_d, is_top5=False),
    }

    # Prune watchlist_hist to latest 15 trading dates and persist
    keep_keys = sorted(watchlist_hist.keys())[-15:]
    watchlist_hist = {k: watchlist_hist[k] for k in keep_keys}
    hist_file.write_text(json.dumps(watchlist_hist, ensure_ascii=False, indent=2), encoding="utf-8")

    # Build the 5 historical watchlist tabs (昨日自选, 前日自选, 3日自选, 4日自选, 5日自选)
    tab_defs = [
        ("hist_1", "昨日自选", 1),
        ("hist_2", "前日自选", 2),
        ("hist_3", "3日自选", 3),
        ("hist_4", "4日自选", 4),
        ("hist_5", "5日自选", 5),
    ]
    history_watchlists: list[dict[str, Any]] = []
    rev_past = list(reversed(past_5_dates))  # [T-1, T-2, T-3, T-4, T-5]
    for idx_t, (t_key, t_label, lag_d) in enumerate(tab_defs):
        if idx_t < len(rev_past):
            hd = rev_past[idx_t]
            raw_items = (watchlist_hist.get(hd) or {}).get("top20") or []
            enriched_items = []
            hd_idx = dates.index(hd) if hd in dates else -1
            for it in raw_items:
                c = it.get("thscode")
                st_obj = by_code_map.get(c)
                if not st_obj:
                    continue
                pick_close = float(it.get("pickClose") or 0)
                if pick_close <= 0 and hd_idx >= 0:
                    pick_close = st_obj["bars"][hd_idx][3]
                now_close = st_obj["bars"][-1][3]
                max_high_after = (
                    max(b[1] for b in st_obj["bars"][hd_idx + 1 :] if b[4] > 0)
                    if (hd_idx >= 0 and hd_idx + 1 < len(dates) and any(b[4] > 0 for b in st_obj["bars"][hd_idx + 1 :]))
                    else now_close
                )
                cum_ret = round(((now_close - pick_close) / pick_close) * 100.0, 2) if pick_close > 0 else 0.0
                max_ret = round(((max_high_after - pick_close) / pick_close) * 100.0, 2) if pick_close > 0 else 0.0
                enriched_items.append({
                    "rank": it.get("rank"),
                    "thscode": c,
                    "name": st_obj["name"],
                    "pickDate": hd,
                    "pickClose": round(pick_close, 2),
                    "cumRetPct": cum_ret,
                    "maxSurgePct": max_ret,
                    "pickScore": it.get("score", st_obj["totalScore"]),
                    "pickSetup": it.get("setupLabel", st_obj["setupLabel"]),
                    "pickTags": it.get("tags", []),
                })
            history_watchlists.append({
                "key": t_key,
                "label": t_label,
                "lagDays": lag_d,
                "date": hd,
                "items": enriched_items,
            })

    stocks_payload.sort(
        key=lambda s: (
            0 if s["top5Rank"] is not None else (1 if s["pickRank"] is not None else 2),
            s["top5Rank"] if s["top5Rank"] is not None else (s["pickRank"] if s["pickRank"] is not None else 999),
            -s["totalScore"],
        )
    )

    active_gap_count = sum(1 for s in stocks_payload if s["inGapBoard"])
    payload = {
        "asOfDate": stamp_str or dates[-1],
        "tradingDate": dates[-1],
        "mode": session_mode,
        "schedule": "盘中每30分钟 & 收盘自动更新",
        "top5Codes": top5_codes,
        "top20Codes": top20_codes,
        "historyWatchlists": history_watchlists,
        "dates": dates,
        "sectors": sectors_payload,
        "stocks": stocks_payload,
    }

    out_json = Path(args.out_json)
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")

    html_path = Path(args.html)
    if html_path.exists():
        inject_payload_into_html(html_path, payload, strip_root_style=False)

    if args.artifact_html:
        art_path = Path(args.artifact_html)
        if art_path.exists():
            inject_payload_into_html(art_path, payload, strip_root_style=False)

    print(
        f"[{payload['asOfDate']}] Scan complete: {active_gap_count} active non-ST gap stocks | "
        f"Top-5 Close-Buy={top5_codes} | Daily Top-20 #1={top20_codes[0] if top20_codes else 'N/A'} | "
        f"5-Day History Tabs={[h['date'] + ':' + str(len(h['items'])) for h in history_watchlists]}",
        flush=True,
    )
    return payload


def run_daemon_scheduler(args: argparse.Namespace) -> None:
    intraday_slots = [(9, 35), (10, 0), (10, 30), (11, 0), (11, 32), (13, 5), (13, 30), (14, 0), (14, 30), (15, 5), (15, 35)]
    parquet_slot = (17, 45)
    fired: set[str] = set()

    print("[Scheduler] Started 30-min intraday & post-close auto-update daemon (Asia/Shanghai).", flush=True)
    while True:
        now_sh = datetime.now(tz=SH_TZ)
        if now_sh.weekday() < 5:
            d_key = now_sh.strftime("%Y-%m-%d")
            cur_hm = (now_sh.hour, now_sh.minute)

            for h, m in intraday_slots:
                slot_id = f"{d_key}-{h:02d}:{m:02d}"
                if slot_id not in fired and cur_hm == (h, m):
                    fired.add(slot_id)
                    try:
                        run_once(args, force_refresh_snapshot=True, run_auto_sync=False)
                    except Exception as exc:
                        print(f"[Scheduler Error @ {slot_id}] {exc}", flush=True)

            pq_id = f"{d_key}-17:45-parquet"
            if pq_id not in fired and cur_hm == parquet_slot:
                fired.add(pq_id)
                try:
                    setattr(args, "export_seed", True)
                    run_once(args, force_refresh_snapshot=False, run_auto_sync=True)
                except Exception as exc:
                    print(f"[Scheduler Parquet Sync Error @ {pq_id}] {exc}", flush=True)

        if len(fired) > 200:
            today_prefix = datetime.now(tz=SH_TZ).strftime("%Y-%m-%d")
            fired = {x for x in fired if x.startswith(today_prefix)}
        time.sleep(20)


def main() -> None:
    parser = argparse.ArgumentParser(description="Tonghuashun A-Share Gap Radar: Top-5 Close-Buy, Daily Top-20 & 5-Day Watchlist Archive")
    parser.add_argument("--db", default="data/market.duckdb", help="Path to marketdb DuckDB file")
    parser.add_argument("--html", default="index.html", help="Path to dashboard HTML file to update in-place")
    parser.add_argument("--artifact-html", default="", help="Optional secondary artifact HTML path to update")
    parser.add_argument("--out-json", default="data/daily_payload.json", help="Output JSON snapshot path")
    parser.add_argument("--auto-sync", action="store_true", help="Run `marketdb auto-sync` before querying")
    parser.add_argument("--refresh-snapshot", action="store_true", help="Force refresh today's live/closing market snapshot")
    parser.add_argument("--export-seed", action="store_true", help="Export rolling 165-day compact Parquet seed after sync")
    parser.add_argument("--daemon", action="store_true", help="Run continuous 30-min intraday + post-close scheduler")
    args = parser.parse_args()

    if args.daemon:
        run_daemon_scheduler(args)
    else:
        run_once(args, force_refresh_snapshot=args.refresh_snapshot, run_auto_sync=args.auto_sync)


if __name__ == "__main__":
    main()
