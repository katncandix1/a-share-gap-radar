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
                if code in (5002, 5004) and attempt < 4:
                    with _rate_lock:
                        _last_call = max(_last_call, time.monotonic() + 1.3 * (attempt + 1))
                    time.sleep(1.3 * (attempt + 1))
                    continue
                if code in (1002, 1003, 3001, 3002, 3004, 5001, 5002, 5003, 5004):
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
    session_mode = "intraday" if (930 <= hm < 1500) else "live"

    con = duckdb.connect(str(db_path))
    max_row = con.execute("SELECT MAX(date) FROM raw_kline_daily").fetchone()
    local_max: date | None = max_row[0] if max_row else None

    # Pre-open call auction (09:00-09:29:59): keep previous completed trading day intact until 09:30 continuous trading opens
    if local_max is not None and snap_date > local_max and hm < 930:
        con.close()
        return f"{local_max.isoformat()} 15:00:00", "live"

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
        return (f"{local_max.isoformat()} 15:00:00" if local_max else str(snap_date)), "live"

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

    con.close()
    return (f"{local_max.isoformat()} 15:00:00" if local_max else stamp_str), "live"


BROAD_CHANNEL_CONCEPTS = {
    "885338.TI",  # 融资融券
    "885520.TI",  # 沪股通
    "885694.TI",  # 深股通
    "885663.TI",  # 证金持股
    "885699.TI",  # ST板块
    "885742.TI",  # 摘帽
    "885916.TI",  # 同花顺漂亮100
    "886045.TI",  # 同花顺中特估100
    "886075.TI",  # 同花顺出海50
    "886096.TI",  # 同花顺新质50
    "886102.TI",  # 中国AI50
}


def load_or_sync_all_boards_map(
    cache_file: Path,
    legacy_sector_cache: Path,
    api_key: str,
    max_age_days: int = 7,
) -> dict[str, Any]:
    """
    Syncs and caches official Tonghuashun constituents across:
      - 90 个二级行业板块 (`881xxx.TI`, kind='industry')
      - 230 个三级细分行业板块 (`884xxx.TI`, kind='sub_industry')
      - 390 个概念板块 (`885xxx.TI` / `886xxx.TI`, kind='concept')
    Incrementally fetches only missing/new boards if cache is fresh (< max_age_days).
    """
    cached_boards: dict[str, dict[str, Any]] = {}
    cache_fresh = False
    if cache_file.exists():
        try:
            age_sec = time.time() - cache_file.stat().st_mtime
            raw = json.loads(cache_file.read_text(encoding="utf-8"))
            cached_boards = raw.get("boards") or {}
            cache_fresh = (age_sec < max_age_days * 86400) and len(cached_boards) >= 650
        except Exception:
            cached_boards = {}

    if not api_key and cached_boards:
        return _build_reverse_board_maps(cached_boards)

    ind_data = api_get("/api/a-share-index/catalog/ths-index-list", {"tag": "industry"}, api_key) or {}
    con_data = api_get("/api/a-share-index/catalog/ths-index-list", {"tag": "cn_concept"}, api_key) or {}

    catalog_entries: list[tuple[str, str, str]] = []
    for it in ind_data.get("item") or []:
        bc = str(it.get("thscode") or "").strip()
        nm = str(it.get("name") or bc).strip()
        if not bc:
            continue
        kind = "industry" if bc.startswith("881") else "sub_industry"
        catalog_entries.append((bc, nm, kind))

    for it in con_data.get("item") or []:
        bc = str(it.get("thscode") or "").strip()
        nm = str(it.get("name") or bc).strip()
        if bc:
            catalog_entries.append((bc, nm, "concept"))

    if cache_fresh:
        to_fetch = [(bc, nm, kd) for (bc, nm, kd) in catalog_entries if bc not in cached_boards]
    else:
        to_fetch = catalog_entries

    # Seed 881 industries from legacy_sector_cache if available ONLY when API fails
    if to_fetch:
        print(
            f"[Boards Sync] Syncing constituents for {len(to_fetch)} Tonghuashun boards "
            f"(total catalog={len(catalog_entries)}: 90行业 + 230细分行业 + 390概念)...",
            flush=True,
        )

        def fetch_one_board(item: tuple[str, str, str]) -> tuple[str, str, str, list[str]]:
            bc, nm, kd = item
            cons = api_get("/api/a-share-index/constituents/ths-stock-list", {"thscode": bc}, api_key, min_gap=0.11)
            codes = [st["thscode"] for st in ((cons or {}).get("item") or []) if st.get("thscode")]
            return bc, nm, kd, codes

        done = 0
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
            for bc, nm, kd, codes in ex.map(fetch_one_board, to_fetch):
                cached_boards[bc] = {"name": nm, "kind": kd, "codes": codes}
                done += 1
                if done % 150 == 0 or done == len(to_fetch):
                    print(f"[Boards Sync] Progress {done}/{len(to_fetch)} boards synced.", flush=True)

        # Keep catalog names fresh and prune retired codes
        valid_codes = {bc for bc, _, _ in catalog_entries}
        for bc, nm, kd in catalog_entries:
            if bc in cached_boards:
                cached_boards[bc]["name"] = nm
                cached_boards[bc]["kind"] = kd
        cached_boards = {bc: v for bc, v in cached_boards.items() if bc in valid_codes}

        cache_file.parent.mkdir(parents=True, exist_ok=True)
        cache_file.write_text(
            json.dumps({"updated_ts": int(time.time()), "boards": cached_boards}, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )

    maps = _build_reverse_board_maps(cached_boards)
    # Keep legacy sector_map_cache.json in sync for backward compatibility
    if maps["stock_to_sector"] and not legacy_sector_cache.exists():
        legacy_sector_cache.write_text(
            json.dumps({"stock_to_sector": maps["stock_to_sector"], "sector_names": maps["sector_names"]}, ensure_ascii=False),
            encoding="utf-8",
        )
    return maps


def _build_reverse_board_maps(boards: dict[str, dict[str, Any]]) -> dict[str, Any]:
    sector_names: dict[str, str] = {}
    sub_sector_names: dict[str, str] = {}
    concept_names: dict[str, str] = {}
    stock_to_sector: dict[str, str] = {}
    stock_to_sub_sector: dict[str, str] = {}
    stock_to_concepts: dict[str, list[str]] = {}

    for bc in sorted(boards.keys()):
        info = boards[bc]
        kd = info.get("kind")
        nm = info.get("name", bc)
        codes = info.get("codes") or []
        if kd == "industry":
            sector_names[bc] = nm
            for c in codes:
                if c not in stock_to_sector:
                    stock_to_sector[c] = bc
        elif kd == "sub_industry":
            sub_sector_names[bc] = nm
            for c in codes:
                if c not in stock_to_sub_sector:
                    stock_to_sub_sector[c] = bc
        elif kd == "concept":
            concept_names[bc] = nm
            for c in codes:
                stock_to_concepts.setdefault(c, []).append(bc)

    return {
        "boards": boards,
        "sector_names": sector_names,
        "sub_sector_names": sub_sector_names,
        "concept_names": concept_names,
        "stock_to_sector": stock_to_sector,
        "stock_to_sub_sector": stock_to_sub_sector,
        "stock_to_concepts": stock_to_concepts,
    }


def query_market_stock_changes_on_date(db_path: Path, target_date: str) -> tuple[dict[str, float], set[str]]:
    """
    Returns (stock_chg_pct_map, price_sealed_limit_up_set) across ALL active non-ST A-shares on `target_date` from DuckDB `v_daily_qfq`.
    Executes in ~30ms and enables exact constituent up-count / advancing-ratio / surge-count across all 710 boards!
    """
    import duckdb

    con = duckdb.connect(str(db_path), read_only=True)
    rows = con.execute(
        f"""
        WITH cal5 AS (
            SELECT date FROM (SELECT DISTINCT date FROM v_daily_qfq WHERE CAST(date AS VARCHAR) <= '{target_date}' ORDER BY date DESC LIMIT 5)
        ),
        recent AS (
            SELECT
                k.thscode,
                CAST(k.date AS VARCHAR) AS d_str,
                k.close,
                k.high,
                LAG(k.close) OVER (PARTITION BY k.thscode ORDER BY k.date ASC) AS prev_close
            FROM v_daily_qfq k
            JOIN cal5 c ON c.date = k.date
            WHERE k.volume > 0 AND k.close > 0
        )
        SELECT r.thscode, COALESCE(s.name, r.thscode) AS name, r.close, r.prev_close, r.high
        FROM recent r
        LEFT JOIN v_symbol s ON s.thscode = r.thscode
        WHERE r.d_str = '{target_date}'
        """
    ).fetchall()
    con.close()

    chg_map: dict[str, float] = {}
    sealed_lu: set[str] = set()
    for code, name, cl, pcl, hi in rows:
        if is_st_or_delisting(name):
            continue
        if pcl and pcl > 0:
            pct = ((float(cl) - float(pcl)) / float(pcl)) * 100.0
            chg_map[code] = pct
            if pct >= limit_up_threshold_pct(code) and abs(float(hi) - float(cl)) <= max(0.01, float(cl) * 0.0015):
                sealed_lu.add(code)
        else:
            chg_map[code] = 0.0
    return chg_map, sealed_lu


def compute_all_boards_strength(
    boards: dict[str, dict[str, Any]],
    stock_chg_map: dict[str, float],
    limit_up_codes: set[str],
    gap_board_codes: set[str],
    dates: list[str],
    api_key: str,
    recent_hist_cache_file: Path,
    use_live_snapshot: bool = True,
) -> dict[str, dict[str, Any]]:
    """
    Computes real-time/closing strength, market rank, limit-up count, and multi-stock co-movement breadth for all 710 boards:
      - 390 concept boards ranked 1..390
      - 230 sub-industry boards ranked 1..230
      - 90 industry boards ranked 1..90
    """
    all_bcodes = sorted(boards.keys())
    if not all_bcodes:
        return {}

    target_d = dates[-1]
    recent_dates = dates[-12:]
    hist_end_d = recent_dates[-2] if len(recent_dates) >= 2 else recent_dates[-1]

    raw_recent: dict[str, dict[str, float]] = {}
    if recent_hist_cache_file.exists():
        try:
            cached = json.loads(recent_hist_cache_file.read_text(encoding="utf-8"))
            if cached.get("hist_end_date") == hist_end_d:
                raw_recent = cached.get("raw_by_board") or {}
        except Exception:
            raw_recent = {}

    missing_b = [bc for bc in all_bcodes if bc not in raw_recent]
    if missing_b and api_key:
        start_dt = datetime.strptime(recent_dates[0], "%Y-%m-%d").replace(tzinfo=SH_TZ)
        end_dt = datetime.strptime(recent_dates[-1], "%Y-%m-%d").replace(hour=23, minute=59, tzinfo=SH_TZ)
        start_ms = int(start_dt.timestamp() * 1000)
        end_ms = int(end_dt.timestamp() * 1000)

        print(f"[Board Trend Sync] Caching 12-day historical trend for {len(missing_b)} boards (once/day)...", flush=True)
        for i in range(0, len(missing_b), 10):
            batch = missing_b[i : i + 10]
            data = api_get(
                "/api/a-share-index/prices/historical-batch",
                {"thscodes": ",".join(batch), "interval": "1d", "start": start_ms, "end": end_ms},
                api_key,
                min_gap=0.11,
            )
            for grp in (data or {}).get("item") or []:
                bc = grp["thscode"]
                bd_map: dict[str, float] = {}
                for bar in grp.get("item") or []:
                    d_str = datetime.fromtimestamp(bar["date_ms"] / 1000, tz=SH_TZ).strftime("%Y-%m-%d")
                    bd_map[d_str] = round(float(bar["close_price"]), 3)
                raw_recent[bc] = bd_map

        recent_hist_cache_file.parent.mkdir(parents=True, exist_ok=True)
        recent_hist_cache_file.write_text(
            json.dumps({"hist_end_date": hist_end_d, "raw_by_board": raw_recent}, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )

    live_chg_pct: dict[str, float] = {}
    if use_live_snapshot and api_key:
        for i in range(0, len(all_bcodes), 100):
            batch = all_bcodes[i : i + 100]
            snap = api_get("/api/a-share-index/prices/snapshot", {"thscodes": ",".join(batch)}, api_key, min_gap=0.11)
            ts_ms = (snap or {}).get("timestamp")
            snap_d = datetime.fromtimestamp(ts_ms / 1000, tz=SH_TZ).strftime("%Y-%m-%d") if ts_ms else target_d
            for it in (snap or {}).get("item") or []:
                bc = it.get("thscode")
                if not bc:
                    continue
                lp = _safe_float(it.get("last_price"))
                pct = _safe_float(it.get("price_change_ratio_pct"))
                if snap_d == target_d:
                    if lp and lp > 0:
                        raw_recent.setdefault(bc, {})[target_d] = round(lp, 3)
                    if pct is not None:
                        live_chg_pct[bc] = round(pct, 2)

    board_stats: dict[str, dict[str, Any]] = {}
    by_kind_codes: dict[str, list[str]] = {"concept": [], "sub_industry": [], "industry": []}

    for bc, binfo in boards.items():
        kd = binfo.get("kind", "concept")
        nm = binfo.get("name", bc)
        codes = binfo.get("codes") or []

        active_chgs = [stock_chg_map[c] for c in codes if c in stock_chg_map]
        mem_cnt = len(active_chgs)
        up_cnt = sum(1 for x in active_chgs if x > 0.0)
        surge_cnt = sum(1 for x in active_chgs if x >= 4.0)
        up_ratio = round((up_cnt / mem_cnt) * 100.0, 1) if mem_cnt > 0 else 0.0
        lu_cnt = sum(1 for c in codes if c in limit_up_codes)
        gap_cnt = sum(1 for c in codes if c in gap_board_codes)

        bd_hist = raw_recent.get(bc) or {}
        ordered_closes = [bd_hist[d] for d in recent_dates if d in bd_hist and bd_hist[d] > 0]

        if bc in live_chg_pct:
            chg_1d = live_chg_pct[bc]
        elif len(ordered_closes) >= 2 and ordered_closes[-2] > 0:
            chg_1d = round(((ordered_closes[-1] - ordered_closes[-2]) / ordered_closes[-2]) * 100.0, 2)
        elif active_chgs:
            chg_1d = round(sum(active_chgs) / len(active_chgs), 2)
        else:
            chg_1d = 0.0

        chg_3d = (
            round(((ordered_closes[-1] - ordered_closes[-4]) / ordered_closes[-4]) * 100.0, 2)
            if len(ordered_closes) >= 4 and ordered_closes[-4] > 0
            else chg_1d
        )
        chg_5d = (
            round(((ordered_closes[-1] - ordered_closes[-6]) / ordered_closes[-6]) * 100.0, 2)
            if len(ordered_closes) >= 6 and ordered_closes[-6] > 0
            else chg_3d
        )
        ma5_b = (sum(ordered_closes[-5:]) / 5.0) if len(ordered_closes) >= 5 else (ordered_closes[-1] if ordered_closes else 0.0)
        above_ma5 = bool(ordered_closes and ordered_closes[-1] >= ma5_b * 0.998)
        trend_up = above_ma5 and (chg_1d >= 0.4 or chg_3d >= 1.0)

        board_stats[bc] = {
            "code": bc,
            "name": nm,
            "kind": kd,
            "chg": chg_1d,
            "chg3d": chg_3d,
            "chg5d": chg_5d,
            "trendUp": trend_up,
            "rank": 999,
            "total": 0,
            "lu": lu_cnt,
            "up": up_cnt,
            "mem": mem_cnt,
            "upR": up_ratio,
            "srg": surge_cnt,
            "gapCnt": gap_cnt,
            "str": 0.0,
        }
        by_kind_codes.setdefault(kd, []).append(bc)

    # Assign exact market rank within each category (390 concepts, 230 sub-industries, 90 industries) & compute 0..100 strengthScore
    for kd, k_codes in by_kind_codes.items():
        if not k_codes:
            continue
        k_codes.sort(key=lambda c: (board_stats[c]["chg"], board_stats[c]["lu"], board_stats[c]["upR"]), reverse=True)
        tot = len(k_codes)
        for rk, c in enumerate(k_codes, start=1):
            st = board_stats[c]
            st["rank"] = rk
            st["total"] = tot

            rank_pct = 1.0 - ((rk - 1) / max(1, tot - 1))
            gain_rank_pts = rank_pct * 22.0 + max(0.0, min(18.0, (st["chg"] + 0.4) * 4.8))
            srg_density = st["srg"] / max(14, st["mem"])
            breadth_pts = (
                max(0.0, min(1.0, (st["upR"] - 32.0) / 56.0)) * 16.0
                + min(12.0, srg_density * 48.0 + min(4.5, st["srg"] * 0.45))
            )
            lu_density = st["lu"] / max(16, st["mem"])
            raw_lu_pts = min(18.0, st["lu"] * 2.8 + lu_density * 140.0)
            lu_dir_mult = 1.0 if st["chg"] >= 0.0 else (0.65 if st["chg"] >= -0.4 else 0.25)
            lu_pts = raw_lu_pts * lu_dir_mult
            trend_pts = max(0.0, min(9.0, st["chg3d"] * 2.1)) + (5.0 if st["trendUp"] else 0.0)
            st["str"] = round(max(0.0, min(100.0, gain_rank_pts + breadth_pts + lu_pts + trend_pts)), 1)

    return board_stats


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
    for i in range(0, len(sector_codes), 100):
        batch = sector_codes[i : i + 100]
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


def _fetch_all_limit_up_pool(params_base: dict[str, Any], api_key: str) -> dict[str, dict[str, Any]]:
    lu_map: dict[str, dict[str, Any]] = {}
    page = 1
    while page <= 6:
        p = dict(params_base)
        p["page"] = page
        p["size"] = 200
        raw = api_get("/api/a-share/special-data/limit-up-pool", p, api_key) or {}
        for x in raw.get("item") or []:
            if x.get("thscode"):
                lu_map[x["thscode"]] = x
        pag = raw.get("pagination") or {}
        total_pages = int(pag.get("pages") or 1)
        if page >= total_pages or not (raw.get("item") or []):
            break
        page += 1
    return lu_map


def fetch_live_catalysts_and_capital(dates: list[str], api_key: str) -> dict[str, Any]:
    if not api_key:
        return {"anom": {}, "neg_anom": set(), "sky": {}, "hot": {}, "lu": {}, "lb": set(), "severe_mon": set(), "lhb": {}}

    latest_d = dates[-1]
    now_sh_d = datetime.now(tz=SH_TZ).strftime("%Y-%m-%d")
    pool_params: dict[str, Any] = {}
    if latest_d < now_sh_d:
        dt_sh = datetime.strptime(latest_d, "%Y-%m-%d").replace(tzinfo=SH_TZ)
        pool_params["date_ms"] = int(dt_sh.timestamp() * 1000)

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
    lu_map = _fetch_all_limit_up_pool(pool_params, api_key)
    lb_params = dict(pool_params)
    lb_params.update({"page": 1, "size": 200})
    lb_raw = api_get("/api/a-share/special-data/limit-break-pool", lb_params, api_key) or {}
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


def _report_cn_label(report: str | None) -> str:
    if not report or "-" not in report:
        return "最新季报"
    y_str, q_str = report.split("-", 1)
    q_map = {"1": "一季报", "2": "中报", "3": "三季报", "4": "年报"}
    return f"{y_str[-2:]}{q_map.get(q_str, '季报')}"


def _growth_pct(cur: float | None, base: float | None, min_abs_base: float = 1000.0) -> float | None:
    if cur is None or base is None or abs(base) < min_abs_base:
        return None
    return round(((cur - base) / abs(base)) * 100.0, 2)


def _fetch_quarterly_yoy_qoq_batch(codes: list[str], api_key: str) -> dict[str, dict[str, Any]]:
    """
    Batch-fetches quarterly cumulative income statements (10 stocks/request) from Tonghuashun
    `/api/a-share/financials/income-statements-batch`, derives exact single-quarter (`单季`) revenue &
    parent net profit, and computes both cumulative YoY (`三季报同比`), single-quarter YoY (`单季同比`),
    and single-quarter sequential QoQ (`三季报环比`, e.g. 26Q3单季 vs 26Q2单季).
    """
    q_to_num = {"Q1": 1, "Q2": 2, "Q3": 3, "Q4": 4}
    out: dict[str, dict[str, Any]] = {}
    if not codes or not api_key:
        return out

    batches = [codes[i : i + 10] for i in range(0, len(codes), 10)]

    def fetch_batch(batch: list[str]) -> list[dict[str, Any]]:
        data = api_get(
            "/api/a-share/financials/income-statements-batch",
            {"thscodes": ",".join(batch), "period": "quarterly", "limit": 8},
            api_key,
            min_gap=0.11,
        )
        return (data or {}).get("item") or []

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
        for grp_list in ex.map(fetch_batch, batches):
            for grp in grp_list:
                code = grp.get("thscode")
                stmts = grp.get("item") or grp.get("statements") or []
                if not code or not stmts:
                    continue

                ytd_np: dict[tuple[int, int], float] = {}
                ytd_rev: dict[tuple[int, int], float] = {}
                for st in stmts:
                    fy = st.get("fiscal_year")
                    fp = str(st.get("fiscal_period") or "").upper().strip()
                    if fy is None or fp not in q_to_num:
                        continue
                    key = (int(fy), q_to_num[fp])
                    np_val = _safe_float(st.get("parent_holder_net_profit"))
                    if np_val is None:
                        np_val = _safe_float(st.get("net_profit"))
                    rev_val = _safe_float(st.get("operating_income"))
                    if np_val is not None:
                        ytd_np[key] = np_val
                    if rev_val is not None:
                        ytd_rev[key] = rev_val

                all_keys = sorted(set(ytd_np.keys()) | set(ytd_rev.keys()), reverse=True)
                if not all_keys:
                    continue
                ly, lq = all_keys[0]

                def single_val(store: dict[tuple[int, int], float], y: int, q: int) -> float | None:
                    cur_v = store.get((y, q))
                    if cur_v is None:
                        return None
                    if q == 1:
                        return cur_v
                    prev_v = store.get((y, q - 1))
                    if prev_v is None:
                        return None
                    return cur_v - prev_v

                prev_y, prev_q = (ly, lq - 1) if lq >= 2 else (ly - 1, 4)

                s_np_now = single_val(ytd_np, ly, lq)
                s_np_prev_q = single_val(ytd_np, prev_y, prev_q)
                s_np_last_y = single_val(ytd_np, ly - 1, lq)

                s_rev_now = single_val(ytd_rev, ly, lq)
                s_rev_prev_q = single_val(ytd_rev, prev_y, prev_q)
                s_rev_last_y = single_val(ytd_rev, ly - 1, lq)

                rep_code = f"{ly}-{lq}"
                out[code] = {
                    "incReport": rep_code,
                    "incReportLabel": f"{str(ly)[-2:]}Q{lq}",
                    "incReportCn": _report_cn_label(rep_code),
                    "calcProfitYoy": _growth_pct(ytd_np.get((ly, lq)), ytd_np.get((ly - 1, lq))),
                    "qProfitYoy": _growth_pct(s_np_now, s_np_last_y),
                    "profitQoq": _growth_pct(s_np_now, s_np_prev_q),
                    "calcRevYoy": _growth_pct(ytd_rev.get((ly, lq)), ytd_rev.get((ly - 1, lq))),
                    "qRevYoy": _growth_pct(s_rev_now, s_rev_last_y),
                    "revQoq": _growth_pct(s_rev_now, s_rev_prev_q),
                }
    return out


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
        "schemaVer": 2,
        "report": report,
        "reportLabel": rep_label,
        "reportCn": _report_cn_label(report),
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

    need_indicators: list[str] = []
    need_qoq: list[str] = []
    for c in codes:
        entry = cache.get(c)
        fresh_base = (
            bool(entry)
            and entry.get("report") in periods
            and (now_ts - float(entry.get("ts") or 0)) < ttl_days * 86400
        )
        if not fresh_base:
            need_indicators.append(c)
            need_qoq.append(c)
        elif int(entry.get("schemaVer") or 1) < 2:
            need_qoq.append(c)

    dirty = False
    if need_indicators and api_key:
        print(
            f"[Fundamentals Sync] Fetching Tonghuashun {primary_rep} financial indicators for {len(need_indicators)} stocks...",
            flush=True,
        )

        def fetch_one_fin(code: str) -> tuple[str, dict[str, Any]]:
            for rep in periods:
                raw = api_get("/api/a-share/financials/indicators", {"thscode": code, "report": rep}, api_key, min_gap=0.11)
                parsed = _parse_indicators_payload(raw, rep)
                if parsed is not None:
                    return code, parsed
            return code, {
                "schemaVer": 2,
                "report": primary_rep,
                "reportLabel": f"{primary_rep.split('-')[0][-2:]}Q{primary_rep.split('-')[1]}",
                "reportCn": _report_cn_label(primary_rep),
                "ts": int(time.time()),
            }

        done_cnt = 0
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
            futures = {ex.submit(fetch_one_fin, c): c for c in need_indicators}
            for fut in concurrent.futures.as_completed(futures):
                c, parsed = fut.result()
                cache[c] = parsed
                dirty = True
                done_cnt += 1
                if done_cnt % 100 == 0 or done_cnt == len(need_indicators):
                    print(f"[Fundamentals Sync] Indicators progress {done_cnt}/{len(need_indicators)}.", flush=True)

    if need_qoq and api_key:
        print(
            f"[Fundamentals Sync] Syncing quarterly YoY & single-quarter QoQ (income-statements-batch) for {len(need_qoq)} stocks...",
            flush=True,
        )
        qoq_map = _fetch_quarterly_yoy_qoq_batch(need_qoq, api_key)
        for c in need_qoq:
            ent = dict(cache.get(c) or {})
            qinfo = qoq_map.get(c) or {}
            rep = ent.get("report") or qinfo.get("incReport") or primary_rep
            ent["report"] = rep
            if "-" in rep:
                ys, qs = rep.split("-", 1)
                ent["reportLabel"] = f"{ys[-2:]}Q{qs}"
            ent["reportCn"] = _report_cn_label(rep)
            if ent.get("profitYoy") is None and qinfo.get("calcProfitYoy") is not None:
                ent["profitYoy"] = qinfo["calcProfitYoy"]
            if ent.get("revYoy") is None and qinfo.get("calcRevYoy") is not None:
                ent["revYoy"] = qinfo["calcRevYoy"]
            ent["qProfitYoy"] = qinfo.get("qProfitYoy")
            ent["profitQoq"] = qinfo.get("profitQoq")
            ent["qRevYoy"] = qinfo.get("qRevYoy")
            ent["revQoq"] = qinfo.get("revQoq")
            ent["schemaVer"] = 2
            ent.setdefault("ts", int(time.time()))
            cache[c] = ent
            dirty = True

    if dirty:
        cache_file.parent.mkdir(parents=True, exist_ok=True)
        cache_file.write_text(json.dumps(cache, ensure_ascii=False), encoding="utf-8")

    return {c: cache.get(c, {}) for c in codes}


def load_or_fetch_consensus_eps(
    cache_file: Path,
    ttl_hours: float = 12.0,
) -> dict[str, dict[str, Any]]:
    """
    Fetches and caches full-market institutional consensus diluted EPS (2026E, 2027E, 2028E + analyst org count)
    from Eastmoney's public institutional forecast table `RPT_WEB_RESPREDICT` (~2,765 covered A-shares, 6 pages).
    Gracefully falls back to existing cache if network is unreachable.
    """
    cached_items: dict[str, dict[str, Any]] = {}
    now_ts = time.time()
    if cache_file.exists():
        try:
            raw = json.loads(cache_file.read_text(encoding="utf-8"))
            cached_items = raw.get("items") or {}
            upd_ts = float(raw.get("updated_ts") or 0)
            if cached_items and len(cached_items) >= 1000 and (now_ts - upd_ts) < ttl_hours * 3600:
                return cached_items
        except Exception:
            cached_items = {}

    def fetch_page(page_num: int) -> tuple[int, list[dict[str, Any]]]:
        url = (
            "https://datacenter-web.eastmoney.com/api/data/v1/get"
            "?reportName=RPT_WEB_RESPREDICT"
            "&columns=SECUCODE,RATING_ORG_NUM,YEAR1,YEAR_MARK1,EPS1,YEAR2,YEAR_MARK2,EPS2,YEAR3,YEAR_MARK3,EPS3,YEAR4,YEAR_MARK4,EPS4"
            f"&pageNumber={page_num}&pageSize=500"
        )
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=18) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        res = body.get("result") or {}
        return int(res.get("pages") or 1), (res.get("data") or [])

    try:
        total_pages, first_rows = fetch_page(1)
        all_rows = list(first_rows)
        if total_pages > 1:
            rem_pages = list(range(2, min(total_pages, 15) + 1))
            with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
                for _p, p_rows in ex.map(fetch_page, rem_pages):
                    all_rows.extend(p_rows)

        fresh_items: dict[str, dict[str, Any]] = {}
        for row in all_rows:
            sc = str(row.get("SECUCODE") or "").strip()
            if not sc:
                continue
            by_yr: dict[int, float] = {}
            for idx in (1, 2, 3, 4):
                yr = row.get(f"YEAR{idx}")
                eps = _safe_float(row.get(f"EPS{idx}"))
                if yr is not None and eps is not None:
                    try:
                        by_yr[int(yr)] = round(eps, 4)
                    except (ValueError, TypeError):
                        pass
            fresh_items[sc] = {
                "orgCnt": int(row.get("RATING_ORG_NUM") or 0),
                "eps2026": by_yr.get(2026),
                "eps2027": by_yr.get(2027),
                "eps2028": by_yr.get(2028),
            }

        if len(fresh_items) >= 500:
            cache_file.parent.mkdir(parents=True, exist_ok=True)
            cache_file.write_text(
                json.dumps(
                    {
                        "updated_ts": int(now_ts),
                        "updated_at": datetime.now(tz=SH_TZ).strftime("%Y-%m-%d %H:%M:%S"),
                        "count": len(fresh_items),
                        "items": fresh_items,
                    },
                    ensure_ascii=False,
                    separators=(",", ":"),
                ),
                encoding="utf-8",
            )
            print(f"[Forward PE Sync] Cached 2026E/2027E/2028E institutional consensus EPS for {len(fresh_items)} A-shares.", flush=True)
            return fresh_items
    except Exception as exc:
        print(f"[Forward PE Sync Warning] Live consensus fetch failed ({exc}); using cached fallback ({len(cached_items)} stocks).", flush=True)

    return cached_items


def query_latest_unadjusted_closes(db_path: Path, codes: list[str]) -> dict[str, float]:
    """
    Queries each stock's latest unadjusted market price from `raw_kline_daily` so 2027E/2028E Forward PE
    (`unadjusted_price / diluted_consensus_EPS`) dynamically updates with every 30-min & closing price snapshot.
    """
    if not codes or not db_path.exists():
        return {}
    import duckdb

    con = duckdb.connect(str(db_path), read_only=True)
    placeholders = ",".join(f"'{c}'" for c in sorted(set(codes)))
    rows = con.execute(
        f"""
        SELECT thscode, arg_max(close, date) AS latest_raw_close
        FROM raw_kline_daily
        WHERE thscode IN ({placeholders}) AND close > 0 AND volume > 0
        GROUP BY thscode
        """
    ).fetchall()
    con.close()
    return {str(c): float(px) for c, px in rows if px and float(px) > 0}


def _calc_forward_pe(raw_price: float | None, eps: float | None) -> float | None:
    if raw_price is None or raw_price <= 0 or eps is None or abs(eps) < 1e-4:
        return None
    return round(raw_price / eps, 1)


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


def _compact_board_stat(st: dict[str, Any] | None) -> dict[str, Any] | None:
    if not st:
        return None
    return {
        "code": st["code"],
        "name": st["name"],
        "kind": st["kind"],
        "chg": st["chg"],
        "chg3d": st["chg3d"],
        "trendUp": st["trendUp"],
        "rank": st["rank"],
        "total": st["total"],
        "lu": st["lu"],
        "up": st["up"],
        "mem": st["mem"],
        "upR": st["upR"],
        "srg": st["srg"],
        "str": st["str"],
    }


def extract_stock_concepts_and_resonance(
    code: str,
    scode: str,
    board_maps: dict[str, Any],
    board_stats: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """
    For a single stock, resolves:
      1) `concepts`: Top 6 strongest official Tonghuashun thematic concepts (with chg, rank/390, lu, up/mem/upR, srg, str)
      2) `subSector`: 230 sub-industry stats (chg, rank/230, lu, up/mem/upR, str)
      3) `sectorStats`: 90 industry stats (chg, rank/90, lu, up/mem/upR, str)
      4) `resonanceScore` (0..100), co-movement flags, and human-readable `resonanceSummary`
    """
    ind_stat = _compact_board_stat(board_stats.get(scode))
    sub_code = (board_maps.get("stock_to_sub_sector") or {}).get(code)
    sub_stat = _compact_board_stat(board_stats.get(sub_code)) if sub_code else None

    raw_c_codes = (board_maps.get("stock_to_concepts") or {}).get(code) or []
    thematic_codes = [bc for bc in raw_c_codes if bc not in BROAD_CHANNEL_CONCEPTS]
    chosen_codes = thematic_codes if thematic_codes else raw_c_codes

    all_c_stats = [_compact_board_stat(board_stats.get(bc)) for bc in chosen_codes if bc in board_stats]
    all_c_stats = [x for x in all_c_stats if x is not None]
    all_c_stats.sort(key=lambda x: (1 if x["chg"] >= 0.0 else 0, x["str"], x["chg"], x["upR"]), reverse=True)

    candidates: list[dict[str, Any]] = list(all_c_stats)
    if sub_stat is not None:
        candidates.append(sub_stat)
    if not candidates and ind_stat is not None:
        candidates.append(ind_stat)

    candidates.sort(key=lambda x: (1 if x["chg"] >= 0.0 else 0, x["str"], x["chg"], x["upR"]), reverse=True)

    if not candidates:
        return {
            "concepts": [],
            "conceptCnt": 0,
            "subSector": sub_stat,
            "sectorStats": ind_stat,
            "leadBoard": None,
            "resonanceScore": 35.0,
            "strongThemeCnt": 0,
            "isStrongResonance": False,
            "hasPositiveComovement": True,
            "isLoneWolfWeakBoard": False,
            "resonanceSummary": "",
        }

    lead = candidates[0]
    strong_themes = [
        b for b in candidates
        if (b["chg"] >= 0.25 and b["upR"] >= 45.0 and b["up"] >= 4 and (b["rank"] / max(1, b["total"]) <= 0.12 or b["chg"] >= 0.75))
        or (b["chg"] >= 0.0 and b["str"] >= 57.0)
    ]

    base_str = lead["str"] * 0.54
    up_r, up_n, srg_n, lu_n = lead["upR"], lead["up"], lead["srg"], lead["lu"]
    if up_r >= 80.0 and up_n >= 8:
        breadth_p = 14.0
    elif up_r >= 65.0 and up_n >= 6:
        breadth_p = 11.5
    elif up_r >= 50.0 and up_n >= 5:
        breadth_p = 8.0
    elif up_r >= 42.0 and lead["chg"] >= 0.15:
        breadth_p = 4.5
    else:
        breadth_p = 0.0

    srg_den = srg_n / max(14, lead["mem"])
    lu_den = lu_n / max(16, lead["mem"])
    surge_p = min(10.0, (srg_den * 38.0 + lu_den * 85.0 + min(3.5, lu_n * 1.1)) * (1.0 if lead["chg"] >= -0.1 else 0.25))

    if lead["chg"] >= 1.0 and lead["trendUp"]:
        trend_p = 8.0
    elif lead["chg"] >= 0.3 or (lead["chg3d"] >= 1.5 and lead["trendUp"]):
        trend_p = 5.5
    else:
        trend_p = 0.0

    rk_ratio = lead["rank"] / max(1, lead["total"])
    if rk_ratio <= 0.05:
        rank_p = 6.5
    elif rk_ratio <= 0.12:
        rank_p = 4.0
    elif rk_ratio <= 0.22:
        rank_p = 1.8
    else:
        rank_p = 0.0

    if len(strong_themes) >= 3:
        multi_p = 9.5
    elif len(strong_themes) == 2:
        multi_p = 6.5
    elif len(strong_themes) == 1 and ind_stat and ind_stat["chg"] >= 0.4 and ind_stat["upR"] >= 50.0:
        multi_p = 4.0
    else:
        multi_p = 0.0

    res_score = round(max(0.0, min(100.0, base_str + breadth_p + surge_p + trend_p + rank_p + multi_p)), 1)
    is_strong_res = (
        (res_score >= 52.0)
        and (lead["chg"] >= 0.10)
        and (lead["upR"] >= 45.0)
        and (lead["up"] >= 4)
        and (rk_ratio <= 0.12 or lead["chg"] >= 0.80)
    )
    has_pos_comove = (
        (lead["chg"] >= 0.05 and lead["upR"] >= 44.0 and lead["up"] >= 4)
        or (lead["chg"] >= -0.15 and rk_ratio <= 0.08 and lead["upR"] >= 42.0)
    )
    is_lone_wolf = (lead["chg"] < -0.40) and (lead["upR"] < 36.0)

    kd_lbl = "概念" if lead["kind"] == "concept" else ("细分" if lead["kind"] == "sub_industry" else "行业")
    lu_txt = f" · 涨停{lead['lu']}家" if lead["lu"] > 0 else ""
    summary = (
        f"主线{kd_lbl}【{lead['name']}】当日{lead['chg']:+.2f}%"
        f"(#{lead['rank']}/{lead['total']}{lu_txt} · {lead['up']}/{lead['mem']}只[{lead['upR']:.0f}%]同步上涨)"
    )
    if len(strong_themes) >= 2:
        b2 = strong_themes[1]
        summary += f" + 【{b2['name']}】({b2['chg']:+.2f}%, #{b2['rank']}/{b2['total']})共振"

    return {
        "concepts": all_c_stats[:6],
        "conceptCnt": len(all_c_stats),
        "subSector": sub_stat,
        "sectorStats": ind_stat,
        "leadBoard": lead,
        "resonanceScore": res_score,
        "strongThemeCnt": len(strong_themes),
        "isStrongResonance": is_strong_res,
        "hasPositiveComovement": has_pos_comove,
        "isLoneWolfWeakBoard": is_lone_wolf,
        "resonanceSummary": summary,
    }


def _calc_elapsed_trading_minutes(stamp_str: str, session_mode: str) -> float:
    """Estimate elapsed A-share continuous auction trading minutes (20..240) for intraday volume pace adjustment."""
    if session_mode != "intraday" or not stamp_str:
        return 240.0
    m = re.search(r"(\d{1,2}):(\d{2})", stamp_str)
    if not m:
        return 240.0
    mins = int(m.group(1)) * 60 + int(m.group(2))
    if mins < 570:  # Before 09:30
        return 240.0
    if mins <= 690:  # 09:30..11:30
        return float(max(20, mins - 570))
    if mins < 780:  # 11:30..13:00 lunch break
        return 120.0
    if mins < 900:  # 13:00..15:00
        return float(min(240, 120 + (mins - 780)))
    return 240.0


def detect_bottom_volume_surge(
    t_bars: list[list[float]],
    elapsed_mins: float = 240.0,
) -> tuple[bool, float]:
    """
    Identify genuine `底部放量` (Bottom Volume Surge):
      1. Multi-month bottom zone: price sits in the bottom 45% of its 120..135 trading-day QFQ range
         (`pos_all <= 0.45`), with recent 15-day base near the cycle trough (`base_pos_all <= 0.25`),
         at least 16% below the multi-month peak (`c_now <= hi_all * 0.84`), and real prior range >= 18%.
      2. Quiet bottom consolidation baseline: compares pace-adjusted volume against the pre-breakout
         trimmed quiet volume (`t_bars[-28:-4]`), avoiding high-volume sell-offs or high-peak distribution.
      3. Triggers on either a strong bullish volume breakout today (`>= 1.80x` quiet baseline) OR a
         sustained 3-day bottom volume pile holding firm above MA5 without dumping.
    """
    if len(t_bars) < 25:
        return (False, 1.0)

    win_all = t_bars[-min(135, len(t_bars)) :]
    hi_all = max(b[1] for b in win_all)
    lo_all = min(b[2] for b in win_all)
    if lo_all <= 0 or hi_all <= lo_all * 1.18:
        return (False, 1.0)

    o_now, h_now, l_now, c_now, vol_now, amt_now = t_bars[-1]
    c_prev = t_bars[-2][3] if len(t_bars) >= 2 and t_bars[-2][3] > 0 else o_now
    chg_pct = ((c_now - c_prev) / c_prev) * 100.0 if c_prev > 0 else 0.0
    close_pos = (c_now - l_now) / (h_now - l_now) if h_now > l_now + 1e-6 else 1.0

    pos_all = (c_now - lo_all) / (hi_all - lo_all)
    recent_lo15 = min(b[2] for b in t_bars[-15:])
    base_pos_all = (recent_lo15 - lo_all) / (hi_all - lo_all)
    if not (pos_all <= 0.45 and base_pos_all <= 0.25 and c_now <= hi_all * 0.84):
        return (False, 1.0)

    pre_bars = t_bars[-28:-4] if len(t_bars) >= 28 else t_bars[:-4]
    hist_vols = sorted(b[4] for b in pre_bars if b[4] > 0)
    if len(hist_vols) < 5:
        return (False, 1.0)

    trim_n = max(5, int(len(hist_vols) * 0.75))
    quiet_vol = sum(hist_vols[:trim_n]) / trim_n
    avg_pre_vol = sum(hist_vols) / len(hist_vols)
    if quiet_vol <= 0 or avg_pre_vol <= 0:
        return (False, 1.0)

    pace = min(3.8, 240.0 / max(20.0, elapsed_mins)) if elapsed_mins < 240.0 else 1.0
    if amt_now * pace < 0.50:
        return (False, 1.0)

    eff_vol_today = vol_now * pace
    vr_quiet_today = eff_vol_today / quiet_vol
    vr_avg_today = eff_vol_today / avg_pre_vol

    is_today_surge = (
        chg_pct > 0.3
        and c_now >= o_now * 0.996
        and close_pos >= 0.42
        and vr_quiet_today >= 1.80
        and vr_avg_today >= 1.45
    )

    ma5 = sum(b[3] for b in t_bars[-5:]) / min(5, len(t_bars))
    has_pile_spark = False
    start_k = max(1, len(t_bars) - 4)
    for k in range(start_k, len(t_bars)):
        bk = t_bars[k]
        bp_c = t_bars[k - 1][3] if t_bars[k - 1][3] > 0 else bk[0]
        b_chg = ((bk[3] - bp_c) / bp_c) * 100.0 if bp_c > 0 else 0.0
        b_eff_vol = bk[4] * pace if k == len(t_bars) - 1 else bk[4]
        if b_chg >= 1.5 and bk[3] >= bk[0] and (b_eff_vol / quiet_vol) >= 2.30:
            has_pile_spark = True
            break

    recent3_vols = [t_bars[-3][4], t_bars[-2][4], eff_vol_today] if len(t_bars) >= 3 else [eff_vol_today]
    mean_3d_vr = (sum(recent3_vols) / len(recent3_vols)) / quiet_vol
    is_bottom_pile = (
        has_pile_spark
        and mean_3d_vr >= 1.85
        and vr_quiet_today >= 1.40
        and chg_pct >= -0.8
        and c_now >= o_now * 0.992
        and c_now >= ma5 * 0.995
    )

    if is_today_surge or is_bottom_pile:
        mult = round(max(vr_quiet_today, mean_3d_vr if is_bottom_pile else vr_quiet_today), 2)
        return (True, mult)
    return (False, round(vr_quiet_today, 2))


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
    res_profile: dict[str, Any] | None = None,
    consensus_info: dict[str, Any] | None = None,
    raw_price: float | None = None,
    elapsed_mins: float = 240.0,
) -> dict[str, Any]:
    """
    Compute BOTH:
      1) Daily Top-20 4-Pillar Breakout Score (`totalScore` = 技术36 + 板块共振20 + 个股催化24 + 基本面20)
      2) Dedicated Top-5 Close-Buy Next-Day Surge Score (`closeBuyScore` 0..100 + `eligibleTop5` + `closeBuyReason`)
         prioritizing stocks whose theme is strengthening & multi-stock peers are advancing synchronously (`板块共振` 26分),
         while strictly requiring buyability at close (`!is_limit_sealed`, `close_pos >= 0.72` or `>= 0.62` under strong resonance).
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
    is_bottom_vol, bottom_vol_mult = detect_bottom_volume_surge(t_bars, elapsed_mins)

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

    # --- 1. Technical Breakout Posture (0..36) ---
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

    raw_tech_42 = min(42.0, attack_pts + gap_pts + trend_vol_pts + alpha_pts + (2.2 if is_bottom_vol else 0.0))
    tech_score = round(raw_tech_42 * (36.0 / 42.0), 1)

    # --- 2. Board / Concept Theme Resonance (0..20 in Top-20; 0..26 in Top-5) ---
    if res_profile is not None:
        res_score_100 = float(res_profile["resonanceScore"])
        is_strong_res = bool(res_profile["isStrongResonance"])
        has_pos_comove = bool(res_profile["hasPositiveComovement"])
        is_lone_wolf = bool(res_profile["isLoneWolfWeakBoard"])
        res_summary = str(res_profile.get("resonanceSummary") or "")
        lead_board = res_profile.get("leadBoard")
        stock_concepts = res_profile.get("concepts") or []
    else:
        # Fallback when historical backfill runs without full concept snapshot
        fallback_str = max(15.0, min(88.0, 42.0 + sec_chg_1d * 11.0 + sec_anom_cnt * 4.5))
        res_score_100 = round(fallback_str, 1)
        is_strong_res = sec_chg_1d >= 1.2 or sec_anom_cnt >= 3
        has_pos_comove = sec_chg_1d >= -0.2
        is_lone_wolf = sec_chg_1d < -1.0 and sec_anom_cnt == 0
        res_summary = f"行业【{sec_name}】当日{sec_chg_1d:+.2f}%"
        lead_board = None
        stock_concepts = []

    resonance_pts = round(max(0.0, min(20.0, res_score_100 * 0.20)), 1)

    # --- 3. Individual Stock Catalyst & Smart-Money Capital (0..24) ---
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

    catalyst_score = round(max(0.0, min(24.0, (cat_pts + lhb_pts + heat_pts) * (24.0 / 28.5))), 1)

    # --- 4. Fundamental Earnings & Forward PE Valuation Resonance (0..20) ---
    pe_ttm = val_info.get("pe_ttm")
    pb_mrq = val_info.get("pb_mrq")
    roe = fin_info.get("roe")
    deduct_roe = fin_info.get("deductRoe")
    core_roe = deduct_roe if deduct_roe is not None else roe
    profit_yoy = fin_info.get("profitYoy")
    profit_qoq = fin_info.get("profitQoq")
    q_profit_yoy = fin_info.get("qProfitYoy")
    rev_yoy = fin_info.get("revYoy")
    rev_qoq = fin_info.get("revQoq")
    q_rev_yoy = fin_info.get("qRevYoy")
    gross_margin = fin_info.get("grossMargin")
    debt_ratio = fin_info.get("debtRatio")

    cons = consensus_info or {}
    unadj_px = raw_price if (raw_price is not None and raw_price > 0) else c_now
    eps_2026 = _safe_float(cons.get("eps2026"))
    eps_2027 = _safe_float(cons.get("eps2027"))
    eps_2028 = _safe_float(cons.get("eps2028"))
    org_cnt = int(cons.get("orgCnt") or 0)
    pe_2026 = _calc_forward_pe(unadj_px, eps_2026)
    pe_2027 = _calc_forward_pe(unadj_px, eps_2027)
    pe_2028 = _calc_forward_pe(unadj_px, eps_2028)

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

    if profit_qoq is not None:
        if profit_qoq >= 25.0:
            f_pts += 2.2
        elif profit_qoq >= 5.0:
            f_pts += 1.2

    if rev_yoy is not None:
        if rev_yoy >= 25.0:
            f_pts += 4.8
        elif rev_yoy >= 10.0:
            f_pts += 3.4
        elif rev_yoy > 0:
            f_pts += 1.8
        elif rev_yoy < -20.0:
            f_pts -= 2.0

    best_val_pe = pe_2027 if (pe_2027 is not None and pe_2027 > 0) else pe_ttm
    if best_val_pe is not None and 0 < best_val_pe <= 30.0:
        f_pts += 4.8
    elif best_val_pe is not None and 30.0 < best_val_pe <= 65.0:
        f_pts += 3.8
    elif best_val_pe is not None and 65.0 < best_val_pe <= 130.0:
        f_pts += 2.0

    fund_score = round(max(0.0, min(20.0, f_pts * (20.0 / 26.5))), 1)

    # --- 5. Risk Traps & Multi-Factor Resonance ---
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
    if is_strong_res and (has_direct_catalyst or has_positive_earnings) and chg_pct >= 2.0:
        synergy_pts = 5.5
    elif has_direct_catalyst and has_positive_earnings and chg_pct >= 2.0:
        synergy_pts = 4.5
    elif is_strong_res and is_20d_breakout and vol_ratio >= 1.25 and chg_pct >= 2.2:
        synergy_pts = 4.2
    elif has_strong_earnings and is_20d_breakout and vol_ratio >= 1.25 and chg_pct >= 2.5:
        synergy_pts = 3.5

    lone_wolf_penalty = 5.5 if is_lone_wolf else 0.0
    trap_penalty = 16.0 if (risk_flags or earnings_collapsing) else 0.0
    total_score = round(
        max(10.0, min(99.5, tech_score + resonance_pts + catalyst_score + fund_score + synergy_pts - trap_penalty - lone_wolf_penalty)),
        1,
    )

    eligible_top20 = (
        bool(gaps)
        and (len(risk_flags) == 0)
        and (not earnings_collapsing)
        and (not is_lone_wolf)
        and (chg_pct >= 1.8 and c_now >= o_now)
        and (close_pos >= 0.50)
        and (c_now >= ma5 and c_now >= ma10)
        and (delta_rsi > 0)
        and (dist_gap <= 28.0)
        and (amt_now >= 0.8)
        and ((core_roe is None) or core_roe > -2.0)
        and (
            has_direct_catalyst
            or (is_strong_res and chg_pct >= 2.0 and vol_ratio >= 1.08)
            or (has_strong_earnings and has_pos_comove and chg_pct >= 2.5 and vol_ratio >= 1.15)
        )
    )

    # --- 6. Dedicated "精选 5 只：收盘可买 + 板块走强多股共振优先 + 次日大涨" Model (`closeBuyScore`) ---
    lim_thresh = limit_up_threshold_pct(code)
    is_limit_sealed = ((lu_it is not None) and not in_lb) or (chg_pct >= lim_thresh)
    is_yang_fanbao = (
        (c_prev < o_prev or (len(t_bars) >= 3 and c_prev < t_bars[-3][3]))
        and (c_now > h_prev)
        and (close_pos >= 0.78)
        and (amt_vs_yest >= 1.12)
    )

    # 26-point Board Resonance pillar ensures strengthening themes with synchronous multi-stock lift rank first!
    cb_res_pts = round(max(0.0, min(26.0, res_score_100 * 0.26)), 1)
    cb_tail_pts = max(0.0, min(11.0, ((close_pos - 0.50) / 0.50) * 11.0))
    if code.startswith(("30", "68")):
        cb_chg_pts = 8.0 if (3.5 <= chg_pct <= 15.0) else (5.8 if (2.0 <= chg_pct < 3.5 or 15.0 < chg_pct < lim_thresh) else 0.0)
    else:
        cb_chg_pts = 8.0 if (2.5 <= chg_pct <= 8.8) else (5.8 if (1.8 <= chg_pct < 2.5 or 8.8 < chg_pct < lim_thresh) else 0.0)

    cb_struct_pts = 0.0
    if is_yang_fanbao:
        cb_struct_pts += 8.0
    if 1 <= g0["lag"] <= 4:
        cb_struct_pts += 4.2
    elif g0["lag"] == 0 and c_now >= o_now * 1.012:
        cb_struct_pts += 3.8
    if len(gaps) >= 2:
        cb_struct_pts += 2.2
    if is_20d_breakout:
        cb_struct_pts += 3.2
    cb_struct_pts = min(15.0, cb_struct_pts)

    cb_vol_pts = 0.0
    if 1.25 <= vol_ratio <= 4.2:
        cb_vol_pts += 7.5
    elif 1.0 <= vol_ratio < 1.25 or 4.2 < vol_ratio <= 5.5:
        cb_vol_pts += 4.8
    if amt_vs_yest >= 1.15:
        cb_vol_pts += 4.0
    if 1.5 <= amt_now <= 75.0:
        cb_vol_pts += 4.5
    elif 0.8 <= amt_now < 1.5 or amt_now > 75.0:
        cb_vol_pts += 2.8
    cb_vol_pts = min(16.0, cb_vol_pts)

    cb_cat_pts = min(13.0, catalyst_score * 0.55)
    cb_fund_pts = min(11.0, fund_score * 0.55)

    close_buy_score = round(
        max(
            10.0,
            min(
                99.5,
                cb_res_pts + cb_tail_pts + cb_chg_pts + cb_struct_pts + cb_vol_pts + cb_cat_pts + cb_fund_pts
                + (2.2 if is_bottom_vol else 0.0)
                - trap_penalty - lone_wolf_penalty,
            ),
        ),
        1,
    )

    min_cpos = 0.60 if is_strong_res else 0.72
    eligible_top5 = (
        bool(gaps)
        and (not is_limit_sealed)  # MUST be actually buyable at closing/current price!
        and (len(risk_flags) == 0)
        and (not earnings_collapsing)
        and (not is_lone_wolf)
        and has_pos_comove         # Board MUST have real positive multi-stock synchronous advance!
        and (chg_pct >= 2.0 and c_now > o_now)
        and (close_pos >= min_cpos)
        and (c_now >= ma5 and c_now >= ma10 and c_now >= ma20)
        and (delta_rsi > 0)
        and (ret_5d <= 24.0 and dist_gap <= 24.0)
        and (amt_now >= 0.85 and vol_ratio >= 1.05)
        and ((core_roe is None) or core_roe > 0)
        and (is_strong_res or has_direct_catalyst or is_yang_fanbao or has_strong_earnings or is_bottom_vol)
    )

    # Setup classification
    if is_strong_res and is_yang_fanbao and not is_limit_sealed:
        setup_label = "风口共振反包"
    elif is_yang_fanbao and not is_limit_sealed:
        setup_label = "N字反包抢筹"
    elif is_bottom_vol and not is_limit_sealed and chg_pct >= 1.8:
        setup_label = "底部放量起爆"
    elif is_strong_res and not is_limit_sealed and chg_pct >= 2.0:
        setup_label = "板块共振买点"
    elif has_direct_catalyst and has_positive_earnings and not is_limit_sealed:
        setup_label = "三维共振突破"
    elif (is_strong_res or has_direct_catalyst) and is_limit_sealed:
        setup_label = "风口共振首板"
    elif is_limit_sealed and lhb_it and (lhb_it["org_net_wan"] >= 500 or lhb_it["net_wan"] >= 2000):
        setup_label = "主力抢筹首板"
    elif has_direct_catalyst and not is_limit_sealed:
        setup_label = "强催化主升买点"
    elif has_strong_earnings and not is_limit_sealed:
        setup_label = "业绩共振起爆"
    else:
        setup_label = "缺口多头趋势"

    # Build badges (prioritizing bottom volume surge, hot concepts & board resonance!)
    tags: list[str] = []
    if is_bottom_vol:
        tags.append(f"🔥底部放量({bottom_vol_mult:.1f}x)")
    if stock_concepts:
        c0 = stock_concepts[0]
        if c0["chg"] >= 0.8 or c0["rank"] <= 50:
            tags.append(f"🔥{c0['name']}")
    for kw in cat_keywords[:2]:
        t_kw = f"🔥{kw}"
        if t_kw not in tags:
            tags.append(t_kw)
    if is_strong_res and lead_board:
        tags.append(f"板块#{lead_board['rank']}共振")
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
    if vol_ratio >= 1.3 and chg_pct > 0 and not is_bottom_vol:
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
    if is_bottom_vol:
        summary_parts.append(f"量价异动：底部放量（较底部缩量基准放大{bottom_vol_mult:.1f}倍）")
    if res_summary:
        summary_parts.append("板块共振：" + res_summary)
    if cat_keywords:
        summary_parts.append("异动催化：" + " / ".join(cat_keywords[:3]))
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

    catalyst_summary = "；".join(summary_parts) if summary_parts else ""

    pos_desc = f"收盘高位{close_pos * 100:.0f}%尾盘抢筹" if close_pos >= 0.70 else f"日内收盘位{close_pos * 100:.0f}%放量承接"
    cb_bits = [
        f"收盘可买(今日+{chg_pct:.2f}%未封板，{pos_desc})",
    ]
    if is_bottom_vol:
        cb_bits.append(f"底部放量({bottom_vol_mult:.1f}x底部基准)")
    if res_summary:
        cb_bits.append(f"板块共振：{res_summary}")
    cb_bits.append(f"成交{amt_now:.1f}亿(量比{vol_ratio:.2f}x)")
    if is_yang_fanbao:
        cb_bits.append("分歧洗盘后放量阳反包突破昨高")
    elif is_20d_breakout:
        cb_bits.append("放量突破20日平台新高")
    if cat_keywords:
        cb_bits.append("催化：" + "/".join(cat_keywords[:3]))
    elif profit_yoy is not None and profit_yoy > 15:
        cb_bits.append(f"季报净利+{profit_yoy:.1f}%业绩共振")
    close_buy_reason = " · ".join(cb_bits)

    rep_label = fin_info.get("reportLabel") or "26Q3"
    rep_cn = fin_info.get("reportCn") or _report_cn_label(fin_info.get("report"))

    return {
        "techScore": tech_score,
        "resonancePts": resonance_pts,
        "resonanceScore": res_score_100,
        "resonanceSummary": res_summary,
        "isStrongResonance": is_strong_res,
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
        "isBottomVol": is_bottom_vol,
        "bottomVolMult": bottom_vol_mult,
        "eligibleTop20": eligible_top20,
        "eligibleTop5": eligible_top5,
        "isLimitSealed": is_limit_sealed,
        "tags": tags[:6],
        "fundamentals": {
            "report": rep_label,
            "reportCn": rep_cn,
            "peTtm": pe_ttm,
            "pe2026": pe_2026,
            "pe2027": pe_2027,
            "pe2028": pe_2028,
            "eps2027": _safe_round(eps_2027, 3),
            "eps2028": _safe_round(eps_2028, 3),
            "orgCnt": org_cnt,
            "pbMrq": pb_mrq,
            "psTtm": val_info.get("ps_ttm"),
            "roe": roe,
            "deductRoe": deduct_roe,
            "profitYoy": profit_yoy,
            "profitQoq": profit_qoq,
            "qProfitYoy": q_profit_yoy,
            "revYoy": rev_yoy,
            "revQoq": rev_qoq,
            "qRevYoy": q_rev_yoy,
            "grossMargin": gross_margin,
            "debtRatio": debt_ratio,
        },
    }


def select_top20_picks(stocks: list[dict[str, Any]], max_per_sector: int = 3) -> list[str]:
    eligible = [s for s in stocks if s.get("_eligibleTop20")]
    eligible.sort(
        key=lambda s: (s["totalScore"], s.get("resonanceScore", 0), s["catalystScore"] + s["techScore"]),
        reverse=True,
    )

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
            for s in sorted(stocks, key=lambda x: (x["totalScore"], x.get("resonanceScore", 0)), reverse=True)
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
      - Prioritizes strong Board Resonance (strengthening concept/sub-industry + synchronous multi-stock advance)
      - Max 1 per Tonghuashun L2 sector on first pass (diversifying across top leading themes), max 2 fallback
    """
    eligible = [s for s in stocks if s.get("_eligibleTop5") and s.get("inGapBoard", True)]
    eligible.sort(
        key=lambda s: (s["closeBuyScore"], s.get("resonanceScore", 0), s["totalScore"]),
        reverse=True,
    )

    picked: list[dict[str, Any]] = []
    sec_counts: dict[str, int] = {}
    con_counts: dict[str, int] = {}
    for s in eligible:
        sc = s["sectorCode"]
        c0 = (s.get("concepts") or [{}])[0].get("code", "")
        if sec_counts.get(sc, 0) >= 1:
            continue
        if c0 and con_counts.get(c0, 0) >= 2:
            continue
        picked.append(s)
        sec_counts[sc] = 1
        if c0:
            con_counts[c0] = con_counts.get(c0, 0) + 1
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
            for s in sorted(stocks, key=lambda x: (x["closeBuyScore"], x.get("resonanceScore", 0)), reverse=True)
            if s["thscode"] not in picked_codes
            and not s.get("_isLimitSealed")
            and not s.get("riskFlags")
            and s.get("inGapBoard", True)
            and s.get("closePos", 0) >= 0.52
            and sec_counts.get(s["sectorCode"], 0) < 1
        ]
        for s in fallback:
            c0 = (s.get("concepts") or [{}])[0].get("code", "")
            if c0 and con_counts.get(c0, 0) >= 2:
                continue
            picked.append(s)
            sec_counts[s["sectorCode"]] = sec_counts.get(s["sectorCode"], 0) + 1
            if c0:
                con_counts[c0] = con_counts.get(c0, 0) + 1
            if len(picked) == 5:
                break

    picked.sort(key=lambda s: (s["closeBuyScore"], s.get("resonanceScore", 0), s["totalScore"]), reverse=True)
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
            None,
        )
        s["techScore"] = scored["techScore"]
        s["resonanceScore"] = scored["resonanceScore"]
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

    board_maps = load_or_sync_all_boards_map(
        db_path.parent / "board_constituents_cache.json",
        db_path.parent / "sector_map_cache.json",
        api_key,
    )
    stock_to_sector: dict[str, str] = board_maps["stock_to_sector"]
    sector_names: dict[str, str] = dict(board_maps["sector_names"])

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

    # Ensure all 90 L2 industries have 135-day sector closes available for RSI-14 comparison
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
    active_gap_codes_set = {s["thscode"] for s, _ in prelim_stocks if s["inGapBoard"]}
    ref_date = datetime.strptime(dates[-1], "%Y-%m-%d").date()
    fin_map = load_or_fetch_financial_indicators(clean_codes, ref_date, fin_cache_file, api_key) if clean_codes else {}
    consensus_map = load_or_fetch_consensus_eps(db_path.parent / "forward_pe_cache.json")
    raw_closes_map = query_latest_unadjusted_closes(db_path, clean_codes)
    catalysts = fetch_live_catalysts_and_capital(dates, api_key)

    # Full-market active stock returns & limit-up set -> exact strength, rank, limit-up count & breadth across all 710 boards!
    mkt_chg_map, price_sealed_lu = query_market_stock_changes_on_date(db_path, dates[-1])
    official_lu_non_st = {
        c for c, x in catalysts["lu"].items()
        if not is_st_or_delisting(x.get("name")) and not x.get("is_st")
    }
    all_lu_codes = official_lu_non_st | {c for c in price_sealed_lu if c not in catalysts["lb"]}

    board_stats = compute_all_boards_strength(
        board_maps["boards"],
        mkt_chg_map,
        all_lu_codes,
        active_gap_codes_set,
        dates,
        api_key,
        db_path.parent / "board_recent_hist_cache.json",
        use_live_snapshot=True,
    )

    sec_chg_1d: dict[str, float] = {}
    for sc, sdata in sectors_payload.items():
        if sc in board_stats:
            sec_chg_1d[sc] = board_stats[sc]["chg"]
        else:
            cl = sdata.get("closes") or []
            sec_chg_1d[sc] = ((cl[-1] - cl[-2]) / cl[-2] * 100.0) if len(cl) >= 2 and cl[-2] > 0 else 0.0

    sec_anom_cnt: dict[str, int] = {}
    for s, _ in prelim_stocks:
        if not s["inGapBoard"]:
            continue
        c = s["thscode"]
        if c in catalysts["anom"] or c in catalysts["lu"]:
            sec_anom_cnt[s["sectorCode"]] = sec_anom_cnt.get(s["sectorCode"], 0) + 1

    elapsed_mins = _calc_elapsed_trading_minutes(stamp_str, session_mode)
    stocks_payload: list[dict[str, Any]] = []
    for s, gaps in prelim_stocks:
        code = s["thscode"]
        scode = s["sectorCode"]
        sec_obj = sectors_payload.get(scode) or {}
        res_prof = extract_stock_concepts_and_resonance(code, scode, board_maps, board_stats)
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
            res_prof,
            consensus_map.get(code),
            raw_closes_map.get(code),
            elapsed_mins,
        )
        s["concepts"] = res_prof["concepts"]
        s["conceptCnt"] = res_prof["conceptCnt"]
        s["subSector"] = res_prof["subSector"]
        s["sectorStats"] = res_prof["sectorStats"]
        s["resonanceScore"] = scored["resonanceScore"]
        s["resonancePts"] = scored["resonancePts"]
        s["resonanceSummary"] = scored["resonanceSummary"]
        s["isStrongResonance"] = scored["isStrongResonance"]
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
        s["isBottomVol"] = scored["isBottomVol"]
        s["bottomVolMult"] = scored["bottomVolMult"]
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

    # Top thematic concepts across the market today (with >=1 active gap stock for instant UI filtering + Top ranking display)
    thematic_concept_boards = [
        st for bc, st in board_stats.items()
        if st["kind"] == "concept" and bc not in BROAD_CHANNEL_CONCEPTS
    ]
    thematic_concept_boards.sort(key=lambda x: (x["str"], x["chg"], x["lu"]), reverse=True)
    top_concepts_payload = [
        {
            "code": st["code"],
            "name": st["name"],
            "chg": st["chg"],
            "chg3d": st["chg3d"],
            "trendUp": st["trendUp"],
            "rank": st["rank"],
            "total": st["total"],
            "lu": st["lu"],
            "up": st["up"],
            "mem": st["mem"],
            "upR": st["upR"],
            "srg": st["srg"],
            "gapCnt": st["gapCnt"],
            "str": st["str"],
        }
        for st in thematic_concept_boards[:24]
    ]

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
    rep_counts: dict[str, int] = {}
    for s in stocks_payload:
        rc = str((s.get("fundamentals") or {}).get("reportCn") or "")
        for tag in ("三季报", "中报", "一季报", "年报"):
            if tag in rc:
                rep_counts[tag] = rep_counts.get(tag, 0) + 1
                break
    dominant_rep_short = max(rep_counts.items(), key=lambda kv: kv[1])[0] if rep_counts else "三季报"

    payload = {
        "asOfDate": stamp_str or dates[-1],
        "tradingDate": dates[-1],
        "mode": session_mode,
        "elapsedMins": round(elapsed_mins, 1),
        "bottomVolCount": sum(1 for s in stocks_payload if s["inGapBoard"] and s.get("isBottomVol")),
        "schedule": "盘中每30分钟 & 收盘自动更新",
        "latestReportShort": dominant_rep_short,
        "boardCounts": {
            "industry": len(board_maps["sector_names"]),
            "subIndustry": len(board_maps["sub_sector_names"]),
            "concept": len(board_maps["concept_names"]),
        },
        "topConcepts": top_concepts_payload,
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

    top_c_str = [f"{x['name']}({x['chg']:+.2f}%,#{x['rank']},LU={x['lu']})" for x in top_concepts_payload[:4]]
    print(
        f"[{payload['asOfDate']}] Scan complete: {active_gap_count} active non-ST gap stocks | "
        f"Boards=90+230+390 | TopConcepts={top_c_str} | "
        f"Top-5 Close-Buy={top5_codes} | Daily Top-20 #1={top20_codes[0] if top20_codes else 'N/A'}",
        flush=True,
    )
    if getattr(args, "git_push", False):
        git_commit_and_push_snapshot(Path(__file__).resolve().parent, payload["asOfDate"])

    return payload


def git_commit_and_push_snapshot(repo_dir: Path, stamp_str: str) -> None:
    """
    Atomically commits and pushes updated HTML + JSON snapshot files to `origin/main` so GitHub Pages
    stays synchronized across mobile & desktop on every 30-minute intraday & post-close update.
    """
    rel_paths = [
        "index.html",
        "data/daily_payload.json",
        "data/watchlist_history.json",
        "data/fundamentals_cache.json",
        "data/forward_pe_cache.json",
        "data/sector_hist_cache.json",
        "data/sector_map_cache.json",
        "data/board_constituents_cache.json",
        "data/board_recent_hist_cache.json",
        "data/seed",
    ]
    existing = [p for p in rel_paths if (repo_dir / p).exists()]
    if not existing:
        return

    try:
        subprocess.run(["git", "add", *existing], cwd=str(repo_dir), check=True)
        diff_res = subprocess.run(["git", "diff", "--cached", "--quiet"], cwd=str(repo_dir))
        if diff_res.returncode == 0:
            return

        msg = f"chore(data): 30m mobile/desktop sync ({stamp_str})"
        subprocess.run(["git", "commit", "-m", msg], cwd=str(repo_dir), check=True)
        push_res = subprocess.run(["git", "push", "origin", "HEAD:main"], cwd=str(repo_dir))
        if push_res.returncode == 0:
            print(f"[Git Sync] Pushed 30-min mobile/desktop snapshot ({stamp_str}) to GitHub Pages.", flush=True)
            return

        # Remote advanced concurrently (e.g., GitHub Actions pushed moments ago): re-apply fresh data files cleanly atop origin/main
        saved_files: dict[Path, bytes] = {}
        for rp in existing:
            full_p = repo_dir / rp
            if full_p.is_file():
                saved_files[full_p] = full_p.read_bytes()
            elif full_p.is_dir():
                for child in full_p.rglob("*"):
                    if child.is_file():
                        saved_files[child] = child.read_bytes()

        subprocess.run(["git", "fetch", "origin", "main"], cwd=str(repo_dir), check=True)
        subprocess.run(["git", "reset", "--hard", "origin/main"], cwd=str(repo_dir), check=True)
        for fp, raw_b in saved_files.items():
            fp.parent.mkdir(parents=True, exist_ok=True)
            fp.write_bytes(raw_b)

        subprocess.run(["git", "add", *existing], cwd=str(repo_dir), check=True)
        if subprocess.run(["git", "diff", "--cached", "--quiet"], cwd=str(repo_dir)).returncode != 0:
            subprocess.run(["git", "commit", "-m", msg], cwd=str(repo_dir), check=True)
            subprocess.run(["git", "push", "origin", "HEAD:main"], cwd=str(repo_dir), check=True)
            print(f"[Git Sync] Re-aligned atop origin/main and pushed ({stamp_str}).", flush=True)
    except Exception as exc:
        print(f"[Git Sync Warning] Push skipped/failed ({exc}).", flush=True)


def _read_disk_as_of(out_json_path: Path) -> str:
    if not out_json_path.exists():
        return ""
    try:
        d = json.loads(out_json_path.read_text(encoding="utf-8"))
        return str(d.get("asOfDate") or "")
    except Exception:
        return ""


def run_daemon_scheduler(args: argparse.Namespace) -> None:
    # Every 30-min trading slot (Asia/Shanghai) mapped to minimum expected market snapshot timestamp
    intraday_slots = [
        ((9, 32), "09:30:00"),
        ((10, 2), "10:00:00"),
        ((10, 32), "10:30:00"),
        ((11, 2), "11:00:00"),
        ((11, 32), "11:30:00"),
        ((13, 2), "13:00:00"),
        ((13, 32), "13:30:00"),
        ((14, 2), "14:00:00"),
        ((14, 32), "14:30:00"),
        ((15, 3), "15:00:00"),
        ((15, 33), "15:00:00"),
    ]
    parquet_slot = (17, 42)
    fired: set[str] = set()
    out_json_p = Path(args.out_json)

    print(
        f"[Scheduler] Started 30-min intraday & post-close auto-update daemon (Asia/Shanghai, git_push={args.git_push}).",
        flush=True,
    )
    while True:
        now_sh = datetime.now(tz=SH_TZ)
        if now_sh.weekday() < 5 and 9 <= now_sh.hour <= 18:
            d_key = now_sh.strftime("%Y-%m-%d")
            cur_hm = (now_sh.hour, now_sh.minute)

            due_slots = [((h, m), req_t) for ((h, m), req_t) in intraday_slots if cur_hm >= (h, m)]
            if due_slots:
                (lh, lm), req_t = due_slots[-1]
                latest_slot_id = f"{d_key}-{lh:02d}:{lm:02d}"
                if latest_slot_id not in fired:
                    for (eh, em), _ in due_slots:
                        fired.add(f"{d_key}-{eh:02d}:{em:02d}")
                    disk_as_of = _read_disk_as_of(out_json_p)
                    min_expected_stamp = f"{d_key} {req_t}"
                    # Always fire on 15:33 post-close refinement or whenever disk snapshot is older than latest 30-min bar
                    if (lh, lm) == (15, 33) or disk_as_of < min_expected_stamp:
                        try:
                            run_once(args, force_refresh_snapshot=True, run_auto_sync=False)
                        except Exception as exc:
                            print(f"[Scheduler Error @ {latest_slot_id}] {exc}", flush=True)

            pq_id = f"{d_key}-17:42-parquet"
            if pq_id not in fired and cur_hm >= parquet_slot:
                fired.add(pq_id)
                try:
                    setattr(args, "export_seed", True)
                    run_once(args, force_refresh_snapshot=False, run_auto_sync=True)
                except Exception as exc:
                    print(f"[Scheduler Parquet Sync Error @ {pq_id}] {exc}", flush=True)

        if len(fired) > 200:
            today_prefix = datetime.now(tz=SH_TZ).strftime("%Y-%m-%d")
            fired = {x for x in fired if x.startswith(today_prefix)}
        time.sleep(15)


def main() -> None:
    parser = argparse.ArgumentParser(description="Tonghuashun A-Share Gap Radar: Top-5 Close-Buy, Daily Top-20 & 5-Day Watchlist Archive")
    parser.add_argument("--db", default="data/market.duckdb", help="Path to marketdb DuckDB file")
    parser.add_argument("--html", default="index.html", help="Path to dashboard HTML file to update in-place")
    parser.add_argument("--artifact-html", default="", help="Optional secondary artifact HTML path to update")
    parser.add_argument("--out-json", default="data/daily_payload.json", help="Output JSON snapshot path")
    parser.add_argument("--auto-sync", action="store_true", help="Run `marketdb auto-sync` before querying")
    parser.add_argument("--refresh-snapshot", action="store_true", help="Force refresh today's live/closing market snapshot")
    parser.add_argument("--export-seed", action="store_true", help="Export rolling 165-day compact Parquet seed after sync")
    parser.add_argument("--git-push", action="store_true", help="Commit & push updated HTML/JSON snapshot to origin/main")
    parser.add_argument("--daemon", action="store_true", help="Run continuous 30-min intraday + post-close scheduler")
    args = parser.parse_args()

    if args.daemon:
        run_daemon_scheduler(args)
    else:
        run_once(args, force_refresh_snapshot=args.refresh_snapshot, run_auto_sync=args.auto_sync)


if __name__ == "__main__":
    main()
