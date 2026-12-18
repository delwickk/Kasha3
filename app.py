import os, json, sqlite3, time, threading, asyncio, secrets
from collections import deque
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
import httpx
from fastapi import FastAPI, HTTPException, Depends
from fastapi.responses import FileResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials


def env_num(name, default, cast=float):
    try:
        return cast(os.getenv(name, str(default)))
    except ValueError:
        return cast(default)


APP_DIR = Path(__file__).resolve().parent
DB_PATH = os.getenv("DATABASE_PATH", str(APP_DIR / "data" / "kasha.db"))
BASE_URL = os.getenv("KALSHI_BASE_URL", "https://external-api.kalshi.com/trade-api/v2").rstrip("/")
USERNAME = os.getenv("DASHBOARD_USERNAME", "")
PASSWORD = os.getenv("DASHBOARD_PASSWORD", "")
REFRESH_SECONDS = max(30, env_num("REFRESH_SECONDS", 60, int))
MAX_PAGES = max(1, min(20, env_num("MAX_MARKET_PAGES", 8, int)))

# Series that hold the 15-minute crypto markets. Queried directly (fast, reliable);
# the old paginated text scan is kept as a fallback.
SERIES = [s.strip().upper() for s in os.getenv("SERIES_TICKERS", "KXBTC15M,KXETH15M").split(",") if s.strip()]

# Auto paper-trader settings (PAPER ONLY - nothing here can place a real order).
AUTO_DEFAULT = os.getenv("AUTO_TRADE", "false").strip().lower() in ("1", "true", "yes", "on")
AUTO_STAKE = Decimal(str(env_num("AUTO_STAKE_USD", 1.00)))        # max paper cost per trade
AUTO_MAX_OPEN = env_num("AUTO_MAX_OPEN", 3, int)                   # max simultaneous open paper trades
AUTO_MIN_PRICE = Decimal(str(env_num("AUTO_MIN_PRICE", 0.35)))     # entry price band
AUTO_MAX_PRICE = Decimal(str(env_num("AUTO_MAX_PRICE", 0.65)))
AUTO_MAX_SPREAD = Decimal(str(env_num("AUTO_MAX_SPREAD", 0.05)))   # skip wide markets
AUTO_MIN_SECONDS = env_num("AUTO_MIN_SECONDS_TO_CLOSE", 180, int)  # don't enter right before close
AUTO_MAX_SECONDS = env_num("AUTO_MAX_SECONDS_TO_CLOSE", 1200, int) # ignore markets that aren't ~15-min windows

app = FastAPI(title="KASHA V2", version="2.1.0")
security = HTTPBasic()
cache = {"markets": [], "last_scan": None, "scan_error": None, "pages": 0, "raw_count": 0, "method": None}
engine = {"last_tick": None, "error": None, "settled_last": 0, "log": deque(maxlen=30)}
scan_lock = threading.Lock()


def log(msg):
    engine["log"].appendleft(f"{datetime.now(timezone.utc).strftime('%H:%M:%S')}Z {msg}")


def auth(credentials: HTTPBasicCredentials = Depends(security)):
    if not USERNAME or not PASSWORD:
        raise HTTPException(status_code=503, detail="Dashboard login is not configured. Set DASHBOARD_USERNAME and DASHBOARD_PASSWORD in the service environment.")
    ok_user = secrets.compare_digest(credentials.username, USERNAME)
    ok_pass = secrets.compare_digest(credentials.password, PASSWORD)
    if not (ok_user and ok_pass):
        raise HTTPException(status_code=401, detail="Incorrect dashboard login.", headers={"WWW-Authenticate": "Basic"})
    return True


@contextmanager
def db():
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=20)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db():
    with db() as c:
        c.execute("""CREATE TABLE IF NOT EXISTS paper_trades (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ticker TEXT NOT NULL, title TEXT NOT NULL, side TEXT NOT NULL,
            entry_price REAL NOT NULL, contracts INTEGER NOT NULL,
            cost REAL NOT NULL, status TEXT NOT NULL DEFAULT 'open',
            outcome TEXT, pnl REAL, created_at TEXT NOT NULL, settled_at TEXT
        )""")
        cols = [r["name"] for r in c.execute("PRAGMA table_info(paper_trades)").fetchall()]
        if "source" not in cols:
            c.execute("ALTER TABLE paper_trades ADD COLUMN source TEXT NOT NULL DEFAULT 'manual'")
        c.execute("""CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY, value TEXT NOT NULL
        )""")
        c.execute("INSERT OR IGNORE INTO settings(key,value) VALUES('bankroll','10.00')")
        c.execute("INSERT OR IGNORE INTO settings(key,value) VALUES('auto_trade',?)", ("1" if AUTO_DEFAULT else "0",))


def auto_enabled():
    with db() as c:
        r = c.execute("SELECT value FROM settings WHERE key='auto_trade'").fetchone()
    return bool(r and r[0] == "1")


def dec(v):
    try:
        return Decimal(str(v))
    except (InvalidOperation, TypeError):
        return None


def parse_ts(s):
    try:
        return datetime.fromisoformat(str(s).replace("Z", "+00:00")).timestamp()
    except Exception:
        return None


def text_of(m):
    return " ".join(str(m.get(k) or "") for k in (
        "ticker", "event_ticker", "title", "subtitle", "yes_sub_title", "no_sub_title"
    )).lower()


def is_target(m):
    s = text_of(m)
    has_asset = any(x in s for x in ("bitcoin", " btc", "btc-", "ethereum", " ether", " eth", "eth-"))
    has_window = any(x in s for x in ("15 minute", "15-minute", "15 min", "15m", "quarter-hour"))
    return has_asset and has_window


def normalize_market(m):
    ticker = m.get("ticker") or ""
    title = m.get("title") or m.get("subtitle") or ticker
    yes_bid = dec(m.get("yes_bid_dollars"))
    yes_ask = dec(m.get("yes_ask_dollars"))
    last = dec(m.get("last_price_dollars"))
    # Some older responses expose integer-cent fields.
    if yes_bid is None and m.get("yes_bid") is not None:
        yes_bid = dec(m.get("yes_bid")) / Decimal(100)
    if yes_ask is None and m.get("yes_ask") is not None:
        yes_ask = dec(m.get("yes_ask")) / Decimal(100)
    if last is None and m.get("last_price") is not None:
        last = dec(m.get("last_price")) / Decimal(100)
    close = m.get("close_time") or m.get("expected_expiration_time")
    return {
        "ticker": ticker, "title": title, "status": m.get("status", "unknown"),
        "yes_bid": float(yes_bid) if yes_bid is not None else None,
        "yes_ask": float(yes_ask) if yes_ask is not None else None,
        "last_price": float(last) if last is not None else None,
        "volume": m.get("volume_24h_fp") or m.get("volume_24h") or m.get("volume"),
        "close_time": close, "updated_at": m.get("updated_time"),
        "market_url": "https://kalshi.com/markets/" + ticker if ticker else None
    }


async def get_json(client, path, params=None):
    r = await client.get(BASE_URL + path, params=params, timeout=18)
    r.raise_for_status()
    return r.json()


async def scan_markets():
    if not scan_lock.acquire(blocking=False):
        return cache
    pages, raw, matches, cursor, method = 0, 0, {}, None, "series"
    try:
        async with httpx.AsyncClient(headers={"User-Agent": "KASHA-V2/2.1"}) as client:
            # 1) Direct series query for the 15-minute crypto markets.
            for s in SERIES:
                payload = await get_json(client, "/markets", {"series_ticker": s, "status": "open", "limit": 200})
                batch = payload.get("markets")
                if not isinstance(batch, list):
                    raise ValueError("Kalshi response did not contain a markets list.")
                raw += len(batch)
                pages += 1
                for m in batch:
                    if isinstance(m, dict) and m.get("ticker"):
                        matches[m["ticker"]] = normalize_market(m)
            # 2) Fallback: paginate the whole open feed and text-match (old behavior).
            if not matches:
                method = "text-scan"
                while pages < MAX_PAGES:
                    params = {"status": "open", "limit": 1000}
                    if cursor:
                        params["cursor"] = cursor
                    payload = await get_json(client, "/markets", params)
                    batch = payload.get("markets")
                    if not isinstance(batch, list):
                        raise ValueError("Kalshi response did not contain a markets list.")
                    raw += len(batch)
                    pages += 1
                    for m in batch:
                        if isinstance(m, dict) and is_target(m) and m.get("ticker"):
                            matches[m["ticker"]] = normalize_market(m)
                    cursor = payload.get("cursor") or ""
                    if not cursor:
                        break
        cache.update({
            "markets": list(matches.values()), "last_scan": datetime.now(timezone.utc).isoformat(),
            "scan_error": None, "pages": pages, "raw_count": raw, "method": method
        })
    except httpx.HTTPStatusError as e:
        cache["scan_error"] = f"Kalshi returned HTTP {e.response.status_code}."
        cache["last_scan"] = datetime.now(timezone.utc).isoformat()
    except httpx.RequestError as e:
        cache["scan_error"] = f"Could not reach Kalshi: {type(e).__name__}."
        cache["last_scan"] = datetime.now(timezone.utc).isoformat()
    except Exception as e:
        cache["scan_error"] = f"Scanner error: {str(e)[:220]}"
        cache["last_scan"] = datetime.now(timezone.utc).isoformat()
    finally:
        scan_lock.release()
    return cache


# ---------- paper ledger helpers ----------

def record_trade(c, ticker, title, side, price, contracts, source):
    """Insert a paper trade and debit the paper bankroll. Raises ValueError if unaffordable."""
    bankroll = float(c.execute("SELECT value FROM settings WHERE key='bankroll'").fetchone()[0])
    cost = float(price * contracts)
    if cost > bankroll:
        raise ValueError("Paper trade cost exceeds the available paper bankroll.")
    c.execute("UPDATE settings SET value=? WHERE key='bankroll'", (str(round(bankroll - cost, 2)),))
    c.execute("""INSERT INTO paper_trades(ticker,title,side,entry_price,contracts,cost,created_at,source)
                 VALUES(?,?,?,?,?,?,?,?)""",
              (ticker, str(title or ticker)[:240], side, float(price), contracts, cost,
               datetime.now(timezone.utc).isoformat(), source))
    return cost


def settle_row(c, row, outcome):
    won = row["side"] == outcome
    payout = float(row["contracts"]) if won else 0.0
    pnl = round(payout - row["cost"], 2)
    bankroll = float(c.execute("SELECT value FROM settings WHERE key='bankroll'").fetchone()[0])
    c.execute("UPDATE settings SET value=? WHERE key='bankroll'", (str(round(bankroll + payout, 2)),))
    c.execute("UPDATE paper_trades SET status='settled', outcome=?, pnl=?, settled_at=? WHERE id=?",
              (outcome, pnl, datetime.now(timezone.utc).isoformat(), row["id"]))
    return pnl


async def settle_open_trades():
    """Settle open paper trades whose Kalshi market has a published YES/NO result."""
    with db() as c:
        rows = c.execute("SELECT * FROM paper_trades WHERE status='open'").fetchall()
    tickers = sorted({r["ticker"] for r in rows})[:50]
    if not tickers:
        return 0
    results = {}
    async with httpx.AsyncClient(headers={"User-Agent": "KASHA-V2/2.1"}) as client:
        for t in tickers:
            try:
                p = await get_json(client, f"/markets/{t}")
                res = str((p.get("market") or {}).get("result") or "").lower()
                if res in ("yes", "no"):
                    results[t] = res.upper()
            except Exception:
                continue  # unknown ticker / transient error: leave open, retry next tick
    n = 0
    with db() as c:
        for r in rows:
            outcome = results.get(r["ticker"])
            if not outcome:
                continue
            fresh = c.execute("SELECT * FROM paper_trades WHERE id=? AND status='open'", (r["id"],)).fetchone()
            if fresh:
                pnl = settle_row(c, fresh, outcome)
                n += 1
                log(f"SETTLED #{r['id']} {r['ticker']} result={outcome} pnl={pnl:+.2f}")
    return n


# ---------- auto paper trader ----------

def pick_entry(m):
    """Placeholder rule to exercise the pipeline: take the favorite side at a realistic fill
    (buy YES at the ask, or buy NO at 1 - YES bid). It claims NO edge. Returns (side, price) or (None, reason)."""
    bid, ask = m.get("yes_bid"), m.get("yes_ask")
    if bid is None or ask is None or bid <= 0 or ask >= 1 or ask <= 0:
        return None, "no two-sided quote"
    bid, ask = Decimal(str(bid)), Decimal(str(ask))
    if ask - bid > AUTO_MAX_SPREAD:
        return None, f"spread {ask - bid} too wide"
    if (bid + ask) / 2 >= Decimal("0.5"):
        side, price = "YES", ask
    else:
        side, price = "NO", Decimal(1) - bid
    if not (AUTO_MIN_PRICE <= price <= AUTO_MAX_PRICE):
        return None, f"{side} price {price} outside {AUTO_MIN_PRICE}-{AUTO_MAX_PRICE}"
    return (side, price), None


def auto_trade_tick():
    placed = 0
    now = time.time()
    with db() as c:
        open_n = c.execute("SELECT COUNT(*) FROM paper_trades WHERE status='open'").fetchone()[0]
        for m in cache["markets"]:
            if open_n >= AUTO_MAX_OPEN:
                break
            t = m["ticker"]
            if str(m.get("status", "")).lower() not in ("open", "active"):
                continue
            ct = parse_ts(m.get("close_time"))
            if ct is None:
                continue
            left = ct - now
            if left < AUTO_MIN_SECONDS or left > AUTO_MAX_SECONDS:
                continue
            if c.execute("SELECT 1 FROM paper_trades WHERE ticker=?", (t,)).fetchone():
                continue
            pick, why = pick_entry(m)
            if not pick:
                log(f"skip {t}: {why}")
                continue
            side, price = pick
            contracts = int(AUTO_STAKE // price)
            if contracts < 1:
                log(f"skip {t}: stake {AUTO_STAKE} < price {price}")
                continue
            try:
                cost = record_trade(c, t, m["title"], side, price, contracts, "auto")
            except ValueError as e:
                log(f"skip {t}: {e}")
                break
            open_n += 1
            placed += 1
            log(f"AUTO paper {side} x{contracts} {t} @ {price} (cost ${cost:.2f})")
    return placed


async def engine_loop():
    await asyncio.sleep(3)
    while True:
        try:
            await scan_markets()
            engine["settled_last"] = await settle_open_trades()
            if auto_enabled():
                auto_trade_tick()
            engine["last_tick"] = datetime.now(timezone.utc).isoformat()
            engine["error"] = None
        except Exception as e:
            engine["error"] = f"{type(e).__name__}: {str(e)[:200]}"
            log(f"engine error: {engine['error']}")
        await asyncio.sleep(REFRESH_SECONDS)


@app.on_event("startup")
async def startup():
    init_db()
    asyncio.create_task(engine_loop())


# ---------- routes ----------

def _last_scan_epoch():
    try:
        return datetime.fromisoformat(cache["last_scan"]).timestamp()
    except Exception:
        return 0


@app.get("/")
def home():
    return FileResponse(APP_DIR / "static" / "index.html")


@app.get("/health")
def health():
    return {"ok": True, "app": "KASHA V2"}


def _auto_info():
    return {"enabled": auto_enabled(), "stake_usd": float(AUTO_STAKE), "max_open": AUTO_MAX_OPEN,
            "price_band": [float(AUTO_MIN_PRICE), float(AUTO_MAX_PRICE)], "max_spread": float(AUTO_MAX_SPREAD),
            "last_tick": engine["last_tick"], "engine_error": engine["error"], "log": list(engine["log"])}


@app.get("/api/status")
async def status(_=Depends(auth)):
    if not cache["last_scan"] or (time.time() - _last_scan_epoch() > REFRESH_SECONDS):
        await scan_markets()
    with db() as c:
        bankroll = float(c.execute("SELECT value FROM settings WHERE key='bankroll'").fetchone()[0])
        trades = c.execute("SELECT status, COUNT(*) n FROM paper_trades GROUP BY status").fetchall()
        closed = c.execute("SELECT COALESCE(SUM(pnl),0) p FROM paper_trades WHERE status='settled'").fetchone()["p"]
        total = c.execute("SELECT COUNT(*) n FROM paper_trades").fetchone()["n"]
    return {
        "app": "KASHA V2", "mode": "PAPER ONLY", "base_url": BASE_URL,
        "bankroll": bankroll, "realized_pnl": float(closed or 0), "trade_count": total,
        "open_trades": sum(x["n"] for x in trades if x["status"] == "open"),
        "scanner": {k: cache[k] for k in ("last_scan", "scan_error", "pages", "raw_count", "method")},
        "market_count": len(cache["markets"]), "refresh_seconds": REFRESH_SECONDS,
        "auto": _auto_info()
    }


@app.get("/api/markets")
async def markets(_=Depends(auth)):
    if not cache["last_scan"] or time.time() - _last_scan_epoch() > REFRESH_SECONDS:
        await scan_markets()
    return {"markets": cache["markets"], "error": cache["scan_error"], "last_scan": cache["last_scan"],
            "pages_scanned": cache["pages"], "raw_markets_scanned": cache["raw_count"]}


@app.post("/api/scan")
async def scan(_=Depends(auth)):
    await scan_markets()
    return {"markets": cache["markets"], "error": cache["scan_error"], "last_scan": cache["last_scan"],
            "pages_scanned": cache["pages"], "raw_markets_scanned": cache["raw_count"]}


@app.get("/api/trades")
def trades(_=Depends(auth)):
    with db() as c:
        rows = c.execute("SELECT * FROM paper_trades ORDER BY id DESC LIMIT 100").fetchall()
    return {"trades": [dict(r) for r in rows]}


@app.get("/api/auto")
def auto_get(_=Depends(auth)):
    return _auto_info()


@app.post("/api/auto")
def auto_set(payload: dict, _=Depends(auth)):
    on = bool(payload.get("enabled"))
    with db() as c:
        c.execute("UPDATE settings SET value=? WHERE key='auto_trade'", ("1" if on else "0",))
    log(f"auto paper-trading {'ENABLED' if on else 'DISABLED'}")
    return _auto_info()


@app.post("/api/paper/trades")
def create_trade(payload: dict, _=Depends(auth)):
    ticker = str(payload.get("ticker") or "").strip()
    side = str(payload.get("side") or "").upper()
    price = dec(payload.get("entry_price"))
    contracts = payload.get("contracts")
    if not ticker or side not in ("YES", "NO") or price is None or not (Decimal("0.01") <= price <= Decimal("0.99")):
        raise HTTPException(400, "Enter a ticker, YES/NO side, and a price between 0.01 and 0.99.")
    if not isinstance(contracts, int) or contracts < 1 or contracts > 10000:
        raise HTTPException(400, "Contracts must be a whole number from 1 to 10000.")
    try:
        with db() as c:
            cost = record_trade(c, ticker, payload.get("title"), side, price, contracts, "manual")
    except ValueError as e:
        raise HTTPException(400, str(e))
    return {"ok": True, "paper_cost": cost, "message": "Simulated paper position recorded. No order was sent to Kalshi."}


@app.post("/api/paper/settle/{trade_id}")
def settle_trade(trade_id: int, payload: dict, _=Depends(auth)):
    outcome = str(payload.get("outcome") or "").upper()
    if outcome not in ("YES", "NO"):
        raise HTTPException(400, "Outcome must be YES or NO.")
    with db() as c:
        row = c.execute("SELECT * FROM paper_trades WHERE id=? AND status='open'", (trade_id,)).fetchone()
        if not row:
            raise HTTPException(404, "Open paper trade not found.")
        pnl = settle_row(c, row, outcome)
    return {"ok": True, "pnl": pnl, "message": "Paper result recorded. Settlement is simulated."}


@app.get("/api/config")
def config(_=Depends(auth)):
    return {"mode": "PAPER ONLY", "live_orders_enabled": False, "series": SERIES,
            "scanner_method": "Series query (" + ",".join(SERIES) + ") with paginated text-scan fallback",
            "max_pages": MAX_PAGES, "refresh_seconds": REFRESH_SECONDS, "auto": _auto_info()}
