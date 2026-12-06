#!/usr/bin/env python3
"""
Safdar Crypto - MEXC Futures EARLY Move Bot (v4 - real-time)
=============================================================
cron-job.org har 10 min GitHub workflow chalata hai. Har run ~9.5 minute tak andar hi
andar HAR 60 SECOND scan karta hai -> bot lagataar real-time chalta hai.

ALERTS (sabse pehle wale upar):
 🟡 TAIYARI (move se pehle)
    - Open Interest 15 min mein tezi se barha, price abhi flat
    - Order book ki bari wall achanak hat gayi (raasta khul gaya)
    - Volatility squeeze + OI build-up (5m)
 ⚡ MOVE SHURU (move ke pehle 1-2 minute)
    - LIVE 1m candle: volume ka dhamaka (median se 4x+), price 60 min range break,
      move abhi chhota (late nahi), OI + taker buying/selling + order book confirm
 🟢🔴 SETUP (5m candle close pe)
    - Liquidity sweep (stop hunt) | Order block retest

Filters: late-move filter, BTC se relative strength, BTC direction, EMA trend, cooldown,
har scan max 4 alerts.
Result tracking: har alert ke baad bot khud reply karta hai -> ✅ Target / ❌ SL / ⏱ 60 min.

Sirf Python standard library. State (OI history, walls, cooldown, open signals)
state.json mein - GitHub Actions cache se runs ke beech save hoti hai.

ENV: TELEGRAM_TOKEN, TELEGRAM_CHAT_ID | DRY_RUN=1 | ONCE=1 (sirf 1 scan) | TOP_N=50
"""
import json
import math
import os
import statistics
import sys
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

# ======================= SETTINGS =======================
TG_TOKEN = os.getenv("TELEGRAM_TOKEN", "").strip()
TG_CHAT = os.getenv("TELEGRAM_CHAT_ID", "").strip()
DRY_RUN = os.getenv("DRY_RUN", "0") == "1"
ONCE = os.getenv("ONCE", "0") == "1"
TOP_N = int(os.getenv("TOP_N", "50"))
MIN_QUOTE_VOL = float(os.getenv("MIN_QUOTE_VOL", "10000000"))
RUN_EVERY_MIN = int(os.getenv("RUN_EVERY_MIN", "10"))
SCAN_EVERY = int(os.getenv("SCAN_EVERY", "60"))
STOP_BEFORE_S = 25          # agle cron run se itna pehle loop band
STATE_FILE = os.getenv("STATE_FILE", "state.json")
REQ_PER_SEC = 8

# --- Ignition (live 1m) ---
IGN_VOL = 4.0               # pichle 60 min ke median 1m volume se 4x
IGN_MIN_MOVE = 0.35         # kam se kam 0.35% move ...
IGN_ATR_MULT = 2.5          # ... aur normal 1m range ka 2.5x
IGN_MAX_EXT = 1.5           # range break ke baad 1.5% se zyada nikal gaya = late
LATE_1H = 5.0               # move se pehle hi 1h mein 5%+ = late, alert nahi
IGN_SCORE, IGN_STRONG = 6, 9
OI5_UP, OI5_STRONG = 0.7, 1.5
TAKER_BULL, TAKER_STRONG = 0.60, 0.70

# --- Taiyari (pre-move) ---
PRE_OI15 = 3.0
PRE_MAX_PX15 = 0.6

# --- 5m setups ---
HIST = 36
OI_UP, OI_UP_STRONG = 3.0, 6.0
FUNDING_EXTREME = 0.0005
IMB_BULL, IMB_BEAR = 0.62, 0.38
WALL_MULT, WALL_MIN_USD = 6.0, 30000
SETUP_SCORE, STRONG_SCORE = 5, 7

MARKET_MOVE, REL_STRENGTH = 1.5, 2.0
MAX_ALERTS = 4
CD_IGN, CD_SETUP, CD_PRE = 30, 45, 120      # cooldown minutes
TRACK_MIN = 60
HEARTBEAT_H = 9

# MEXC pe US stocks / ETF ke futures bhi hain - crypto nahi, is liye skip
NON_CRYPTO = set(os.getenv("EXCLUDE", "").upper().split(",")) | {
    "SOXS", "SOXL", "TQQQ", "SQQQ", "SPY", "QQQ", "TSLA", "NVDA", "AAPL", "MSTR", "COIN",
    "HOOD", "AMZN", "GOOGL", "GOOG", "META", "MSFT", "NFLX", "AMD", "INTC", "PLTR", "BABA",
    "CRCL", "GME", "AMC", "SMCI", "AVGO", "ORCL", "UBER", "SPXL", "SPXS", "TSLL", "NVDL",
    "MSTU", "MSTZ", "CONL", "IBIT", "GLD", "SLV", "USO", "XAU", "XAG", "SILVER", "GOLD",
    "CRWV", "ARM", "TSM", "ASML", "MU", "QCOM", "DIS", "NKE", "V", "MA", "JPM", "BAC"}

PKT = timezone(timedelta(hours=5))
UA = {"User-Agent": "Mozilla/5.0 (SafdarCryptoBot/4.0)"}


# ======================= HELPERS =======================
class Throttle:
    def __init__(self, rate):
        self.gap, self.lock, self.nxt = 1.0 / rate, threading.Lock(), 0.0

    def wait(self):
        with self.lock:
            t = time.monotonic()
            if t < self.nxt:
                time.sleep(self.nxt - t)
                t = self.nxt
            self.nxt = t + self.gap


THROTTLE = Throttle(REQ_PER_SEC)


def http_get(url, params=None, timeout=10, retries=2):
    if params:
        url += "?" + urllib.parse.urlencode(params)
    last = None
    for attempt in range(retries + 1):
        THROTTLE.wait()
        try:
            req = urllib.request.Request(url, headers=UA)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read().decode())
        except urllib.error.HTTPError as e:
            last = e
            if e.code in (429, 500, 502, 503, 504) and attempt < retries:
                time.sleep(1.5 * (attempt + 1))
                continue
            raise
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            last = e
            if attempt < retries:
                time.sleep(1.0 * (attempt + 1))
                continue
            raise
    raise last


def pct(a, b):
    return (b - a) / a * 100 if a else 0.0


def fp(x):
    if x is None:
        return "-"
    if x >= 1000:
        return f"{x:,.2f}"
    dec = max(2, 4 - math.floor(math.log10(abs(x)))) if x else 2
    return f"{x:.{dec}f}".rstrip("0").rstrip(".")


def fusd(x):
    return f"${x/1e6:.2f}M" if x >= 1e6 else f"${x/1e3:.0f}K"


def pkt(ts, sec=False):
    return datetime.fromtimestamp(ts, PKT).strftime("%I:%M:%S %p" if sec else "%I:%M %p")


def ema(vals, n):
    if len(vals) < n:
        return None
    k, e = 2 / (n + 1), sum(vals[:n]) / n
    for v in vals[n:]:
        e = v * k + e * (1 - k)
    return e


def rsi(vals, n=14):
    if len(vals) < n + 1:
        return None
    ag = sum(max(vals[i] - vals[i - 1], 0) for i in range(1, n + 1)) / n
    al = sum(max(vals[i - 1] - vals[i], 0) for i in range(1, n + 1)) / n
    for i in range(n + 1, len(vals)):
        d = vals[i] - vals[i - 1]
        ag = (ag * (n - 1) + max(d, 0)) / n
        al = (al * (n - 1) + max(-d, 0)) / n
    return 100.0 if al == 0 else 100 - 100 / (1 + ag / al)


def atr(cs, n=14):
    if len(cs) < n + 1:
        return None
    trs = [max(cs[i][2] - cs[i][3], abs(cs[i][2] - cs[i - 1][4]), abs(cs[i][3] - cs[i - 1][4]))
           for i in range(len(cs) - n, len(cs))]
    return sum(trs) / n


def bb_width(closes, n=20):
    w = closes[-n:]
    m = sum(w) / n
    return 4 * statistics.pstdev(w) / m if m else 0.0


# ======================= MEXC API =======================
class Mexc:
    base = "https://contract.mexc.com"

    def api(self, path, params=None):
        d = http_get(self.base + path, params)
        if isinstance(d, dict):
            if d.get("success") is False or d.get("code", 0) not in (0, 200):
                raise RuntimeError(f"MEXC {path}: {d.get('code')} {d.get('message') or d.get('msg')}")
            return d.get("data")
        return d

    def tickers(self):
        return self.api("/api/v1/contract/ticker") or []

    def contract_info(self):
        """contract size + jo contracts stock/ETF/commodity lagte hain unki list."""
        d = self.api("/api/v1/contract/detail") or []
        sizes, non_crypto = {}, set()
        for x in d:
            sizes[x["symbol"]] = float(x.get("contractSize") or 1)
            blob = json.dumps(x).lower()
            if any(w in blob for w in ('"stock', 'stock"', ' etf', 'etf"', '"etf', 'equity', 'nasdaq', 'nyse')):
                non_crypto.add(x["symbol"])
        return sizes, non_crypto

    def klines(self, sym, interval, n):
        sec = 60 if interval == "Min1" else 300
        end = int(time.time())
        d = self.api(f"/api/v1/contract/kline/{sym}",
                     {"interval": interval, "start": end - n * sec, "end": end})
        t, o, h, l, c = d["time"], d["open"], d["high"], d["low"], d["close"]
        amt = d.get("amount") or d.get("vol")
        rows = sorted((int(t[i]), float(o[i]), float(h[i]), float(l[i]), float(c[i]), float(amt[i]))
                      for i in range(len(t)))
        closed = [r for r in rows if r[0] + sec <= end]
        live = rows[-1] if rows and rows[-1][0] + sec > end else None
        return closed, live

    def depth(self, sym):
        d = self.api(f"/api/v1/contract/depth/{sym}", {"limit": 200})
        return d.get("bids") or [], d.get("asks") or []

    def deals(self, sym):
        d = self.api(f"/api/v1/contract/deals/{sym}", {"limit": 100})
        if isinstance(d, dict):
            d = d.get("resultList") or d.get("data") or []
        return d or []


# ======================= ANALYSIS =======================
def taker_share(deals, now, window=90):
    b = s = 0.0
    for x in deals:
        try:
            t = float(x.get("t", 0))
            t = t / 1000 if t > 1e12 else t
            if now - t > window:
                continue
            val = float(x.get("p", 0)) * float(x.get("v", 0))
            side = int(x.get("T", 0))
        except (TypeError, ValueError):
            continue
        if side == 1:
            b += val
        elif side == 2:
            s += val
    return b / (b + s) if (b + s) > 0 else None


def analyze_book(bids, asks, price, csize, prev):
    def lv(x):
        p, q = float(x[0]), float(x[1])
        return p, p * q * csize

    B = [lv(x) for x in bids]
    A = [lv(x) for x in asks]
    b1 = sum(u for p, u in B if (price - p) / price <= 0.01)
    a1 = sum(u for p, u in A if (p - price) / price <= 0.01)
    imb = b1 / (b1 + a1) if (b1 + a1) else 0.5
    near_b = [(p, u) for p, u in B if (price - p) / price <= 0.03]
    near_a = [(p, u) for p, u in A if (p - price) / price <= 0.03]
    allu = [u for _, u in near_b + near_a]
    med = statistics.median(allu) if allu else 0
    thr = max(WALL_MULT * med, WALL_MIN_USD)
    bw = max((x for x in near_b if x[1] >= thr), key=lambda x: x[1], default=None)
    aw = max((x for x in near_a if x[1] >= thr), key=lambda x: x[1], default=None)
    prev = prev or {}

    def count(w, side):
        pw = prev.get(side)
        if w and pw and abs(w[0] - pw[0]) / w[0] <= 0.002:
            return pw[2] + 1
        return 1 if w else 0

    bc, ac = count(bw, "bid"), count(aw, "ask")

    # Wall jo 3+ scans tiki rahi, price ke qareeb thi, ab achanak gayab (price us tak pohncha bhi nahi)
    pulled_ask = pulled_bid = None
    pa = prev.get("ask")
    if pa and pa[2] >= 3 and price < pa[0] and (pa[0] - price) / price <= 0.01:
        if not aw or abs(aw[0] - pa[0]) / pa[0] > 0.002:
            pulled_ask = pa
    pb = prev.get("bid")
    if pb and pb[2] >= 3 and price > pb[0] and (price - pb[0]) / price <= 0.01:
        if not bw or abs(bw[0] - pb[0]) / pb[0] > 0.002:
            pulled_bid = pb

    return {
        "imb": imb, "b1": b1, "a1": a1,
        "bid_wall": bw, "ask_wall": aw,
        "bid_wall_real": bc >= 2, "ask_wall_real": ac >= 2,
        "pulled_ask": pulled_ask, "pulled_bid": pulled_bid,
        "state": {"bid": bw and [bw[0], bw[1], bc], "ask": aw and [aw[0], aw[1], ac]},
    }


def oi_change(snaps, now, mins, tol_min):
    if not snaps:
        return None
    target = now - mins * 60
    older = [s for s in snaps if s[0] <= target + 30]
    if not older or target - older[-1][0] > tol_min * 60:
        return None
    return pct(older[-1][1], snaps[-1][1])


# ---------- ⚡ IGNITION (live 1m) ----------
def check_ignition(sym, k1, book, snaps, fr, btc, now, ex):
    closed, live = k1
    if not live or len(closed) < 70:
        return None
    base = closed[-62:-2]
    med = statistics.median(x[5] for x in base)
    if not med:
        return None
    frac = min(1.0, max(0.25, (now - live[0]) / 60))
    vol_ratio = (closed[-1][5] + live[5]) / (1 + frac) / med
    start = closed[-2][4]
    price = live[4]
    move = pct(start, price)
    atr1 = statistics.mean((x[2] - x[3]) / x[4] * 100 for x in base if x[4])
    thr = max(IGN_MIN_MOVE, IGN_ATR_MULT * atr1)
    if vol_ratio < IGN_VOL or abs(move) < thr:
        return None
    up = move > 0
    hi60 = max(x[2] for x in base)
    lo60 = min(x[3] for x in base)
    move_1h_before = pct(closed[-62][4], start)
    if (up and move_1h_before > LATE_1H) or (not up and move_1h_before < -LATE_1H):
        return None                                   # pehle hi bhaag chuka - late
    ext = pct(hi60, price) if up else pct(price, lo60)
    if ext > IGN_MAX_EXT:
        return None                                   # range se bohat door nikal gaya - late
    coin_1h = pct(closed[-60][4], price)
    if btc and sym != "BTC_USDT" and abs(btc["1h"]) >= MARKET_MOVE:
        rel = coin_1h - btc["1h"]
        if (up and rel < REL_STRENGTH) or (not up and rel > -REL_STRENGTH):
            return None                               # sirf BTC ke saath beh raha

    score, why = 0, []
    s_vol = 3 if vol_ratio >= 12 else 2 if vol_ratio >= 7 else 1
    score += s_vol
    why.append(f"Volume dhamaka: {vol_ratio:.1f}x normal (live candle)")
    score += 2 if abs(move) >= 2 * thr else 1
    why.append(f"2 min mein {move:+.2f}% (normal 1m range {atr1:.2f}%)")
    broke = (up and price > hi60) or (not up and price < lo60)
    if broke:
        score += 2
        why.append(f"60 min ka {'HIGH' if up else 'LOW'} {fp(hi60 if up else lo60)} abhi toota")

    oi5 = oi_change(snaps, now, 5, 3)
    if oi5 is not None:
        if oi5 >= OI5_STRONG:
            score += 2; why.append(f"Open Interest {oi5:+.2f}% (5 min) - naya paisa ghus raha")
        elif oi5 >= OI5_UP:
            score += 1; why.append(f"Open Interest {oi5:+.2f}% (5 min)")
        elif oi5 <= -OI5_UP:
            why.append(f"OI {oi5:+.2f}% - {'short covering' if up else 'long liquidation'} (kam strong)")

    try:
        tk = taker_share(ex.deals(sym), now)
    except Exception:
        tk = None
    if tk is not None:
        share = tk if up else 1 - tk
        if share >= TAKER_STRONG:
            score += 2; why.append(f"Market {'buyers' if up else 'sellers'} {share*100:.0f}% (90 sec) - aggressive")
        elif share >= TAKER_BULL:
            score += 1; why.append(f"Market {'buyers' if up else 'sellers'} {share*100:.0f}%")

    if book:
        if (up and book["imb"] >= IMB_BULL) or (not up and book["imb"] <= IMB_BEAR):
            score += 1
            why.append(f"Order book {('bids' if up else 'asks')} {max(book['imb'], 1-book['imb'])*100:.0f}% (1% ke andar)")
        pw = book["pulled_ask"] if up else book["pulled_bid"]
        if pw:
            score += 2
            why.append(f"{'ASK' if up else 'BID'} wall {fusd(pw[1])} @ {fp(pw[0])} hat gayi - raasta khula")
    if fr is not None and ((up and fr <= -FUNDING_EXTREME) or (not up and fr >= FUNDING_EXTREME)):
        score += 1
        why.append(f"Funding {fr*100:.3f}% - {'shorts' if up else 'longs'} phanse (squeeze fuel)")
    e200 = ema([x[4] for x in closed], 200)
    if e200 and ((up and price > e200) or (not up and price < e200)):
        score += 1; why.append("Trend (EMA200 1m) ke saath")
    notes = []
    if btc and sym != "BTC_USDT":
        if up and btc["15m"] <= -0.5:
            score -= 1; notes.append(f"BTC 15m {btc['15m']:+.2f}% gir raha")
        if not up and btc["15m"] >= 0.5:
            score -= 1; notes.append(f"BTC 15m {btc['15m']:+.2f}% upar ja raha")

    if score < IGN_SCORE:
        return None
    strong = score >= IGN_STRONG
    a = atr(closed[-30:]) or 0
    if up:
        sl = min(closed[-1][3], live[3]) - 0.3 * a
        tgt = book["ask_wall"][0] if book and book["ask_wall"] and book["ask_wall"][0] > price else None
    else:
        sl = max(closed[-1][2], live[2]) + 0.3 * a
        tgt = book["bid_wall"][0] if book and book["bid_wall"] and book["bid_wall"][0] < price else None
    risk = abs(price - sl)
    if not tgt or abs(tgt - price) < 1.5 * risk:
        tgt = price + 2 * risk if up else price - 2 * risk
    rr = abs(tgt - price) / risk if risk else 0
    lag = int(now - closed[-1][0])
    coin = sym.replace("_", "")
    btc_txt = f" | BTC 1h {btc['1h']:+.2f}%" if btc else ""
    text = (
        f"⚡ MOVE SHURU HO RAHA [{'STRONG' if strong else 'MEDIUM'}] - {coin}\n"
        f"{'🟢 LONG' if up else '🔴 SHORT'} | Score {score} | MEXC Futures\n"
        f"Price: {fp(price)} | Ab tak sirf {move:+.2f}%{btc_txt}\n\n"
        f"Logic:\n" + "\n".join(f"• {w}" for w in why) + "\n"
        + "".join(f"⚠️ {n}\n" for n in notes) + "\n"
        f"Entry: {fp(price)} ke qareeb (1-2 min mein, warna chhod do)\n"
        f"Target: {fp(tgt)}\n"
        f"Invalid / SL: {fp(sl)}\n"
        f"R:R ≈ 1:{rr:.1f}\n\n"
        f"🕒 Move shuru: ~{pkt(closed[-1][0])} | Detect: {pkt(now, True)} PKT ({lag}s)\n"
        f"{links(sym)}\n"
        f"Signal hai, guarantee nahi. Risk 1-2% max."
    )
    return {"key": f"{sym}:IGN:{'L' if up else 'S'}", "score": score + 10, "cool": CD_IGN,
            "text": text, "track": {"sym": sym, "up": up, "entry": price, "sl": sl, "tgt": tgt}}


# ---------- 🟡 TAIYARI (fast pre-move) ----------
def check_taiyari(sym, k1, book, snaps, fr, now):
    closed, live = k1
    if not live or len(closed) < 20:
        return None
    price = live[4]
    px15 = pct(closed[-15][4], price)
    oi15 = oi_change(snaps, now, 15, 5)
    reasons, bull, bear = [], 0, 0
    trigger = False
    if oi15 is not None and oi15 >= PRE_OI15 and abs(px15) <= PRE_MAX_PX15:
        trigger = True
        reasons.append(f"Open Interest {oi15:+.1f}% sirf 15 min mein, price flat ({px15:+.2f}%)")
    if book and book["pulled_ask"]:
        trigger = True; bull += 2
        reasons.append(f"ASK wall {fusd(book['pulled_ask'][1])} @ {fp(book['pulled_ask'][0])} achanak hat gayi")
    if book and book["pulled_bid"]:
        trigger = True; bear += 2
        reasons.append(f"BID wall {fusd(book['pulled_bid'][1])} @ {fp(book['pulled_bid'][0])} achanak hat gayi")
    if not trigger:
        return None
    if book:
        if book["imb"] >= IMB_BULL:
            bull += 1; reasons.append(f"Order book bids {book['imb']*100:.0f}%")
        elif book["imb"] <= IMB_BEAR:
            bear += 1; reasons.append(f"Order book asks {(1-book['imb'])*100:.0f}%")
    if fr is not None:
        if fr <= -FUNDING_EXTREME:
            bull += 1; reasons.append(f"Funding {fr*100:.3f}% - shorts bhare hue")
        elif fr >= FUNDING_EXTREME:
            bear += 1; reasons.append(f"Funding {fr*100:.3f}% - longs bhare hue")
    # sirf wall-pull ho aur koi confirmation na ho -> skip (spoof ho sakta hai)
    if (oi15 is None or oi15 < PRE_OI15) and max(bull, bear) < 3:
        return None
    if abs(bull - bear) < 2:
        return None                           # direction clear nahi = kaam ka nahi
    lean = "UPAR (PUMP) 🟢" if bull > bear else "NEECHE (DUMP) 🔴"
    base = closed[-60:]
    hi, lo = max(x[2] for x in base), min(x[3] for x in base)
    coin = sym.replace("_", "")
    text = (
        f"🟡 TAIYARI - {coin} mein bara move aa sakta hai\n"
        f"MEXC Futures | Price: {fp(price)}\n\n"
        f"Logic:\n" + "\n".join(f"• {r}" for r in reasons) + "\n\n"
        f"Lean: {lean}\n"
        f"Plan: {fp(hi)} ke upar = long | {fp(lo)} ke neeche = short (1h range)\n"
        f"Chart khol ke rakho - ⚡ alert aate hi entry.\n\n"
        f"🕒 {pkt(now, True)} PKT\n{links(sym)}"
    )
    return {"key": f"{sym}:PRE", "score": 5, "cool": CD_PRE, "text": text, "track": None}


# ---------- 🟢🔴 5m SETUPS (sweep / OB / squeeze) ----------
def features5(closed, live_price, slot_end):
    win = [x for x in closed if slot_end - 300 < x[0] + 300 <= slot_end]
    if not win:
        return None
    i0 = i1 = closed.index(win[-1])
    hist = closed[max(0, i0 - HIST):i0]
    if len(hist) < 24 or i1 < 210:
        return None
    pre = closed[:i0]
    upto = closed[:i1 + 1]
    closes = [x[4] for x in upto]
    w = win[-1]
    lo, hi = min(x[3] for x in hist), max(x[2] for x in hist)
    widths = [bb_width(closes[:k]) for k in range(len(closes) - 120, len(closes) + 1)]
    return {
        "o": w[1], "c": w[4], "h": w[2], "l": w[3], "vol": w[5],
        "t0": w[0], "t1": w[0] + 300,
        "move_1h": pct(closed[i1 - 12][4], w[4]),
        "hi": hi, "lo": lo,
        "eq_highs": sum(1 for x in hist if abs(x[2] - hi) / hi <= 0.001),
        "eq_lows": sum(1 for x in hist if abs(x[3] - lo) / lo <= 0.001),
        "ema200": ema(closes, 200), "rsi": rsi(closes[-100:]),
        "atr": atr(upto) or 0.0,
        "squeeze_now": widths[-1] <= min(widths[:-1]) * 1.15,
        "live": live_price or w[4], "pre": pre,
        "avg5": sum(x[5] for x in hist) / len(hist),
    }


def find_order_block(pre, a, avg5, bull):
    n = len(pre)
    if not a:
        return None
    for i in range(n - 4, max(0, n - 96) - 1, -1):
        _, o, h, l, c, _v = pre[i]
        nxt = pre[i + 1:i + 4]
        if len(nxt) < 3:
            continue
        impulse_vol = sum(x[5] for x in nxt) >= 1.5 * avg5 * 3
        after = pre[i + 4:]
        if bull:
            if c >= o or max(x[4] for x in nxt) <= h:
                continue
            if max(x[4] for x in nxt) - l < 2 * a or not impulse_vol:
                continue
            if after and min(x[3] for x in after) <= h:
                continue
            return l, h
        else:
            if c <= o or min(x[4] for x in nxt) >= l:
                continue
            if h - min(x[4] for x in nxt) < 2 * a or not impulse_vol:
                continue
            if after and max(x[2] for x in after) >= l:
                continue
            return l, h
    return None


def check_setups5(sym, f, book, oi1h, fr, btc):
    bull, bear, ev_b, ev_s = [], [], [], []
    rng = f["h"] - f["l"]
    vol_ok = f["vol"] >= 1.5 * f["avg5"]
    if (f["l"] < f["lo"] and f["c"] > f["lo"] and rng and (f["c"] - f["l"]) / rng >= 0.6
            and f["eq_lows"] >= 2 and vol_ok and f["move_1h"] > -3):
        eq = f" ({f['eq_lows']} equal lows)" if f["eq_lows"] >= 2 else ""
        bull.append((2, f"Liquidity SWEEP: 3h low {fp(f['lo'])}{eq} ke stops liye, wapas upar close")); ev_b.append("SWEEP")
    if (f["h"] > f["hi"] and f["c"] < f["hi"] and rng and (f["h"] - f["c"]) / rng >= 0.6
            and f["eq_highs"] >= 2 and vol_ok and f["move_1h"] < 3):
        eq = f" ({f['eq_highs']} equal highs)" if f["eq_highs"] >= 2 else ""
        bear.append((2, f"Liquidity SWEEP: 3h high {fp(f['hi'])}{eq} ke stops liye, wapas neeche close")); ev_s.append("SWEEP")
    ob = find_order_block(f["pre"], f["atr"], f["avg5"], True)
    if ob and f["l"] <= ob[1] and f["c"] >= ob[0] and f["c"] > f["o"]:
        bull.append((2, f"Bullish ORDER BLOCK {fp(ob[0])}-{fp(ob[1])} pe pehli wapsi + reaction")); ev_b.append("OB")
    ob = find_order_block(f["pre"], f["atr"], f["avg5"], False)
    if ob and f["h"] >= ob[0] and f["c"] <= ob[1] and f["c"] < f["o"]:
        bear.append((2, f"Bearish ORDER BLOCK {fp(ob[0])}-{fp(ob[1])} pe pehli wapsi + rejection")); ev_s.append("OB")
    if book:
        if book["imb"] >= IMB_BULL:
            bull.append((1, f"Order book bids {book['imb']*100:.0f}% ({fusd(book['b1'])} vs {fusd(book['a1'])})"))
        elif book["imb"] <= IMB_BEAR:
            bear.append((1, f"Order book asks {(1-book['imb'])*100:.0f}% ({fusd(book['a1'])} vs {fusd(book['b1'])})"))
        bw, aw = book["bid_wall"], book["ask_wall"]
        if bw and book["bid_wall_real"] and (f["c"] - bw[0]) / f["c"] <= 0.015:
            bull.append((1, f"Real BID wall {fusd(bw[1])} @ {fp(bw[0])} (support)"))
        if aw and book["ask_wall_real"] and (aw[0] - f["c"]) / f["c"] <= 0.015:
            bear.append((1, f"Real ASK wall {fusd(aw[1])} @ {fp(aw[0])} (resistance)"))
    oi_pts = None
    if oi1h is not None and oi1h >= OI_UP:
        oi_pts = (2 if oi1h >= OI_UP_STRONG else 1, f"Open Interest {oi1h:+.1f}% (1h)")
    if fr is not None:
        if fr <= -FUNDING_EXTREME:
            bull.append((1, f"Funding {fr*100:.3f}% - shorts bhare hue"))
        elif fr >= FUNDING_EXTREME:
            bear.append((1, f"Funding {fr*100:.3f}% - longs bhare hue"))
    if f["ema200"]:
        (bull if f["c"] > f["ema200"] else bear).append((1, "EMA200 (5m) trend ke saath"))

    out = []
    for side, lst, evs, opp in (("BULL", bull, ev_b, bear), ("BEAR", bear, ev_s, bull)):
        if not evs:
            continue
        lst = lst + ([oi_pts] if oi_pts else [])
        score = sum(p for p, _ in lst)
        if score >= SETUP_SCORE and score - sum(p for p, _ in opp) >= 2:
            out.append(make_setup_alert(sym, f, book, side, score, lst, evs, btc))
    if not out and f["squeeze_now"] and oi1h is not None and oi1h >= OI_UP and abs(f["move_1h"]) <= 1.0:
        lb, ls = sum(p for p, _ in bull), sum(p for p, _ in bear)
        lean = "UPAR (PUMP) 🟢" if lb - ls >= 2 else "NEECHE (DUMP) 🔴" if ls - lb >= 2 else None
        if not lean:
            return out
        coin = sym.replace("_", "")
        out.append({"key": f"{sym}:PRE", "score": 5, "cool": CD_PRE, "track": None, "text": (
            f"🟡 TAIYARI (SQUEEZE) - {coin}\n"
            f"MEXC Futures | Price: {fp(f['live'])} (1h {f['move_1h']:+.2f}%)\n\n"
            f"Logic:\n• Price kai ghanton ki sabse tight range mein (squeeze)\n"
            f"• Open Interest {oi1h:+.1f}% (1h) - positions ban rahi\n\n"
            f"Lean: {lean}\n"
            f"Plan: {fp(f['hi'])} ke upar = long | {fp(f['lo'])} ke neeche = short\n"
            f"⚡ alert ka wait karo.\n\n🕒 {pkt(time.time(), True)} PKT\n{links(sym)}")})
    return out


def make_setup_alert(sym, f, book, side, score, reasons, evs, btc):
    up = side == "BULL"
    coin = sym.replace("_", "")
    title = "LIQUIDITY SWEEP" if "SWEEP" in evs else "ORDER BLOCK"
    entry = f["live"]
    buf = 0.5 * f["atr"]                      # stop thora door - wick se bach jaye
    sl = (f["l"] - buf) if up else (f["h"] + buf)
    risk = abs(entry - sl) or entry * 0.005
    if up:
        c = [x for x in [f["hi"], book and book["ask_wall"] and book["ask_wall"][0]] if x and x > entry]
        tgt = min(c) if c else None
        if not tgt or tgt - entry < 1.5 * risk:
            tgt = entry + 2 * risk
    else:
        c = [x for x in [f["lo"], book and book["bid_wall"] and book["bid_wall"][0]] if x and x < entry]
        tgt = max(c) if c else None
        if not tgt or entry - tgt < 1.5 * risk:
            tgt = entry - 2 * risk
    notes = []
    if btc:
        if up and btc["1h"] <= -1:
            notes.append(f"BTC 1h {btc['1h']:+.1f}% gir raha - risk zyada")
        if not up and btc["1h"] >= 1:
            notes.append(f"BTC 1h {btc['1h']:+.1f}% upar - risk zyada")
    btc_txt = f" | BTC 1h {btc['1h']:+.2f}%" if btc else ""
    text = (
        f"{'🟢' if up else '🔴'} {title} [{'STRONG' if score >= STRONG_SCORE else 'MEDIUM'}] - {coin}\n"
        f"{'LONG' if up else 'SHORT'} | Score {score} | MEXC Futures\n"
        f"Price: {fp(entry)} | 1h {f['move_1h']:+.2f}%{btc_txt}\n\n"
        f"Logic:\n" + "\n".join(f"• {t}" for _, t in reasons) + "\n"
        + "".join(f"⚠️ {n}\n" for n in notes) + "\n"
        f"Entry: {fp(entry)}\nTarget: {fp(tgt)}\nInvalid / SL: {fp(sl)}\n"
        f"R:R ≈ 1:{abs(tgt - entry) / risk:.1f}\n\n"
        f"🕒 5m candle: {pkt(f['t0'])} - {pkt(f['t1'])} | Sent: {pkt(time.time(), True)} PKT\n"
        f"{links(sym)}\nSignal hai, guarantee nahi. Risk 1-2% max."
    )
    return {"key": f"{sym}:{side}", "score": score, "cool": CD_SETUP, "text": text,
            "track": {"sym": sym, "up": up, "entry": entry, "sl": sl, "tgt": tgt}}


def links(sym):
    coin = sym.replace("_", "")
    return (f"📈 https://www.tradingview.com/chart/?symbol=MEXC:{coin}.P\n"
            f"💱 https://futures.mexc.com/exchange/{sym}")


# ======================= TELEGRAM =======================
_fake_id = [0]


def send(text, reply_to=None):
    """Message bhejta hai, message_id wapas deta hai (fail = None)."""
    if DRY_RUN or not TG_TOKEN or not TG_CHAT:
        _fake_id[0] += 1
        print(f"----- MESSAGE #{_fake_id[0]}" + (f" (reply to #{reply_to})" if reply_to else "") + f" -----\n{text}\n")
        return _fake_id[0]
    params = {"chat_id": TG_CHAT, "text": text[:4000], "disable_web_page_preview": "true"}
    if reply_to:
        params["reply_parameters"] = json.dumps({"message_id": reply_to, "allow_sending_without_reply": True})
    data = urllib.parse.urlencode(params).encode()
    url = f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage"
    for _ in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, data=data), timeout=15) as r:
                return json.loads(r.read().decode())["result"]["message_id"]
        except urllib.error.HTTPError as e:
            if e.code == 429:
                time.sleep(3)
                continue
            print("Telegram error:", e.code, e.read()[:200])
            return None
        except Exception as e:
            print("Telegram error:", e)
            time.sleep(1)
    return None


# ======================= STATE =======================
def load_state():
    try:
        with open(STATE_FILE) as fh:
            s = json.load(fh)
    except Exception:
        s = {}
    for k, d in (("oi", {}), ("walls", {}), ("alerts", {}), ("stats", {}), ("open", [])):
        s.setdefault(k, d)
    return s


def save_state(s):
    tmp = STATE_FILE + ".tmp"
    with open(tmp, "w") as fh:
        json.dump(s, fh, separators=(",", ":"))
    os.replace(tmp, STATE_FILE)


def cooled(state, a, now):
    prev = state["alerts"].get(a["key"])
    if not prev:
        return True
    return now - prev[0] >= a["cool"] * 60 or a["score"] >= prev[1] + 3


def day_stats(state, now):
    day = datetime.fromtimestamp(now, PKT).strftime("%Y-%m-%d")
    st = state["stats"]
    if st.get("day") != day:
        if st.get("day"):
            state["yday"] = dict(st)          # kal ka result heartbeat ke liye
        st.clear()
        st["day"] = day
    for k in ("alerts", "win", "loss", "flat"):
        st.setdefault(k, 0)                   # purane version ki state se crash na ho
    return st


# ======================= RESULT TRACKING =======================
def track_results(state, k1map, now):
    keep = []
    st = day_stats(state, now)
    todo = state["open"]
    state["open"] = []                        # pehle hata do, taake result 2 baar na jaye
    for o in todo:
        k = k1map.get(o["sym"])
        res = None
        if k:
            closed, live = k
            rows = [r for r in closed + ([live] if live else []) if r[0] + 60 > o["ts"]]
            for r in rows:                                   # SL pehle check (conservative)
                if (o["up"] and r[3] <= o["sl"]) or (not o["up"] and r[2] >= o["sl"]):
                    res = "loss"; break
                if (o["up"] and r[2] >= o["tgt"]) or (not o["up"] and r[3] <= o["tgt"]):
                    res = "win"; break
            last = rows[-1][4] if rows else None
        else:
            last = None
        mins = int((now - o["ts"]) / 60)
        if res == "win":
            send(f"✅ TARGET HIT - {o['sym'].replace('_', '')} ({mins} min mein)", o.get("mid"))
            st["win"] += 1
        elif res == "loss":
            send(f"❌ SL HIT - {o['sym'].replace('_', '')} ({mins} min mein)", o.get("mid"))
            st["loss"] += 1
        elif now - o["ts"] >= TRACK_MIN * 60:
            if last:
                r = pct(o["entry"], last) * (1 if o["up"] else -1)
                send(f"⏱ 60 min result - {o['sym'].replace('_', '')}: {r:+.2f}% (na target na SL)", o.get("mid"))
            st["flat"] += 1
        else:
            keep.append(o)
    state["open"] = keep + state["open"]


# ======================= SCAN =======================
class Runner:
    def __init__(self, state):
        self.state = state
        self.ex = Mexc()
        self.syms, self.tmap, self.sizes, self.non_crypto = [], {}, {}, set()
        self.k5, self.last5 = {}, 0
        self.list_ts = 0
        self.fails = 0

    def refresh_list(self, tick):
        if not self.sizes:
            try:
                self.sizes, self.non_crypto = self.ex.contract_info()
            except Exception as e:
                print("contract info fail:", e)
        rows = []
        for t in tick:
            s = t.get("symbol", "")
            if (s.endswith("_USDT") and "STOCK" not in s
                    and s[:-5] not in NON_CRYPTO and s not in self.non_crypto):
                amt = float(t.get("amount24") or 0)
                if amt >= MIN_QUOTE_VOL:
                    rows.append((amt, s))
        rows.sort(reverse=True)
        self.syms = [s for _, s in rows[:TOP_N]]
        if "BTC_USDT" not in self.syms:
            self.syms.insert(0, "BTC_USDT")
        self.list_ts = time.time()

    def scan(self):
        st = self.state
        t0 = time.time()
        tick = self.ex.tickers()
        if not tick:
            raise RuntimeError("MEXC ticker list khali")
        if not self.syms or t0 - self.list_ts > 30 * 60:
            self.refresh_list(tick)
        self.tmap = {t.get("symbol"): t for t in tick}
        now = time.time()
        for s in self.syms:
            hv = (self.tmap.get(s) or {}).get("holdVol")
            if hv is None:
                continue
            sn = st["oi"].setdefault(s, [])
            sn.append([int(now), float(hv)])
            st["oi"][s] = [x for x in sn if now - x[0] <= 75 * 60][-80:]

        need5 = (int(now) // 300) * 300 > self.last5

        def fetch(s):
            out = {"k1": None, "d": None, "k5": None}
            try:
                out["k1"] = self.ex.klines(s, "Min1", 260)
            except Exception as e:
                print(f"{s}: 1m fail {e}")
            try:
                out["d"] = self.ex.depth(s)
            except Exception as e:
                print(f"{s}: depth fail {e}")
            if need5:
                try:
                    out["k5"] = self.ex.klines(s, "Min5", 300)
                except Exception as e:
                    print(f"{s}: 5m fail {e}")
            return s, out

        with ThreadPoolExecutor(max_workers=8) as pool:
            data = dict(pool.map(fetch, self.syms))
        ok = sum(1 for d in data.values() if d["k1"])
        if ok < max(3, len(self.syms) // 3):
            raise RuntimeError(f"Sirf {ok}/{len(self.syms)} coins ka data mila")
        if need5:
            self.last5 = (int(now) // 300) * 300
        k1map = {s: d["k1"] for s, d in data.items() if d["k1"]}

        btc = None
        if "BTC_USDT" in k1map:
            c, lv = k1map["BTC_USDT"]
            p = lv[4] if lv else c[-1][4]
            if len(c) >= 61:
                btc = {"1h": pct(c[-60][4], p), "15m": pct(c[-15][4], p)}

        now = time.time()
        pending, walls = [], {}
        for s, d in data.items():
            if not d["k1"]:
                continue
            closed, live = d["k1"]
            price = live[4] if live else closed[-1][4]
            book = None
            if d["d"]:
                try:
                    book = analyze_book(*d["d"], price, self.sizes.get(s, 1.0), st["walls"].get(s))
                    walls[s] = book["state"]
                except Exception as e:
                    print(f"{s}: book fail {e}")
            fr = (self.tmap.get(s) or {}).get("fundingRate")
            fr = float(fr) if fr is not None else None
            snaps = st["oi"].get(s, [])
            alerts = []
            try:
                a = check_ignition(s, d["k1"], book, snaps, fr, btc, now, self.ex)
                if a:
                    alerts.append(a)
                else:
                    a = check_taiyari(s, d["k1"], book, snaps, fr, now)
                    if a:
                        alerts.append(a)
                if d["k5"] and d["k5"][0]:
                    self.k5[s] = d["k5"]
                    f = features5(d["k5"][0], price, (int(now) // 300) * 300)
                    if f:
                        alerts += check_setups5(s, f, book, oi_change(snaps, now, 60, 15), fr, btc)
            except Exception as e:
                print(f"{s}: analysis fail {e}")
                traceback.print_exc()
            for a in alerts:
                if cooled(st, a, now):
                    a["sym"] = s
                    pending.append(a)
        st["walls"] = walls

        stats = day_stats(st, now)
        pending.sort(key=lambda a: a["score"], reverse=True)
        sent = 0
        for a in pending[:MAX_ALERTS]:
            mid = send(a["text"])
            if mid:
                st["alerts"][a["key"]] = [now, a["score"]]
                stats["alerts"] += 1
                sent += 1
                if a.get("track"):
                    tr = dict(a["track"], ts=now, mid=mid)
                    st["open"] = [o for o in st["open"] if o["sym"] != tr["sym"]] + [tr]
        extra = pending[MAX_ALERTS:]
        if extra:
            send("📋 Aur coins mein bhi signal (kam score): " +
                 ", ".join(a["sym"].replace("_", "") for a in extra[:15]))
            for a in extra:
                st["alerts"][a["key"]] = [now, a["score"]]

        if btc and abs(btc["1h"]) >= MARKET_MOVE:
            mk = "MARKET:UP" if btc["1h"] > 0 else "MARKET:DOWN"
            if cooled(st, {"key": mk, "score": 0, "cool": 60}, now):
                send(f"🌊 PURA MARKET {'UPAR' if btc['1h'] > 0 else 'NEECHE'} - BTC 1h {btc['1h']:+.2f}%\n"
                     f"Ab sirf BTC se kafi aage wale coins alert honge. Chase mat karo.")
                st["alerts"][mk] = [now, 0]

        track_results(st, k1map, now)
        st["alerts"] = {k: v for k, v in st["alerts"].items() if now - v[0] <= 6 * 3600}

        hb = datetime.fromtimestamp(now, PKT)
        if hb.hour == HEARTBEAT_H and stats.get("hb") != stats["day"]:
            y = st.get("yday") or {}
            send(f"✅ Crypto bot chal raha hai - {hb.strftime('%d %b, %I:%M %p')} PKT\n"
                 f"MEXC Futures | {len(self.syms)} coins | har 60 sec scan\n"
                 + (f"Kal ka result: ✅ {y.get('win',0)} target | ❌ {y.get('loss',0)} SL | ⏱ {y.get('flat',0)} flat"
                    if y else ""))
            stats["hb"] = stats["day"]
        print(f"[{pkt(now, True)}] scan {time.time() - t0:.1f}s | coins {ok} | alerts {sent} | open {len(st['open'])}")


def main():
    state = load_state()
    r = Runner(state)
    start = time.time()
    boundary = (int(start) // (RUN_EVERY_MIN * 60) + 1) * RUN_EVERY_MIN * 60
    stop_at = boundary - STOP_BEFORE_S
    if stop_at - start < 120:                 # run late shuru hua to agle boundary tak
        stop_at += RUN_EVERY_MIN * 60
    while True:
        t = time.time()
        try:
            r.scan()
            r.fails = 0
        except Exception as e:
            traceback.print_exc()
            r.fails += 1
            if r.fails >= 3 and t - state.get("err", 0) >= 3600:
                send(f"❌ Crypto bot error ({pkt(t, True)} PKT):\n{str(e)[:300]}")
                state["err"] = t
        save_state(state)
        if ONCE:
            break
        nxt = t + SCAN_EVERY
        if nxt + 15 > stop_at:
            break
        time.sleep(max(0, nxt - time.time()))
    save_state(state)
    print("Loop khatam.")


if __name__ == "__main__":
    main()
