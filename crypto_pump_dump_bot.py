#!/usr/bin/env python3
"""
Safdar Crypto - MEXC Futures Early Move Bot (v3)
================================================
Har 10 minute (cron-job.org -> GitHub Actions) MEXC USDT perpetual futures ke top coins
scan karta hai aur in methods ko mila kar signal deta hai:

  PEHLE SE (move se pehle):
   1. Volatility SQUEEZE  - Bollinger width kai ghanton ki sabse tight -> bara move qareeb
   2. Open Interest build-up - naya paisa position bana raha (state file se OI history)
   3. Order book LIQUIDITY - 1% ke andar bid/ask imbalance + bari "walls" (heatmap jaisa),
      jo wall 2+ scans tak tiki rahe usay "real" maana jata hai (spoof filter)
   4. Funding extreme - shorts/longs ek taraf jama -> squeeze fuel

  MOVE KE SHURU MEIN (entry wale):
   5. LIQUIDITY SWEEP - 3h high/low (equal highs/lows) ke stops le kar wapas andar close
   6. ORDER BLOCK retest - fresh OB pe pehli baar wapsi + reaction
   7. MOMENTUM - volume spike + strong 10-min move + 3h breakout

  Filters: EMA200 trend, RSI, BTC 1h direction, cooldown (same coin spam nahi).

Har alert: Bias, Logic, Entry, Target, Invalid (SL), R:R, candle time + sent time
(Pakistan, 12-hour) aur delay seconds mein.

Sirf Python standard library. State (OI history, walls, cooldown) state.json mein
rehti hai - GitHub Actions cache isay runs ke beech save karta hai.

ENV: TELEGRAM_TOKEN, TELEGRAM_CHAT_ID (zaroori) | DRY_RUN=1 | TOP_N=60
     MIN_QUOTE_VOL=10000000 | RUN_EVERY_MIN=10 | STATE_FILE=state.json
"""
import json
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
TOP_N = int(os.getenv("TOP_N", "60"))
MIN_QUOTE_VOL = float(os.getenv("MIN_QUOTE_VOL", "10000000"))   # 24h $10M+
RUN_EVERY_MIN = int(os.getenv("RUN_EVERY_MIN", "10"))
STATE_FILE = os.getenv("STATE_FILE", "state.json")

CANDLE_S = 300                      # 5m candles
WINDOW_S = RUN_EVERY_MIN * 60
HIST = 36                           # 3 ghante ka base
REQ_PER_SEC = 10                    # MEXC public limit se neeche

VOL_SPIKE, VOL_SPIKE_STRONG = 2.0, 3.0
MOVE_PCT = 1.2
OI_UP, OI_UP_STRONG = 3.0, 6.0      # OI 1h %
FUNDING_EXTREME = 0.0005            # 0.05%
IMB_BULL, IMB_BEAR = 0.62, 0.38     # bid share within 1%
WALL_MULT, WALL_MIN_USD = 6.0, 30000
ALERT_SCORE, STRONG_SCORE = 5, 7
COOLDOWN_MIN = 45
PREMOVE_COOLDOWN_MIN = 120
MAX_ALERTS = 5                      # ek run mein zyada se zyada itne alerts (baqi summary mein)
MARKET_MOVE = 1.5                   # BTC 1h itna hile to "pura market" move maana jaye
REL_STRENGTH = 2.0                  # tab coin ko BTC se itna % zyada move karna chahiye
HEARTBEAT_PKT = (9, 0)              # roz 09:00 AM PKT "bot zinda hai" message

PKT = timezone(timedelta(hours=5))
UA = {"User-Agent": "Mozilla/5.0 (SafdarCryptoBot/3.0)"}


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


def http_get(url, params=None, timeout=12, retries=2):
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
    """Price format - coin ki price ke hisaab se sahi decimals (5 significant digits)."""
    if x is None:
        return "-"
    if x >= 1000:
        return f"{x:,.2f}"
    import math
    dec = max(2, 4 - math.floor(math.log10(abs(x)))) if x else 2
    return f"{x:.{dec}f}".rstrip("0").rstrip(".")


def fusd(x):
    if x >= 1e6:
        return f"${x/1e6:.2f}M"
    return f"${x/1e3:.0f}K"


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

    def contract_sizes(self):
        d = self.api("/api/v1/contract/detail") or []
        return {x["symbol"]: float(x.get("contractSize") or 1) for x in d}

    def klines(self, sym):
        end = int(time.time())
        d = self.api(f"/api/v1/contract/kline/{sym}",
                     {"interval": "Min5", "start": end - 300 * CANDLE_S, "end": end})
        t, o, h, l, c = d["time"], d["open"], d["high"], d["low"], d["close"]
        amt = d.get("amount") or d.get("vol")
        rows = [(int(t[i]), float(o[i]), float(h[i]), float(l[i]), float(c[i]), float(amt[i]))
                for i in range(len(t))]
        rows.sort()
        live = rows[-1][4] if rows else None
        closed = [r for r in rows if r[0] + CANDLE_S <= end]
        return closed, live

    def depth(self, sym):
        d = self.api(f"/api/v1/contract/depth/{sym}", {"limit": 200})
        return d.get("bids") or [], d.get("asks") or []


# ======================= ANALYSIS =======================
def features(closed, live, slot_end):
    win = [x for x in closed if slot_end - WINDOW_S < x[0] + CANDLE_S <= slot_end]
    if not win:
        return None
    i0, i1 = closed.index(win[0]), closed.index(win[-1])
    hist = closed[max(0, i0 - HIST):i0]
    if len(hist) < 24 or i1 < 210:
        return None
    pre = closed[:i0]                       # window se pehle ki candles
    upto = closed[:i1 + 1]
    closes = [x[4] for x in upto]
    a = atr(upto) or 0.0
    qv = sum(x[5] for x in win)
    avg5 = sum(x[5] for x in hist) / len(hist)
    lo, hi = min(x[3] for x in hist), max(x[2] for x in hist)

    # Squeeze: abhi ki BB width pichle ~10 ghante ki sabse tight ke qareeb
    widths = [bb_width(closes[:k]) for k in range(len(closes) - 120, len(closes) + 1)]
    pre_widths = [bb_width([x[4] for x in pre][:k]) for k in range(len(pre) - 120, len(pre) + 1)]
    squeeze_now = widths[-1] <= min(widths[:-1]) * 1.15
    squeeze_before = pre_widths[-1] <= min(pre_widths[:-1]) * 1.15

    return {
        "o": win[0][1], "c": win[-1][4],
        "lc_o": win[-1][1], "lc_c": win[-1][4],   # aakhri 5m candle (reaction check)
        "h": max(x[2] for x in win), "l": min(x[3] for x in win),
        "t0": win[0][0], "t1": win[-1][0] + CANDLE_S,
        "vol_ratio": qv / (avg5 * len(win)) if avg5 else 0.0,
        "move": pct(win[0][1], win[-1][4]),
        "move_1h": pct(closed[i1 - 12][4], win[-1][4]),
        "hi": hi, "lo": lo,
        "eq_highs": sum(1 for x in hist if abs(x[2] - hi) / hi <= 0.001),
        "eq_lows": sum(1 for x in hist if abs(x[3] - lo) / lo <= 0.001),
        "ema200": ema(closes, 200),
        "rsi": rsi(closes[-100:]),
        "atr": a,
        "squeeze_now": squeeze_now,
        "squeeze_before": squeeze_before,
        "bbw": widths[-1],
        "live": live,
        "pre": pre,
        "avg5": avg5,
    }


def find_order_block(pre, a, avg5, bull):
    """Fresh (abhi tak untouched) order block - pichle 8 ghante mein."""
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
                continue          # pehle hi touch ho chuka -> fresh nahi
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


def analyze_book(bids, asks, price, csize, prev_walls):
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

    def persistent(w, side):
        pw = (prev_walls or {}).get(side)
        return bool(w and pw and abs(w[0] - pw[0]) / w[0] <= 0.002)

    return {
        "imb": imb, "b1": b1, "a1": a1,
        "bid_wall": bw, "ask_wall": aw,
        "bid_wall_real": persistent(bw, "bid"),
        "ask_wall_real": persistent(aw, "ask"),
    }


def oi_change(snaps, now):
    """snaps: [[ts, holdVol], ...]  -> OI % change ~1h."""
    old = [s for s in snaps if now - 75 * 60 <= s[0] <= now - 50 * 60]
    if not old or not snaps:
        return None
    return pct(old[0][1], snaps[-1][1])


def evaluate(sym, f, book, oi1h, fr, btc_1h):
    """Bull aur bear dono ka score + events. Returns list of alert dicts."""
    bull, bear = [], []          # (points, reason)
    ev_bull, ev_bear = [], []    # events (kis wajah se trigger)
    up = f["move"] > 0

    # --- Momentum ---
    if f["vol_ratio"] >= VOL_SPIKE and abs(f["move"]) >= MOVE_PCT:
        pts = 3 if (f["vol_ratio"] >= VOL_SPIKE_STRONG and abs(f["move"]) >= 2 * MOVE_PCT) else 2
        txt = f"Momentum: 10 min {f['move']:+.2f}%, volume {f['vol_ratio']:.1f}x"
        (bull if up else bear).append((pts, txt))
        (ev_bull if up else ev_bear).append("MOMENTUM")
        if up and f["c"] > f["hi"]:
            bull.append((1, "3 ghante ka HIGH break"))
        if not up and f["c"] < f["lo"]:
            bear.append((1, "3 ghante ka LOW break"))
        if f["squeeze_before"]:
            (bull if up else bear).append((1, "Squeeze se breakout (compression release)"))

    # --- Liquidity sweep (stop hunt) ---
    rng = f["h"] - f["l"]
    if f["l"] < f["lo"] and f["c"] > f["lo"] and rng and (f["c"] - f["l"]) / rng >= 0.6:
        eq = f" ({f['eq_lows']} equal lows)" if f["eq_lows"] >= 2 else ""
        bull.append((2, f"Liquidity SWEEP: 3h low {fp(f['lo'])}{eq} ke stops liye, wapas upar close"))
        ev_bull.append("SWEEP")
    if f["h"] > f["hi"] and f["c"] < f["hi"] and rng and (f["h"] - f["c"]) / rng >= 0.6:
        eq = f" ({f['eq_highs']} equal highs)" if f["eq_highs"] >= 2 else ""
        bear.append((2, f"Liquidity SWEEP: 3h high {fp(f['hi'])}{eq} ke stops liye, wapas neeche close"))
        ev_bear.append("SWEEP")

    # --- Order block retest ---
    ob_b = find_order_block(f["pre"], f["atr"], f["avg5"], True)
    if ob_b and f["l"] <= ob_b[1] and f["c"] >= ob_b[0] and f["lc_c"] > f["lc_o"]:
        bull.append((2, f"Bullish ORDER BLOCK {fp(ob_b[0])}-{fp(ob_b[1])} pe pehli wapsi + reaction"))
        ev_bull.append("OB")
    ob_s = find_order_block(f["pre"], f["atr"], f["avg5"], False)
    if ob_s and f["h"] >= ob_s[0] and f["c"] <= ob_s[1] and f["lc_c"] < f["lc_o"]:
        bear.append((2, f"Bearish ORDER BLOCK {fp(ob_s[0])}-{fp(ob_s[1])} pe pehli wapsi + rejection"))
        ev_bear.append("OB")

    # --- Order book liquidity (heatmap jaisa) ---
    if book:
        if book["imb"] >= IMB_BULL:
            bull.append((1, f"Order book: 1% ke andar {book['imb']*100:.0f}% bids ({fusd(book['b1'])} vs {fusd(book['a1'])})"))
        elif book["imb"] <= IMB_BEAR:
            bear.append((1, f"Order book: 1% ke andar {(1-book['imb'])*100:.0f}% asks ({fusd(book['a1'])} vs {fusd(book['b1'])})"))
        bw, aw = book["bid_wall"], book["ask_wall"]
        if bw and book["bid_wall_real"] and (f["c"] - bw[0]) / f["c"] <= 0.015:
            bull.append((1, f"Real BID wall {fusd(bw[1])} @ {fp(bw[0])} (support, tiki hui)"))
        if aw and book["ask_wall_real"] and (aw[0] - f["c"]) / f["c"] <= 0.015:
            bear.append((1, f"Real ASK wall {fusd(aw[1])} @ {fp(aw[0])} (resistance, tiki hui)"))

    # --- OI + funding ---
    oi_txt = None
    if oi1h is not None and oi1h >= OI_UP:
        pts = 2 if oi1h >= OI_UP_STRONG else 1
        oi_txt = (pts, f"Open Interest {oi1h:+.1f}% (1h) - naya paisa aa raha")
    if fr is not None:
        if fr <= -FUNDING_EXTREME:
            bull.append((1, f"Funding {fr*100:.3f}% - shorts bhare hue (short squeeze fuel)"))
        elif fr >= FUNDING_EXTREME:
            bear.append((1, f"Funding {fr*100:.3f}% - longs bhare hue (long flush fuel)"))

    # --- Trend ---
    if f["ema200"]:
        (bull if f["c"] > f["ema200"] else bear).append((1, "EMA200 trend ke saath"))

    alerts = []
    for side, pts_list, evs in (("BULL", bull, ev_bull), ("BEAR", bear, ev_bear)):
        if not evs:
            continue
        # Pura market BTC ke saath bhaag raha ho to sirf wo coins jo BTC se kafi aage hain
        if evs == ["MOMENTUM"] and btc_1h is not None and abs(btc_1h) >= MARKET_MOVE:
            rel = f["move_1h"] - btc_1h
            if (side == "BULL" and rel < REL_STRENGTH) or (side == "BEAR" and rel > -REL_STRENGTH):
                continue
            pts_list = pts_list + [(1, f"BTC se {rel:+.1f}% zyada strong (asli leader)")]
        lst = list(pts_list)
        if oi_txt:
            lst.append(oi_txt)
        score = sum(p for p, _ in lst)
        opp = sum(p for p, _ in (bear if side == "BULL" else bull))
        if score >= ALERT_SCORE and score - opp >= 2:
            alerts.append(make_trade_alert(sym, f, book, side, score, lst, evs, btc_1h))

    # --- PRE-MOVE: squeeze + OI build-up (move se pehle) ---
    if f["squeeze_now"] and not alerts and oi1h is not None and oi1h >= OI_UP \
            and abs(f["move_1h"]) <= 1.0:
        lean_b = sum(p for p, t in bull)
        lean_s = sum(p for p, t in bear)
        alerts.append(make_premove_alert(sym, f, book, oi1h, fr, lean_b, lean_s,
                                         bull, bear, btc_1h))
    return alerts


# ======================= MESSAGES =======================
def timing_lines(f):
    now = time.time()
    return (f"🕒 Candle: {pkt(f['t0'])} - {pkt(f['t1'])} PKT\n"
            f"📤 Sent: {pkt(now, True)} PKT (close ke {int(now - f['t1'])}s baad)")


def links(sym):
    coin = sym.replace("_", "")
    return (f"📈 https://www.tradingview.com/chart/?symbol=MEXC:{coin}.P\n"
            f"💱 https://futures.mexc.com/exchange/{sym}")


def make_trade_alert(sym, f, book, side, score, reasons, evs, btc_1h):
    up = side == "BULL"
    coin = sym.replace("_", "")
    strong = score >= STRONG_SCORE
    if "SWEEP" in evs:
        title = "LIQUIDITY SWEEP"
    elif "OB" in evs:
        title = "ORDER BLOCK"
    else:
        title = "PUMP" if up else "DUMP"
    icon = ("🟢" if up else "🔴") if title != "PUMP" and title != "DUMP" else ("🚀" if up else "🔻")
    grade = "STRONG" if strong else "MEDIUM"

    entry = f["live"] or f["c"]
    buf = 0.15 * f["atr"]
    sl = (f["l"] - buf) if up else (f["h"] + buf)
    risk = abs(entry - sl)
    # Target: opposite liquidity (3h high/low ya badi wall), warna 2R
    tgt = None
    if up:
        cands = [x for x in [f["hi"], book and book["ask_wall"] and book["ask_wall"][0]] if x and x > entry]
        tgt = min(cands) if cands else None
        if not tgt or (tgt - entry) < risk * 1.5:
            tgt = entry + 2 * risk
    else:
        cands = [x for x in [f["lo"], book and book["bid_wall"] and book["bid_wall"][0]] if x and x < entry]
        tgt = max(cands) if cands else None
        if not tgt or (entry - tgt) < risk * 1.5:
            tgt = entry - 2 * risk
    rr = abs(tgt - entry) / risk if risk else 0

    notes = []
    if f["rsi"] is not None:
        if up and f["rsi"] >= 80:
            notes.append(f"RSI {f['rsi']:.0f} overbought - green candle chase na karo, pullback lo")
        if not up and f["rsi"] <= 20:
            notes.append(f"RSI {f['rsi']:.0f} oversold - red candle chase na karo")
    if btc_1h is not None:
        if up and btc_1h <= -1:
            notes.append(f"BTC 1h {btc_1h:+.1f}% gir raha - risk zyada")
        if not up and btc_1h >= 1:
            notes.append(f"BTC 1h {btc_1h:+.1f}% upar - risk zyada")
    if risk / entry * 100 > 4:
        notes.append("Stop bohat door hai - lot size chhota rakho")

    btc = f" | BTC 1h {btc_1h:+.2f}%" if btc_1h is not None else ""
    text = (
        f"{icon} {title} [{grade}] - {coin}\n"
        f"Score {score} | MEXC Futures\n"
        f"Price: {fp(entry)} | 1h {f['move_1h']:+.2f}%{btc}\n\n"
        f"Bias: {'LONG / Bullish' if up else 'SHORT / Bearish'}\n"
        f"Logic:\n" + "\n".join(f"• {t}" for _, t in reasons) + "\n"
        + "".join(f"⚠️ {n}\n" for n in notes) + "\n"
        f"Entry: {fp(entry)} (ya pullback)\n"
        f"Target: {fp(tgt)}\n"
        f"Invalid / SL: {fp(sl)}\n"
        f"R:R ≈ 1:{rr:.1f}\n\n"
        f"{timing_lines(f)}\n{links(sym)}\n"
        f"Signal hai, guarantee nahi. Risk 1-2% max."
    )
    return {"key": f"{sym}:{side}", "score": score, "text": text, "cool": COOLDOWN_MIN}


def make_premove_alert(sym, f, book, oi1h, fr, lb, ls, bull, bear, btc_1h):
    coin = sym.replace("_", "")
    if lb - ls >= 2:
        lean = "UPAR (PUMP) 🟢"
        why = [t for _, t in bull]
    elif ls - lb >= 2:
        lean = "NEECHE (DUMP) 🔴"
        why = [t for _, t in bear]
    else:
        lean = "Clear nahi ⚪ - breakout candle ka wait karo"
        why = []
    fr_txt = f"{fr*100:.3f}%" if fr is not None else "n/a"
    btc = f"BTC 1h {btc_1h:+.2f}%\n" if btc_1h is not None else ""
    text = (
        f"🟡 BARA MOVE AANE WALA - {coin}\n"
        f"MEXC Futures | Price: {fp(f['live'] or f['c'])} (1h {f['move_1h']:+.2f}%)\n{btc}\n"
        f"Logic:\n"
        f"• Volatility SQUEEZE - price kai ghanton ki sabse tight range mein\n"
        f"• Open Interest {oi1h:+.1f}% (1h) - positions ban rahi, price flat\n"
        + ("" if any("Funding" in t for t in why) else f"• Funding {fr_txt}\n")
        + "".join(f"• {t}\n" for t in why) + "\n"
        f"Lean: {lean}\n"
        f"Plan: {fp(f['hi'])} ke upar 5m close = long | {fp(f['lo'])} ke neeche close = short\n"
        f"Invalid: breakout ke baad price wapas range ke andar\n\n"
        f"{timing_lines(f)}\n{links(sym)}\n"
        f"Ye early warning hai - entry breakout confirm hone pe."
    )
    return {"key": f"{sym}:PRE", "score": 0, "text": text, "cool": PREMOVE_COOLDOWN_MIN}


# ======================= TELEGRAM =======================
def send(text):
    if DRY_RUN or not TG_TOKEN or not TG_CHAT:
        print("----- MESSAGE -----\n" + text + "\n")
        return True
    url = f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage"
    data = urllib.parse.urlencode({"chat_id": TG_CHAT, "text": text[:4000],
                                   "disable_web_page_preview": "true"}).encode()
    for attempt in range(3):
        try:
            urllib.request.urlopen(urllib.request.Request(url, data=data), timeout=15).read()
            return True
        except urllib.error.HTTPError as e:
            if e.code == 429:
                time.sleep(3)
                continue
            print("Telegram error:", e.code, e.read()[:200])
            return False
        except Exception as e:
            print("Telegram error:", e)
            time.sleep(1)
    return False


# ======================= STATE =======================
def load_state():
    try:
        with open(STATE_FILE) as fh:
            s = json.load(fh)
    except Exception:
        s = {}
    for k in ("oi", "walls", "alerts", "stats"):
        s.setdefault(k, {})
    return s


def save_state(s):
    with open(STATE_FILE, "w") as fh:
        json.dump(s, fh, separators=(",", ":"))


def cooled(state, alert, now):
    prev = state["alerts"].get(alert["key"])
    if not prev:
        return True
    ts, sc = prev
    if now - ts >= alert["cool"] * 60:
        return True
    return alert["score"] >= sc + 2      # signal bohat zyada strong ho gaya to dobara bhejo


# ======================= MAIN =======================
def run(state):
    start = time.time()
    slot_end = int(start // WINDOW_S) * WINDOW_S
    ex = Mexc()

    tick = ex.tickers()
    rows = []
    for t in tick:
        s = t.get("symbol", "")
        if not s.endswith("_USDT") or "STOCK" in s:
            continue
        amt = float(t.get("amount24") or 0)
        if amt >= MIN_QUOTE_VOL:
            rows.append((amt, s, t))
    rows.sort(key=lambda r: r[0], reverse=True)
    top = rows[:TOP_N]
    if not top:
        raise RuntimeError("MEXC ticker list khali aayi")
    syms = [s for _, s, _ in top]
    tmap = {s: t for _, s, t in top}
    if "BTC_USDT" not in syms:
        syms.insert(0, "BTC_USDT")
    try:
        sizes = ex.contract_sizes()
    except Exception as e:
        print("contract sizes fail:", e)
        sizes = {}

    # OI snapshots (MEXC OI history nahi deta - hum khud save karte hain)
    now = int(start)
    for s in syms:
        hv = tmap.get(s, {}).get("holdVol")
        if hv is None:
            continue
        snaps = state["oi"].setdefault(s, [])
        snaps.append([now, float(hv)])
        state["oi"][s] = [x for x in snaps if now - x[0] <= 90 * 60][-12:]

    print(f"MEXC | {len(syms)} coins | window {pkt(slot_end - WINDOW_S)}-{pkt(slot_end)} PKT")

    def fetch(s):
        out = {"k": None, "d": None}
        try:
            out["k"] = ex.klines(s)
        except Exception as e:
            print(f"{s}: kline fail {e}")
        try:
            out["d"] = ex.depth(s)
        except Exception as e:
            print(f"{s}: depth fail {e}")
        return s, out

    with ThreadPoolExecutor(max_workers=6) as pool:
        data = dict(pool.map(fetch, syms))

    feats = {}
    for s, d in data.items():
        if d["k"]:
            f = features(d["k"][0], d["k"][1], slot_end)
            if f:
                feats[s] = f
    btc_1h = feats["BTC_USDT"]["move_1h"] if "BTC_USDT" in feats else None
    if len(feats) < max(3, len(syms) // 3):
        raise RuntimeError(f"Sirf {len(feats)}/{len(syms)} coins ka data mila")

    sent = 0
    pending = []
    new_walls = {}
    for s, f in feats.items():
        book = None
        if data[s]["d"]:
            try:
                book = analyze_book(*data[s]["d"], f["live"] or f["c"],
                                    sizes.get(s, 1.0), state["walls"].get(s))
                new_walls[s] = {
                    "bid": book["bid_wall"] and [book["bid_wall"][0], book["bid_wall"][1]],
                    "ask": book["ask_wall"] and [book["ask_wall"][0], book["ask_wall"][1]],
                }
            except Exception as e:
                print(f"{s}: book fail {e}")
        fr = tmap.get(s, {}).get("fundingRate")
        fr = float(fr) if fr is not None else None
        oi1h = oi_change(state["oi"].get(s, []), now)
        for a in evaluate(s, f, book, oi1h, fr, btc_1h):
            if cooled(state, a, now):
                a["sym"] = s
                pending.append(a)
    # Sabse strong pehle; PRE-move warnings ko priority
    pending.sort(key=lambda a: (a["key"].endswith(":PRE"), a["score"]), reverse=True)
    for a in pending[:MAX_ALERTS]:
        if send(a["text"]):
            state["alerts"][a["key"]] = [now, a["score"]]
            sent += 1
    extra = pending[MAX_ALERTS:]
    if extra:
        names = ", ".join(a["sym"].replace("_", "") + (" 🟢" if a["key"].endswith("BULL") else " 🔴" if a["key"].endswith("BEAR") else " 🟡")
                          for a in extra[:15])
        send(f"📋 Is waqt aur coins mein bhi signal hai (kam score):\n{names}")
        for a in extra:
            state["alerts"][a["key"]] = [now, a["score"]]

    # Pura market ek saath move kare to ek alag message
    if btc_1h is not None and abs(btc_1h) >= MARKET_MOVE:
        mk = "MARKET:UP" if btc_1h > 0 else "MARKET:DOWN"
        prev = state["alerts"].get(mk)
        if not prev or now - prev[0] >= 60 * 60:
            same = sum(1 for f2 in feats.values() if f2["move_1h"] * btc_1h > 0 and abs(f2["move_1h"]) >= 1.5)
            send(f"🌊 PURA MARKET {'UPAR' if btc_1h > 0 else 'NEECHE'} - BTC 1h {btc_1h:+.2f}%\n"
                 f"{same}/{len(feats)} coins saath move kar rahe.\n"
                 f"Ab sirf wahi coin alert honge jo BTC se kafi aage hain. Chase mat karo, pullback ka wait karo.")
            state["alerts"][mk] = [now, 0]
    state["walls"] = new_walls
    state["alerts"] = {k: v for k, v in state["alerts"].items() if now - v[0] <= 6 * 3600}

    day = datetime.fromtimestamp(now, PKT).strftime("%Y-%m-%d")
    st = state["stats"]
    if st.get("day") != day:
        st.update({"day": day, "alerts": 0, "runs": 0})
    st["alerts"] = st.get("alerts", 0) + sent
    st["runs"] = st.get("runs", 0) + 1

    hb = datetime.fromtimestamp(slot_end, PKT)
    if (hb.hour, hb.minute) == HEARTBEAT_PKT and st.get("hb") != day:
        send(f"✅ Crypto bot chal raha hai - {hb.strftime('%d %b, %I:%M %p')} PKT\n"
             f"MEXC Futures | {len(feats)} coins scan | aaj ke runs: {st['runs']}, alerts: {st['alerts']}")
        st["hb"] = day
    print(f"Done in {time.time() - start:.1f}s | alerts sent: {sent}")


def main():
    state = load_state()
    try:
        run(state)
        state.pop("err", None)
    except Exception as e:
        traceback.print_exc()
        now = time.time()
        if now - state.get("err", 0) >= 3600:          # error ka message ghante mein ek baar
            send(f"❌ Crypto bot error ({pkt(now, True)} PKT):\n{str(e)[:300]}")
            state["err"] = now
        save_state(state)
        sys.exit(1)
    save_state(state)


if __name__ == "__main__":
    main()
