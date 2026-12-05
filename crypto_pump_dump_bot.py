#!/usr/bin/env python3
"""
Safdar Crypto - Futures Pump/Dump Early Alert Bot  (v2 - 10 min, PKT)
---------------------------------------------------------------------
Har 10 minute (cron-job.org -> GitHub Actions) top USDT perpetual coins scan karta hai.

Timing:
  - 5m candles use hoti hain. Har run EXACT pichle 10 minute ki window check karta hai
    (e.g. 06:20 PM run = 06:10-06:20 PM ki 2 closed candles). Koi candle miss ya
    double nahi hoti.
  - Har alert mein candle ka time aur alert bhejne ka time (Pakistan, 12-hour) hota hai,
    taake delay khud dekh sako.

Alerts:
 1) BUILD-UP (pehle se warning) - Open Interest 1h mein tezi se barha, price flat.
    Sirf us waqt aata hai jab OI threshold CROSS kare (har 10 min repeat nahi hota).
 2) PUMP / DUMP - score system (max 10):
    Volume spike (2) | 10-min move (2) | 3h high/low breakout (1) | OI rise (2)
    | Extreme funding (1) | Taker buy/sell pressure (1, Binance) | EMA200 trend (1)
    + RSI, BTC context, live price info.

Data: Binance Futures; block ho to khud OKX. Sirf Python standard library.

ENV: TELEGRAM_TOKEN, TELEGRAM_CHAT_ID (zaroori) | DRY_RUN=1 | TOP_N=50
     MIN_QUOTE_VOL=20000000 | EXCHANGE=auto|binance|okx | RUN_EVERY_MIN=10
"""
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

# ---------------- Settings ----------------
TG_TOKEN = os.getenv("TELEGRAM_TOKEN", "").strip()
TG_CHAT = os.getenv("TELEGRAM_CHAT_ID", "").strip()
DRY_RUN = os.getenv("DRY_RUN", "0") == "1"
EXCHANGE = os.getenv("EXCHANGE", "auto").lower()
TOP_N = int(os.getenv("TOP_N", "50"))
MIN_QUOTE_VOL = float(os.getenv("MIN_QUOTE_VOL", "20000000"))
RUN_EVERY_MIN = int(os.getenv("RUN_EVERY_MIN", "10"))

CANDLE_MS = 5 * 60 * 1000
WINDOW_MS = RUN_EVERY_MIN * 60 * 1000
HIST = 36                    # 36 x 5m = 3 ghante ka base (avg volume, high/low)

VOL_SPIKE, VOL_SPIKE_STRONG = 2.0, 3.0
MOVE_PCT = 1.2               # 10 min mein 1.2% -> +1, 2.4% -> +2
OI_JUMP, OI_JUMP_STRONG = 2.0, 4.0     # OI 1h %
FUNDING_EXTREME = 0.0005     # 0.05%
TAKER_BULL, TAKER_BEAR = 0.56, 0.44
ALERT_SCORE = 6
STRONG_SCORE = 8

BUILDUP_OI = 5.0             # OI 1h +5% cross kare...
BUILDUP_MAX_MOVE = 1.0       # ...price 1h mein 1% se kam hili ho
BUILDUP_MIN_VOL = 1.2
PREFILTER_VOL = 1.2          # is se kam volume + chhota move = skip (speed)

PKT = timezone(timedelta(hours=5))
UA = {"User-Agent": "Mozilla/5.0 (SafdarCryptoBot)"}


class Blocked(Exception):
    pass


def http_get(url, params=None, timeout=12, retries=2):
    if params:
        url = url + "?" + urllib.parse.urlencode(params)
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers=UA)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read().decode())
        except urllib.error.HTTPError as e:
            if e.code in (403, 451):
                raise Blocked(f"HTTP {e.code} from {url.split('?')[0]}")
            if e.code == 429 and attempt < retries:
                time.sleep(1.5)
                continue
            raise
        except (urllib.error.URLError, TimeoutError):
            if attempt < retries:
                time.sleep(1)
                continue
            raise


def pct(a, b):
    return (b - a) / a * 100 if a else 0.0


def fmt_price(x):
    if x >= 1000:
        return f"{x:,.2f}"
    if x >= 1:
        return f"{x:.4f}".rstrip("0").rstrip(".")
    return f"{x:.8f}".rstrip("0").rstrip(".")


def pkt_time(ms, seconds=False):
    f = "%I:%M:%S %p" if seconds else "%I:%M %p"
    return datetime.fromtimestamp(ms / 1000, PKT).strftime(f)


def now_ms():
    return int(time.time() * 1000)


def ema(vals, n):
    if len(vals) < n:
        return None
    k = 2 / (n + 1)
    e = sum(vals[:n]) / n
    for v in vals[n:]:
        e = v * k + e * (1 - k)
    return e


def rsi(vals, n=14):
    if len(vals) < n + 1:
        return None
    gains = losses = 0.0
    for i in range(1, n + 1):
        d = vals[i] - vals[i - 1]
        gains += max(d, 0); losses += max(-d, 0)
    ag, al = gains / n, losses / n
    for i in range(n + 1, len(vals)):
        d = vals[i] - vals[i - 1]
        ag = (ag * (n - 1) + max(d, 0)) / n
        al = (al * (n - 1) + max(-d, 0)) / n
    return 100.0 if al == 0 else 100 - 100 / (1 + ag / al)


# ---------------- Exchanges ----------------
# candles(sym) -> (closed, live_price)
#   closed: list of (open_ms, o, h, l, c, quote_vol, taker_buy_quote_vol|None), oldest first

class Binance:
    name = "Binance"
    base = "https://fapi.binance.com"
    oi_delay = 0.1
    btc = "BTCUSDT"

    def __init__(self):
        self._funding = None

    def top_symbols(self):
        data = http_get(self.base + "/fapi/v1/ticker/24hr")
        rows = [d for d in data
                if d["symbol"].endswith("USDT") and "_" not in d["symbol"]
                and float(d["quoteVolume"]) >= MIN_QUOTE_VOL]
        rows.sort(key=lambda d: float(d["quoteVolume"]), reverse=True)
        return [d["symbol"] for d in rows[:TOP_N]]

    def candles(self, sym):
        k = http_get(self.base + "/fapi/v1/klines",
                     {"symbol": sym, "interval": "5m", "limit": 300})
        t = now_ms()
        live = float(k[-1][4])
        closed = [(int(c[0]), float(c[1]), float(c[2]), float(c[3]), float(c[4]),
                   float(c[7]), float(c[10])) for c in k if int(c[6]) < t]
        return closed, live

    def oi_series(self, sym):
        d = http_get(self.base + "/futures/data/openInterestHist",
                     {"symbol": sym, "period": "5m", "limit": 15})
        return [float(x["sumOpenInterest"]) for x in d]  # oldest first

    def funding(self, sym):
        if self._funding is None:
            d = http_get(self.base + "/fapi/v1/premiumIndex")
            self._funding = {x["symbol"]: float(x["lastFundingRate"]) for x in d}
        return self._funding.get(sym)

    def label(self, sym):
        return sym

    def tv(self, sym):
        return f"https://www.tradingview.com/chart/?symbol=BINANCE:{sym}.P"


class OKX:
    name = "OKX"
    base = "https://www.okx.com"
    oi_delay = 0.45   # OKX rubik rate limit tight hai
    btc = "BTC-USDT-SWAP"

    def _get(self, path, params):
        d = http_get(self.base + path, params)
        if str(d.get("code")) != "0":
            raise RuntimeError(f"OKX error {d.get('code')}: {d.get('msg')}")
        return d["data"]

    def top_symbols(self):
        d = self._get("/api/v5/market/tickers", {"instType": "SWAP"})
        rows = []
        for x in d:
            if not x["instId"].endswith("-USDT-SWAP"):
                continue
            qv = float(x.get("volCcy24h") or 0) * float(x.get("last") or 0)
            if qv >= MIN_QUOTE_VOL:
                rows.append((qv, x["instId"]))
        rows.sort(reverse=True)
        return [i for _, i in rows[:TOP_N]]

    def candles(self, sym):
        d = self._get("/api/v5/market/candles",
                      {"instId": sym, "bar": "5m", "limit": 300})
        live = float(d[0][4]) if d else 0.0
        d = [c for c in d if len(c) > 8 and c[8] == "1"]
        d.reverse()
        closed = [(int(c[0]), float(c[1]), float(c[2]), float(c[3]), float(c[4]),
                   float(c[7]), None) for c in d]
        return closed, live

    def oi_series(self, sym):
        d = self._get("/api/v5/rubik/stat/contracts/open-interest-history",
                      {"instId": sym, "period": "5m", "limit": 15})
        return [float(x[2]) for x in reversed(d)]

    def funding(self, sym):
        d = self._get("/api/v5/public/funding-rate", {"instId": sym})
        return float(d[0]["fundingRate"]) if d else None

    def label(self, sym):
        return sym.replace("-SWAP", "").replace("-", "")

    def tv(self, sym):
        return f"https://www.tradingview.com/chart/?symbol=OKX:{self.label(sym)}.P"


# ---------------- Analysis ----------------

def features(closed, live, slot_end):
    """Pichle 10 min (window) ki candles + context nikalta hai."""
    win = [x for x in closed if slot_end - WINDOW_MS < x[0] + CANDLE_MS <= slot_end]
    if not win:
        return None
    i0 = closed.index(win[0])
    i1 = closed.index(win[-1])
    hist = closed[max(0, i0 - HIST):i0]
    if len(hist) < 24 or i1 < 210:
        return None

    qv = sum(x[5] for x in win)
    avg = sum(x[5] for x in hist) / len(hist) * len(win)
    tb = None
    if all(x[6] is not None for x in win) and qv:
        tb = sum(x[6] for x in win) / qv
    closes = [x[4] for x in closed[:i1 + 1]]
    cl = win[-1][4]
    return {
        "o": win[0][1], "c": cl,
        "h": max(x[2] for x in win), "l": min(x[3] for x in win),
        "t0": win[0][0], "t1": win[-1][0] + CANDLE_MS,
        "vol_ratio": qv / avg if avg else 0.0,
        "move": pct(win[0][1], cl),
        "move_1h": pct(closed[i1 - 12][4], cl),
        "hi": max(x[2] for x in hist), "lo": min(x[3] for x in hist),
        "taker": tb,
        "ema200": ema(closes, 200),
        "rsi": rsi(closes[-100:], 14),
        "live": live,
    }


def oi_stats(vals):
    """OI 1h change abhi, aur 10 min pehle (cross detect karne ke liye)."""
    if len(vals) < 15:
        return None, None
    return pct(vals[-13], vals[-1]), pct(vals[-15], vals[-3])


def build_alert(ex, sym, f, oi_now, oi_prev, fr, btc_1h):
    name = ex.label(sym)
    side = "PUMP" if f["move"] > 0 else "DUMP"
    up = side == "PUMP"
    score, mx, why = 0, 0, []

    mx += 2
    if f["vol_ratio"] >= VOL_SPIKE_STRONG:
        score += 2; why.append(f"Volume {f['vol_ratio']:.1f}x average (bohat strong)")
    elif f["vol_ratio"] >= VOL_SPIKE:
        score += 1; why.append(f"Volume {f['vol_ratio']:.1f}x average")

    mx += 2
    if abs(f["move"]) >= 2 * MOVE_PCT:
        score += 2; why.append(f"10 min mein {f['move']:+.2f}%")
    elif abs(f["move"]) >= MOVE_PCT:
        score += 1; why.append(f"10 min mein {f['move']:+.2f}%")

    mx += 1
    if up and f["c"] > f["hi"]:
        score += 1; why.append("3 ghante ka HIGH break")
    if not up and f["c"] < f["lo"]:
        score += 1; why.append("3 ghante ka LOW break")

    if oi_now is not None:
        mx += 2
        if oi_now >= OI_JUMP_STRONG:
            score += 2; why.append(f"Open Interest {oi_now:+.1f}% (1h) - naya paisa aa raha")
        elif oi_now >= OI_JUMP:
            score += 1; why.append(f"Open Interest {oi_now:+.1f}% (1h)")

    if fr is not None:
        mx += 1
        if up and fr <= -FUNDING_EXTREME:
            score += 1; why.append(f"Funding {fr*100:.3f}% - shorts phanse (squeeze fuel)")
        if not up and fr >= FUNDING_EXTREME:
            score += 1; why.append(f"Funding {fr*100:.3f}% - longs zyada (flush fuel)")

    if f["taker"] is not None:
        mx += 1
        if up and f["taker"] >= TAKER_BULL:
            score += 1; why.append(f"Market buyers {f['taker']*100:.0f}% - aggressive buying")
        if not up and f["taker"] <= TAKER_BEAR:
            score += 1; why.append(f"Market sellers {(1-f['taker'])*100:.0f}% - aggressive selling")

    if f["ema200"] is not None:
        mx += 1
        if (up and f["c"] > f["ema200"]) or (not up and f["c"] < f["ema200"]):
            score += 1; why.append("EMA200 trend ke saath")

    t_candle = f"{pkt_time(f['t0'])} - {pkt_time(f['t1'])}"
    t_sent = pkt_time(now_ms(), seconds=True)
    lag_s = max(0, (now_ms() - f["t1"]) // 1000)
    btc_txt = f"BTC 1h: {btc_1h:+.2f}%" if btc_1h is not None else ""

    if (score >= ALERT_SCORE and f["vol_ratio"] >= VOL_SPIKE
            and abs(f["move"]) >= MOVE_PCT):
        strong = score >= STRONG_SCORE
        icon = ("🚀" if up else "🔻") * (2 if strong else 1)
        grade = "STRONG" if strong else "MEDIUM"
        notes = []
        if f["rsi"] is not None:
            if up and f["rsi"] >= 80:
                notes.append(f"RSI {f['rsi']:.0f} - overbought, chase bilkul mat karo")
            elif not up and f["rsi"] <= 20:
                notes.append(f"RSI {f['rsi']:.0f} - oversold, bounce aa sakta hai")
        if btc_1h is not None:
            if up and btc_1h <= -1:
                notes.append("BTC gir raha hai - pump kamzor ho sakta hai")
            if not up and btc_1h >= 1:
                notes.append("BTC upar ja raha hai - dump kamzor ho sakta hai")
        invalid = f["l"] if up else f["h"]
        plan = ("Pullback / retest pe long dekho, green candle chase mat karo"
                if up else "Pullback / retest pe short dekho, red candle chase mat karo")
        return (
            f"{icon} {side} ALERT [{grade}] - {name}\n"
            f"Score: {score}/{mx} | {ex.name} Futures\n"
            f"Price: {fmt_price(f['c'])}  | Abhi: {fmt_price(f['live'])}\n"
            f"1h: {f['move_1h']:+.2f}%   {btc_txt}\n\n"
            f"Bias: {'Bullish' if up else 'Bearish'}\n"
            f"Logic:\n" + "\n".join(f"• {w}" for w in why) + "\n"
            + ("".join(f"⚠️ {n}\n" for n in notes)) + "\n"
            f"Plan: {plan}\n"
            f"Invalid: {fmt_price(invalid)} {'ke neeche close' if up else 'ke upar close'}\n\n"
            f"🕒 Candle: {t_candle} PKT\n"
            f"📤 Sent: {t_sent} PKT (candle close ke {lag_s}s baad)\n"
            f"📈 {ex.tv(sym)}\n"
            f"Alert hai, guarantee nahi. Risk 1-2% max."
        )

    # BUILD-UP: sirf jab OI threshold abhi cross kare
    if (oi_now is not None and oi_prev is not None
            and oi_now >= BUILDUP_OI and oi_prev < BUILDUP_OI
            and abs(f["move_1h"]) <= BUILDUP_MAX_MOVE
            and f["vol_ratio"] >= BUILDUP_MIN_VOL):
        if fr is not None and fr < 0:
            lean = "PUMP lean 🟢 (funding negative - shorts bhar rahe)"
        elif fr is not None and fr >= FUNDING_EXTREME * 0.6:
            lean = "DUMP lean 🔴 (funding high - longs bhar rahe)"
        else:
            lean = "Direction clear nahi ⚪ - breakout ka wait karo"
        if f["taker"] is not None:
            lean += f"\nMarket buyers: {f['taker']*100:.0f}%"
        fr_txt = f"{fr*100:.3f}%" if fr is not None else "n/a"
        return (
            f"⚠️ BUILD-UP - {name} ({ex.name} Futures)\n"
            f"Price: {fmt_price(f['c'])}  (1h {f['move_1h']:+.2f}% - abhi flat)\n"
            f"{btc_txt}\n\n"
            f"Logic:\n"
            f"• Open Interest {oi_now:+.1f}% sirf 1 ghante mein\n"
            f"• Volume {f['vol_ratio']:.1f}x average\n"
            f"• Funding {fr_txt}\n\n"
            f"Lean: {lean}\n"
            f"Plan: 3h range HIGH {fmt_price(f['hi'])} / LOW {fmt_price(f['lo'])} - "
            f"jidhar candle close se break ho udhar dekho\n\n"
            f"🕒 Data: {t_candle} PKT | Sent: {t_sent}\n"
            f"📈 {ex.tv(sym)}\n"
            f"Sirf warning - bara move aa sakta hai."
        )
    return None


# ---------------- Telegram ----------------

def send(text):
    if DRY_RUN or not TG_TOKEN or not TG_CHAT:
        print("----- MESSAGE -----\n" + text + "\n")
        return
    url = f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage"
    data = urllib.parse.urlencode({
        "chat_id": TG_CHAT, "text": text[:4000],
        "disable_web_page_preview": "true",
    }).encode()
    try:
        urllib.request.urlopen(urllib.request.Request(url, data=data), timeout=15).read()
    except Exception as e:
        print("Telegram send failed:", e)
    time.sleep(0.3)


# ---------------- Main ----------------

def pick_exchange():
    order = {"binance": [Binance], "okx": [OKX]}.get(EXCHANGE, [Binance, OKX])
    for E in order:
        ex = E()
        try:
            syms = ex.top_symbols()
            if syms:
                return ex, syms
        except Blocked as e:
            print(f"{ex.name} blocked ({e}) - next exchange...")
        except Exception as e:
            print(f"{ex.name} error: {e}")
    return None, []


def main():
    start = now_ms()
    # Window = pichle poore 10 minute (e.g. run 06:20:40 -> 06:10:00-06:20:00)
    slot_end = (start // WINDOW_MS) * WINDOW_MS

    ex, syms = pick_exchange()
    if not ex:
        send("❌ Crypto bot: Binance aur OKX dono se data nahi mila.")
        sys.exit(1)
    if ex.btc not in syms:
        syms.insert(0, ex.btc)
    print(f"{ex.name} | {len(syms)} coins | window ends {pkt_time(slot_end)} PKT")

    # Phase 1: saari candles parallel mein (fast)
    def fetch(s):
        try:
            return s, ex.candles(s)
        except Exception as e:
            print(f"{s}: candles fail ({e})")
            return s, None
    workers = 8 if ex.name == "Binance" else 5
    with ThreadPoolExecutor(max_workers=workers) as pool:
        data = dict(pool.map(fetch, syms))

    feats = {}
    for s, d in data.items():
        if d:
            f = features(d[0], d[1], slot_end)
            if f:
                feats[s] = f
    btc_1h = feats[ex.btc]["move_1h"] if ex.btc in feats else None

    # Phase 2: sirf active coins ka OI + funding (kam API calls, zyada speed)
    cands = [s for s, f in feats.items()
             if f["vol_ratio"] >= PREFILTER_VOL or abs(f["move"]) >= MOVE_PCT]
    print(f"Candidates: {len(cands)}")
    alerts = 0
    for s in cands:
        f = feats[s]
        try:
            oi_now, oi_prev = oi_stats(ex.oi_series(s))
        except Blocked:
            raise
        except Exception:
            oi_now = oi_prev = None
        try:
            fr = ex.funding(s)
        except Exception:
            fr = None
        msg = build_alert(ex, s, f, oi_now, oi_prev, fr, btc_1h)
        if msg:
            send(msg)
            alerts += 1
        time.sleep(ex.oi_delay)
    took = (now_ms() - start) / 1000
    print(f"Done in {took:.1f}s. Alerts: {alerts}")


if __name__ == "__main__":
    main()
