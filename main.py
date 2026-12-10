"""Slope & Snapback — a deterministic paper-trading bot for the pump.fun replay.

Two lanes, one bot. Most new pump.fun coins bleed out and a few run hard, so:

* Grind lane: wait for a coin to prove it is alive (many distinct buyers
  pushing real SOL in over a short window, price climbing and holding near its
  window high), buy a small probe, scale in only while the tape keeps
  confirming, and harvest winners in stages (half at +20%, half of the rest
  at +100%) while losers are cut fast with a hard stop, a trailing stop and a
  fade exit.
* Lottery lane: when a coin's real SOL first crosses 18 SOL while still
  climbing, about one in five such coins goes on to complete the curve
  (median ~4x from there on the dev window, mean ~1.1x even counting the
  losers), so buy one small ticket and hold it with a very wide stop — the
  completions pay for the many tickets that bleed out.

A separate tiny probe lane keeps the run above the 20-coin guardrail even in
quiet stretches.

Everything is deterministic: no clock, no environment, no unseeded randomness.
Iteration is only over insertion-ordered dicts/lists fed by the batch stream;
sets are used for membership tests only. All money math on positions is exact
integer lamport math; floats are used only for price ratios.

Protocol: agent-fun/replay/v2, spoken through the vendored SDK shim
(vendor/makefun_bot.py). stdout carries replies only; diagnostics go to stderr.
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import makefun_bot  # noqa: E402  (after the sys.path line)

LAM = makefun_bot.LAMPORTS_PER_SOL
# Curve fee per trade side: protocol 95 bps + creator 30 bps = 125 bps.
FEE_BPS = 125
TX_SOL = 0.000105  # base 5000 + priority 100000 lamports, per order

# ---- entry signal -----------------------------------------------------------
# Tuned on the dev window (128k events, 1222 mints): raw momentum entries are
# only faintly positive before fees (+2% gross at TP+20%/SL-10%), and the
# round trip costs ~2.6-3.2% of a small stake, so entries must be rare and
# strong — breadth, inflow and acceleration filters on top of the price rise —
# and stakes big enough that the fixed tx fee stops dominating.
WINDOW = 90            # entry lookback, slots
MIN_AGE = 900          # slots since CreateEvent before an entry is allowed
MIN_RQ_SOL = 3.0       # real SOL in the curve at entry, lower bound
MAX_RQ_SOL = 60.0      # upper bound: leave room before completion (~85 SOL)
MIN_BUYS = 10          # buy trades inside the window
MIN_BUYERS = 8         # distinct buying wallets inside the window
MIN_NET_SOL = 2.0      # net SOL in (buys minus sells) over the window
MIN_UP = 0.25          # price rise over the window, lower bound
MAX_UP = 1.00          # price rise over the window, upper bound
NEAR_HIGH = 0.98       # price now must be at least this share of window high
MAX_TOP_SHARE = 0.45   # largest single buyer at most this share of buy SOL
COOLDOWN = 600         # slots to wait after an exit before re-entering a mint
MAX_ENTRIES = 2        # most entries per mint over the run

# ---- sizing -----------------------------------------------------------------
FIRST_SOL = 0.05       # first buy of a position
ADD_SOL = 0.05         # each scale-in buy
MAX_STAKE_SOL = 0.20   # most SOL into one position
ADD_STEP = 0.10        # add only once price is this far above the last buy
ADD_IF_UP = 0.05       # add only while the position is up at least this much
ADD_NET_SOL = 0.5      # add only while net SOL over the window is at least this
MIN_BUY_SOL = 0.01     # smallest buy worth sending
MAX_EXPOSURE_SOL = 2.0  # most SOL at cost across all main positions at once
MAX_MAIN = 2           # most grind positions open at once (rest are lottery)
BUY_SLIP_BPS = 1000
SELL_SLIP_BPS = 10000

# ---- lottery lane ------------------------------------------------------------
# Buy one small ticket when a coin's real SOL first crosses LOTTERY_RQ_SOL
# while still climbing. Dev-window base rates: of coins that reach 20 SOL of
# real reserves, ~21% complete (median ~3.9x from there); of those that reach
# 15, ~14% complete. The ticket is held with a very wide stop because
# completers dip hard on the way up; the completions pay for the bleed-outs.
# The grind lane burns fees on faintly-positive momentum, so v4 shifts weight
# here: a lower crossing, a bigger ticket, more tickets open at once.
LOTTERY_RQ_SOL = 15.0
LOTTERY_MAX_RQ_SOL = 60.0
LOTTERY_SOL = 0.03
LOTTERY_MAX_OPEN = 3
LOTTERY_STOP = 0.35    # sell all when value falls below this share of cost
LOTTERY_TRAIL_ARM = 2.00  # trailing stop arms once value reaches this multiple
LOTTERY_TRAIL = 0.75   # ... then sell all below this share of peak
LOTTERY_LOOKBACK = 300  # slots; price must not be below its price back then

# ---- exits ------------------------------------------------------------------
# Grind the winners in stages instead of waiting for a rare +50%: half off at
# +20%, half of the rest at +100%, the remainder rides a trailing stop.
STOP_LOSS = 0.90       # sell all when value falls below this share of cost
TP1 = 1.20             # sell half the tokens at this multiple of cost
TP2 = 2.00             # sell half of what is left at this multiple
TRAIL_ARM = 1.20       # trailing stop arms once value reaches this multiple
TRAIL = 0.85           # ... then sell all when value falls below this share of peak
MAX_HOLD = 1800        # slots; then exit unless up at least HOLD_IF_UP
HOLD_IF_UP = 0.15
FADE_WINDOW = 60       # slots; exit when net SOL over it falls below -FADE_SOL
FADE_SOL = 0.3
BIG_SELL_SOL = 1.0     # exit on any single recorded sell of at least this

# ---- guardrail probes -------------------------------------------------------
# Probes exist only to keep the run above the 20-coin guardrail, and a probe
# round trip costs ~3.5% of its small stake, so they fire only when the coin
# count is genuinely behind pace, and only into an uptrend — never into a
# falling tape. Main entries alone usually cover the guardrail.
TARGET_COINS = 20
TARGET_FILLS = 80
PACE_SECS = 21600      # 6h window, in block seconds
PROBE_SOL = 0.02
PROBE_TP = 1.10        # sell a probe when it is up this much
PROBE_SL = 0.94        # ... or down this much
PROBE_MAX_HOLD = 900   # slots
PROBE_MIN_UP = 0.03    # probe only when price is up this much over 60 slots
MAX_PROBES = 1

KEEP = 1600            # slots of tape kept per mint


def value_lamports(tokens, vt, vq, tx_lamports):
    """Net SOL (lamports) a sale of `tokens` would realise, curve fee deducted."""
    if tokens <= 0 or vt <= 0:
        return -tx_lamports
    out = tokens * vq // (vt + tokens)
    return out * (10000 - FEE_BPS) // 10000 - tx_lamports


class Tape:
    __slots__ = ("created", "trades", "entries", "last_exit")

    def __init__(self):
        self.created = None       # slot of CreateEvent, None if unseen
        self.trades = []          # (slot, is_buy, sol, user, price) oldest first
        self.entries = 0          # entries taken on this mint
        self.last_exit = -10**12  # slot of the last exit


class Held:
    __slots__ = ("opened", "stage", "cost", "peak", "invested",
                 "last_add_price", "exiting")

    def __init__(self, opened, cost_lamports, price):
        self.opened = opened
        self.stage = 0            # 0 = no take-profit yet, 1 = TP1 done, 2 = TP2 done
        self.cost = cost_lamports  # remaining cost basis, lamports
        self.peak = 0             # peak remaining value, lamports
        self.invested = cost_lamports  # total SOL ever put in, lamports
        self.last_add_price = price
        self.exiting = False


# ---- module state -----------------------------------------------------------
tapes = {}          # mint -> Tape, first-seen order
held = {}           # mint -> Held
lottery = {}        # mint -> {"opened": slot, "cost": lamports, "peak": lamports}
lottery_tried = set()  # mints already given one lottery ticket; membership only
probes = {}         # mint -> {"opened": slot, "cost": lamports}
sent = {}           # client_id -> (mint, side, quote_lamports)
my_fills = 0
my_coins = set()    # membership only, never iterated
first_time = None
last_time = None


def tape_of(mint):
    t = tapes.get(mint)
    if t is None:
        t = Tape()
        tapes[mint] = t
    return t


def entry_signal(t, now, rq_sol):
    """True when the tape shows a live, broadening, accelerating climb."""
    if rq_sol < MIN_RQ_SOL or rq_sol > MAX_RQ_SOL:
        return False
    if t.created is None or now - t.created < MIN_AGE:
        return False
    start = now - WINDOW
    mid = now - WINDOW // 2
    buy_sol = 0.0
    sell_sol = 0.0
    buys = 0
    net_old = 0.0
    net_new = 0.0
    start_price = -1.0
    high = 0.0
    last = 0.0
    by_user = {}
    for (slot, is_buy, sol, user, price) in t.trades:
        if slot <= start:
            start_price = price
            continue
        if start_price < 0:
            start_price = price
        if is_buy:
            buy_sol += sol
            buys += 1
            by_user[user] = by_user.get(user, 0.0) + sol
            if slot <= mid:
                net_old += sol
            else:
                net_new += sol
        else:
            sell_sol += sol
            if slot <= mid:
                net_old -= sol
            else:
                net_new -= sol
        if price > high:
            high = price
        last = price
    if buys < MIN_BUYS or len(by_user) < MIN_BUYERS:
        return False
    if buy_sol - sell_sol < MIN_NET_SOL:
        return False
    if start_price <= 0 or last <= 0:
        return False
    up = last / start_price - 1.0
    if up < MIN_UP or up > MAX_UP:
        return False
    if last < high * NEAR_HIGH:
        return False
    if net_new <= 0 or net_new < net_old:
        return False
    top = 0.0
    for v in by_user.values():
        if v > top:
            top = v
    if buy_sol > 0 and top > MAX_TOP_SHARE * buy_sol:
        return False
    return True


def net_flow(t, now, window):
    """Net SOL (buys minus sells) over the last `window` slots."""
    total = 0.0
    for i in range(len(t.trades) - 1, -1, -1):
        slot, is_buy, sol, _user, _price = t.trades[i]
        if slot <= now - window:
            break
        total += sol if is_buy else -sol
    return total


def on_batch(state, batch):
    global my_fills, first_time, last_time
    now = batch["slot"]
    tx = state.tx_fee_lamports()
    caps = state.hello["caps"]
    cap_orders = caps["max_orders_per_batch"]

    # --- fold this batch's fills into our own books -------------------------
    for f in batch["fills"]:
        if f["status"] == "filled" and not f["client_id"].startswith("_"):
            my_fills += 1
            my_coins.add(f["mint"])
        info = sent.pop(f["client_id"], None)
        if info is not None and f["status"] == "filled" and info[1] == "buy":
            h = held.get(info[0])
            if h is not None:
                h.cost += int(f["quote_lamports"])
                h.invested += int(f["quote_lamports"])
            lo = lottery.get(info[0])
            if lo is not None:
                lo["cost"] += int(f["quote_lamports"])
            p = probes.get(info[0])
            if p is not None:
                p["cost"] += int(f["quote_lamports"])

    # --- fold the events into the tapes --------------------------------------
    traded = []            # mints with a trade this batch, in event order
    traded_seen = set()
    big_sell = set()       # mints with a single sell >= BIG_SELL_SOL this batch
    for e in batch["events"]:
        bt = e.get("block_time")
        if bt is not None:
            if first_time is None:
                first_time = bt
            if last_time is None or bt > last_time:
                last_time = bt
        mint = e["mint"]
        if e["event"] == "CreateEvent":
            tape_of(mint).created = e["slot"]
        elif e["event"] == "TradeEvent":
            t = tape_of(mint)
            sol = int(e["sol_amount"]) / LAM
            vt = int(e["virtual_token_reserves"])
            vq = int(e["virtual_quote_reserves"])
            price = vq / vt if vt > 0 else 0.0
            t.trades.append((e["slot"], bool(e["is_buy"]), sol, e["user"], price))
            if mint not in traded_seen:
                traded_seen.add(mint)
                traded.append(mint)
            if not e["is_buy"] and sol >= BIG_SELL_SOL:
                big_sell.add(mint)
        else:  # CompleteEvent
            tape_of(mint)
    for mint in traded:
        t = tapes[mint]
        cut = 0
        while cut < len(t.trades) and t.trades[cut][0] <= now - KEEP:
            cut += 1
        if cut:
            del t.trades[:cut]

    marks = {}
    for m in batch["marks"]:
        marks[m["mint"]] = m
    pending_by_mint = {}
    for po in state.pending.values():
        pending_by_mint[po.order["mint"]] = pending_by_mint.get(po.order["mint"], 0) + 1

    orders = []

    def push(order):
        if len(orders) >= cap_orders:
            return False
        cid = state.client_id()
        order["client_id"] = cid
        orders.append(order)
        sent[cid] = (order["mint"], order["side"],
                     int(order.get("quote_lamports", 0)))
        return True

    def curve_reserves(mint):
        curve = state.curves.get(mint)
        if curve is None:
            return None
        mk = marks.get(mint)
        if mk is not None:
            return (int(mk["virtual_token_reserves"]),
                    int(mk["virtual_quote_reserves"]),
                    int(mk["real_quote_reserves"]))
        return (int(curve.virtual_token_reserves),
                int(curve.virtual_quote_reserves),
                int(curve.real_quote_reserves))

    # --- exits for main positions -------------------------------------------
    for mint in list(held.keys()):
        h = held[mint]
        pos = state.positions.get(mint)
        curve = state.curves.get(mint)
        if pos is None:
            if mint not in pending_by_mint:
                del held[mint]
                tape_of(mint).last_exit = now
            continue
        if curve is None or curve.complete:
            continue
        if mint in pending_by_mint:
            # An order for this mint is in flight: wait for its fill before
            # deciding anything, so a take-profit cannot fire twice.
            continue
        if h.cost <= 0:
            continue
        res = curve_reserves(mint)
        if res is None:
            continue
        vt, vq, _rq = res
        tokens = int(pos.token_amount)
        value = value_lamports(tokens, vt, vq, tx)
        if value > h.peak:
            h.peak = value
        t = tape_of(mint)
        sell_all = False
        sell_half = False
        if value < int(h.cost * STOP_LOSS):
            sell_all = True
        elif h.stage == 0 and value >= int(h.cost * TP1):
            sell_half = True
        elif h.stage == 1 and value >= int(h.cost * TP2):
            sell_half = True
        if not sell_all and not sell_half:
            if h.peak >= int(h.cost * TRAIL_ARM) and value < int(h.peak * TRAIL):
                sell_all = True
            elif now - h.opened > MAX_HOLD and value < int(h.cost * (1 + HOLD_IF_UP)):
                sell_all = True
            elif net_flow(t, now, FADE_WINDOW) < -FADE_SOL:
                sell_all = True
            elif mint in big_sell:
                sell_all = True
        if sell_half:
            amount = tokens // 2
            if amount > 0 and mint not in pending_by_mint:
                if push({"side": "sell", "mint": mint, "token_amount": amount,
                         "max_slippage_bps": SELL_SLIP_BPS}):
                    h.cost = h.cost * (tokens - amount) // tokens
                    h.peak = h.peak * (tokens - amount) // tokens
                    h.stage += 1
        elif sell_all:
            if mint not in pending_by_mint:
                if push({"side": "sell", "mint": mint, "token_amount": tokens,
                         "max_slippage_bps": SELL_SLIP_BPS}):
                    h.exiting = True

    # --- lottery exits: wide stop, then trail the peak once it doubles -------
    for mint in list(lottery.keys()):
        lo = lottery[mint]
        pos = state.positions.get(mint)
        curve = state.curves.get(mint)
        if pos is None:
            if mint not in pending_by_mint:
                del lottery[mint]
                tape_of(mint).last_exit = now
            continue
        if curve is None or curve.complete or mint in pending_by_mint:
            continue
        if lo["cost"] <= 0:
            continue
        res = curve_reserves(mint)
        if res is None:
            continue
        vt, vq, _rq = res
        value = value_lamports(int(pos.token_amount), vt, vq, tx)
        if value > lo["peak"]:
            lo["peak"] = value
        sell = False
        if value < int(lo["cost"] * LOTTERY_STOP):
            sell = True
        elif (lo["peak"] >= int(lo["cost"] * LOTTERY_TRAIL_ARM)
                and value < int(lo["peak"] * LOTTERY_TRAIL)):
            sell = True
        if sell:
            push({"side": "sell", "mint": mint,
                  "token_amount": int(pos.token_amount),
                  "max_slippage_bps": SELL_SLIP_BPS})

    # --- probe exits: sell the whole probe as soon as it resolves ------------
    for mint in list(probes.keys()):
        p = probes[mint]
        pos = state.positions.get(mint)
        curve = state.curves.get(mint)
        if pos is None:
            if mint not in pending_by_mint:
                del probes[mint]
                tape_of(mint).last_exit = now
            continue
        if curve is None or curve.complete or mint in pending_by_mint:
            continue
        res = curve_reserves(mint)
        if res is None:
            continue
        vt, vq, _rq = res
        value = value_lamports(int(pos.token_amount), vt, vq, tx)
        if (value >= int(p["cost"] * PROBE_TP)
                or value <= int(p["cost"] * PROBE_SL)
                or now - p["opened"] > PROBE_MAX_HOLD):
            push({"side": "sell", "mint": mint,
                  "token_amount": int(pos.token_amount),
                  "max_slippage_bps": SELL_SLIP_BPS})

    # --- entries and scale-ins ----------------------------------------------
    free = state.free_cash_lamports()
    slots_left = caps["max_open_positions"] - state.committed_position_count()
    exposure = 0
    for h in held.values():
        exposure += h.invested
    for mint in traded:
        if len(orders) >= cap_orders:
            break
        curve = state.curves.get(mint)
        if curve is None or curve.complete:
            continue
        if mint in pending_by_mint or mint in probes:
            continue
        t = tapes[mint]
        res = curve_reserves(mint)
        if res is None:
            continue
        vt, vq, rq_lamports = res
        rq_sol = rq_lamports / LAM
        price = vq / vt if vt > 0 else 0.0
        h = held.get(mint)
        if h is None:
            if slots_left <= 0 or len(held) >= MAX_MAIN:
                continue
            if t.entries >= MAX_ENTRIES or now - t.last_exit < COOLDOWN:
                continue
            if not entry_signal(t, now, rq_sol):
                continue
            want = FIRST_SOL
        else:
            if h.exiting or h.invested >= int(MAX_STAKE_SOL * LAM):
                continue
            if state.positions.get(mint) is None:
                continue
            if price < h.last_add_price * (1 + ADD_STEP):
                continue
            pos = state.positions[mint]
            value = value_lamports(int(pos.token_amount), vt, vq, tx)
            if value < int(h.cost * (1 + ADD_IF_UP)):
                continue
            if net_flow(t, now, WINDOW) < ADD_NET_SOL:
                continue
            if rq_sol > MAX_RQ_SOL:
                continue
            want = ADD_SOL
        cap_sol = state.max_buy_lamports(mint) / LAM
        amount = min(cap_sol, want)
        if h is not None:
            amount = min(amount, (MAX_STAKE_SOL * LAM - h.invested) / LAM)
        amount = min(amount, (MAX_EXPOSURE_SOL * LAM - exposure) / LAM)
        if amount > (free - tx) / LAM:
            amount = (free - tx) / LAM
        if amount < MIN_BUY_SOL:
            continue
        lamports = int(amount * LAM)
        if push({"side": "buy", "mint": mint, "quote_lamports": lamports,
                 "max_slippage_bps": BUY_SLIP_BPS}):
            free -= lamports + tx
            exposure += lamports
            if h is None:
                held[mint] = Held(now, 0, price)
                t.entries += 1
                slots_left -= 1
            else:
                h.last_add_price = price

    # --- lottery entries: one small ticket per coin crossing 18 SOL ---------
    for mint in traded:
        if len(orders) >= cap_orders:
            break
        if (mint in held or mint in lottery or mint in probes
                or mint in pending_by_mint or mint in lottery_tried):
            continue
        if len(lottery) >= LOTTERY_MAX_OPEN or slots_left <= 0:
            break
        curve = state.curves.get(mint)
        if curve is None or curve.complete:
            continue
        res = curve_reserves(mint)
        if res is None:
            continue
        vt, vq, rq_lamports = res
        rq_sol = rq_lamports / LAM
        if rq_sol < LOTTERY_RQ_SOL or rq_sol > LOTTERY_MAX_RQ_SOL:
            continue
        t = tapes[mint]
        if len(t.trades) < 3:
            continue
        # Still climbing: price now at least its price LOTTERY_LOOKBACK ago.
        price_now = None
        price_then = None
        for (slot, _b, _s, _u, pr) in reversed(t.trades):
            if price_now is None:
                price_now = pr
            if slot <= now - LOTTERY_LOOKBACK:
                price_then = pr
                break
        if price_now is None:
            continue
        if price_then is None:
            price_then = t.trades[0][4]
        if price_now < price_then:
            continue
        cap_sol = state.max_buy_lamports(mint) / LAM
        amount = min(cap_sol, LOTTERY_SOL)
        if amount > (free - tx) / LAM:
            amount = (free - tx) / LAM
        if amount < MIN_BUY_SOL:
            continue
        lamports = int(amount * LAM)
        if push({"side": "buy", "mint": mint, "quote_lamports": lamports,
                 "max_slippage_bps": BUY_SLIP_BPS}):
            lottery[mint] = {"opened": now, "cost": 0, "peak": 0}
            lottery_tried.add(mint)
            free -= lamports + tx
            slots_left -= 1

    # --- guardrail pacing: open a probe when coins/fills lag the pace --------
    if (len(probes) < MAX_PROBES and slots_left > 0
            and first_time is not None and last_time is not None):
        pace = min(1.0, (last_time - first_time) / PACE_SECS)
        need_coins = len(my_coins) < int(TARGET_COINS * pace) + 1
        need_fills = my_fills < int(TARGET_FILLS * pace) + 1
        if need_coins or need_fills:
            min_rq = PROBE_SOL * 10000 / caps["max_order_bps_of_real_reserve"]
            for mint in traded:
                if len(orders) >= cap_orders or len(probes) >= MAX_PROBES:
                    break
                if (mint in held or mint in probes or mint in pending_by_mint
                        or mint in state.positions):
                    continue
                if need_coins and not need_fills and mint in my_coins:
                    continue
                curve = state.curves.get(mint)
                if curve is None or curve.complete:
                    continue
                res = curve_reserves(mint)
                if res is None:
                    continue
                if res[2] / LAM < min_rq * 1.5:
                    continue
                t = tapes[mint]
                if len(t.trades) < 3:
                    continue
                # Probe only into an uptrend: price now above its 60-slot-ago
                # price, so the probe is not catching a falling knife.
                price_now = None
                price_then = None
                for (slot, _b, _s, _u, pr) in reversed(t.trades):
                    if price_now is None:
                        price_now = pr
                    if slot <= now - 60:
                        price_then = pr
                        break
                if price_now is None or price_then is None:
                    continue
                if price_now < price_then * (1 + PROBE_MIN_UP):
                    continue
                if free < int(PROBE_SOL * LAM) + 2 * tx:
                    break
                if push({"side": "buy", "mint": mint,
                         "quote_lamports": int(PROBE_SOL * LAM),
                         "max_slippage_bps": BUY_SLIP_BPS}):
                    probes[mint] = {"opened": now, "cost": 0}
                    free -= int(PROBE_SOL * LAM) + tx
    return orders


if __name__ == "__main__":
    makefun_bot.run(on_batch)
