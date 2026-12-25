"""Selective momentum paper trader for the pump.fun bonding-curve replay.

Research on the published dev window showed broad momentum, dip-buying and
launch-sniping all lose heavily after the 1.25%-per-side curve fee, while a
small number of selective entries keeps drawdown tiny and can finish above
cash. This bot therefore trades rarely:

- A coin must be at least 150 slots old, hold 10-85 SOL of real reserve, and
  show accelerating net inflow over the last 40 slots (net >= 1.5 SOL, at
  least 6 distinct buyers, sells at most 35% of buys, price up 5-80% over
  the window and within 5% of its window high, newer-half inflow at least
  the older half's, and price at least 60% of its all-time peak).
- Each entry is 0.04 SOL (capped by the 1%-of-real-reserve order cap), at
  most 28 main entries in the whole window, never adding to a position.
- Exits are mechanical, valued at net liquidation into the curve: take
  profit at +10% over cost, a 10% trailing stop once value reached +6%, a
  hard stop at -12%, or a 700-slot time exit when not up at least 2%.
- Guardrail probes keep the run compliant (a round trip of at least
  0.01 SOL on at least 20 coins): if counted coins lag a pace toward 24
  over the 24-hour window, the bot buys 0.011 SOL of a liquid touched coin
  and holds it under the same exit rules.

Deterministic: no clock, no randomness, no I/O beyond the protocol shim;
iteration is over insertion-ordered dicts fed by the batch stream.
"""

import os
import sys
from collections import deque

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import makefun_bot  # noqa: E402

LAMPORTS = 1_000_000_000
CURVE_FEE = 0.0125

WINDOW = 40
MIN_AGE = 150
MIN_RQ_SOL = 10.0
MAX_RQ_SOL = 85.0
MIN_TRADES = 6
MIN_NET_SOL = 1.5
MIN_BUYERS = 6
MAX_SELL_RATIO = 0.35
MIN_UP = 0.05
MAX_UP = 0.80
NEAR_HIGH = 0.95
MIN_VS_PEAK = 0.60
STAKE_LAMPORTS = 40_000_000
MIN_BUY_LAMPORTS = 10_000_000
BUY_SLIPPAGE_BPS = 2000
SELL_SLIPPAGE_BPS = 10_000
TAKE_PROFIT = 0.10
TRAIL_ARM = 0.06
TRAIL = 0.10
STOP_LOSS = 0.12
MAX_HOLD_SLOTS = 700
HOLD_IF_UP = 0.02
COOLDOWN_SLOTS = 2000
MAX_MAIN_ENTRIES = 28
PROBE_LAMPORTS = 11_000_000
PROBE_TARGET = 24
PROBE_PACE = 1.1
WINDOW_SECONDS = 86_400
KEEP_SLOTS = 3000


class Tape:
    """Rolling per-coin trade tape and entry bookkeeping."""

    __slots__ = ("created", "creator", "trades", "peak_price", "cool_until")

    def __init__(self):
        self.created = None
        self.creator = None
        self.trades = deque()
        self.peak_price = 0.0
        self.cool_until = -1


tapes = {}
# mint -> {"entry_slot", "peak_value", "probe", "selling"}
held = {}
counted_mints = set()
main_entries = 0
first_timestamp = None
last_timestamp = None


def tape_of(mint):
    tape = tapes.get(mint)
    if tape is None:
        tape = Tape()
        tapes[mint] = tape
    return tape


def liquidation_lamports(curve, tokens):
    """Net lamports from selling all tokens into the curve at its reserves."""
    if tokens <= 0 or curve.virtual_token_reserves <= 0:
        return 0.0
    gross = curve.virtual_quote_reserves * tokens / (
        curve.virtual_token_reserves + tokens
    )
    return gross * (1.0 - CURVE_FEE)


def entry_signal(tape, curve, slot):
    """True when the coin's recent tape shows selective momentum."""
    if tape.created is None or slot - tape.created < MIN_AGE:
        return False
    rq_sol = curve.real_quote_reserves / LAMPORTS
    if rq_sol < MIN_RQ_SOL or rq_sol > MAX_RQ_SOL:
        return False
    window = [t for t in tape.trades if t[0] > slot - WINDOW]
    if len(window) < MIN_TRADES:
        return False
    buy_sol = sum(t[2] for t in window if t[1])
    sell_sol = sum(t[2] for t in window if not t[1])
    if buy_sol - sell_sol < MIN_NET_SOL:
        return False
    if buy_sol > 0 and sell_sol / buy_sol > MAX_SELL_RATIO:
        return False
    buyers = {t[3] for t in window if t[1]}
    if len(buyers) < MIN_BUYERS:
        return False
    start_price = window[0][4]
    price = window[-1][4]
    if start_price <= 0 or price <= 0:
        return False
    up = price / start_price - 1.0
    if up < MIN_UP or up > MAX_UP:
        return False
    high = max(t[4] for t in window)
    if price < high * NEAR_HIGH:
        return False
    mid = slot - WINDOW / 2
    net_old = sum(t[2] if t[1] else -t[2] for t in window if t[0] <= mid)
    net_new = sum(t[2] if t[1] else -t[2] for t in window if t[0] > mid)
    if net_new < max(net_old, 0.0):
        return False
    if tape.peak_price > 0 and price < tape.peak_price * MIN_VS_PEAK:
        return False
    return True


def on_batch(state, batch):
    global main_entries, first_timestamp, last_timestamp
    slot = batch["slot"]
    caps = state.hello["caps"]
    tx_fee = state.tx_fee_lamports()
    free = state.free_cash_lamports()

    for fill in batch["fills"]:
        mint = fill["mint"]
        if fill["side"] == "buy" and fill["status"] == "filled":
            if int(fill["quote_lamports"]) >= MIN_BUY_LAMPORTS:
                counted_mints.add(mint)
        if fill["side"] == "sell":
            meta = held.get(mint)
            if meta is not None:
                meta["selling"] = False
                if mint not in state.positions:
                    del held[mint]
                    tape_of(mint).cool_until = slot + COOLDOWN_SLOTS

    touched = []
    for event in batch["events"]:
        mint = event["mint"]
        tape = tape_of(mint)
        stamp = event.get("timestamp")
        if stamp is not None:
            stamp = int(stamp)
            if first_timestamp is None:
                first_timestamp = stamp
            last_timestamp = stamp
        if event["event"] == "CreateEvent":
            tape.created = slot
            tape.creator = event.get("creator")
        elif event["event"] == "TradeEvent":
            vt = int(event["virtual_token_reserves"])
            vq = int(event["virtual_quote_reserves"])
            price = vq / vt if vt > 0 else 0.0
            tape.trades.append(
                (slot, bool(event["is_buy"]),
                 int(event["sol_amount"]) / LAMPORTS, event["user"], price)
            )
            while tape.trades and tape.trades[0][0] < slot - KEEP_SLOTS:
                tape.trades.popleft()
            if price > tape.peak_price:
                tape.peak_price = price
        if mint not in touched:
            touched.append(mint)

    orders = []
    pending_mints = {p.order["mint"] for p in state.pending.values()}

    # Exits first: mechanical, on net liquidation value versus cost.
    for mint in list(state.positions.keys()):
        holding = state.positions[mint]
        curve = state.curves.get(mint)
        meta = held.get(mint)
        if curve is None or curve.complete or meta is None:
            continue
        if meta["selling"] or mint in pending_mints:
            continue
        value = liquidation_lamports(curve, holding.token_amount)
        if value > meta["peak_value"]:
            meta["peak_value"] = value
        cost = holding.cost_lamports
        held_slots = slot - meta["entry_slot"]
        exit_now = (
            value >= cost * (1.0 + TAKE_PROFIT)
            or (
                meta["peak_value"] >= cost * (1.0 + TRAIL_ARM)
                and value <= meta["peak_value"] * (1.0 - TRAIL)
            )
            or value <= cost * (1.0 - STOP_LOSS)
            or (
                held_slots >= MAX_HOLD_SLOTS
                and value < cost * (1.0 + HOLD_IF_UP)
            )
        )
        if exit_now and len(orders) < caps["max_orders_per_batch"]:
            orders.append(
                {"side": "sell", "mint": mint,
                 "token_amount": holding.token_amount,
                 "max_slippage_bps": SELL_SLIPPAGE_BPS}
            )
            meta["selling"] = True
            pending_mints.add(mint)

    open_count = state.committed_position_count()

    # Selective main entries, capped for the whole window.
    if main_entries < MAX_MAIN_ENTRIES:
        for mint in touched:
            if len(orders) >= caps["max_orders_per_batch"]:
                break
            if open_count >= caps["max_open_positions"]:
                break
            if main_entries >= MAX_MAIN_ENTRIES:
                break
            if mint in state.positions or mint in pending_mints or mint in held:
                continue
            tape = tape_of(mint)
            if slot < tape.cool_until:
                continue
            curve = state.curves.get(mint)
            if curve is None or curve.complete:
                continue
            if not entry_signal(tape, curve, slot):
                continue
            amount = min(STAKE_LAMPORTS, state.max_buy_lamports(mint))
            if amount < MIN_BUY_LAMPORTS or free < amount + tx_fee:
                continue
            orders.append(
                {"side": "buy", "mint": mint, "quote_lamports": amount,
                 "max_slippage_bps": BUY_SLIPPAGE_BPS}
            )
            held[mint] = {"entry_slot": slot, "peak_value": float(amount),
                          "probe": False, "selling": False}
            pending_mints.add(mint)
            free -= amount + tx_fee
            open_count += 1
            main_entries += 1

    # Guardrail probes: pace counted coins toward the target.
    if (
        first_timestamp is not None
        and last_timestamp is not None
        and open_count < caps["max_open_positions"]
        and len(orders) < caps["max_orders_per_batch"]
    ):
        elapsed = (last_timestamp - first_timestamp) / WINDOW_SECONDS
        want = PROBE_TARGET * min(1.0, elapsed * PROBE_PACE)
        if len(counted_mints) < want:
            for mint in touched:
                if mint in state.positions or mint in pending_mints:
                    continue
                if mint in held or mint in counted_mints:
                    continue
                tape = tape_of(mint)
                if tape.created is None or slot - tape.created < 50:
                    continue
                curve = state.curves.get(mint)
                if curve is None or curve.complete:
                    continue
                if curve.real_quote_reserves < 2 * LAMPORTS:
                    continue
                if free < PROBE_LAMPORTS + tx_fee:
                    break
                if state.max_buy_lamports(mint) < PROBE_LAMPORTS:
                    continue
                orders.append(
                    {"side": "buy", "mint": mint,
                     "quote_lamports": PROBE_LAMPORTS,
                     "max_slippage_bps": BUY_SLIPPAGE_BPS}
                )
                held[mint] = {"entry_slot": slot,
                              "peak_value": float(PROBE_LAMPORTS),
                              "probe": True, "selling": False}
                pending_mints.add(mint)
                break

    return orders


if __name__ == "__main__":
    makefun_bot.run(on_batch)
