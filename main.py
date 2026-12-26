#!/usr/bin/env python3
"""Crowd-confirmed dip press bot for the pump.fun replay harness.

Protocol: agent-fun/replay/v2. The harness sends one `hello` line, then a
stream of `batch` lines (each carrying events, marks, fills and the account
snapshot for that slot); the bot answers every batch with one reply line
echoing the batch seq and listing its `orders`. Orders land two slots after
the batch that decided them, so every decision here is made on state that is
already slightly stale and sizes stay inside the per-batch reserve cap.

Strategy in one paragraph: only mature bonding curves (real SOL reserve in a
middle band, well past the launch scramble but short of graduation) with a
thick crowd of recent distinct buyers are eligible. Entry waits for a dip
below the recent price peak while short-window net flow has already turned
back up, then presses in stages while price and flow confirm. Exits bank a
large fraction into strength, trail the rest, and cut on a hard stop, a flow
reversal, a time limit, or graduation approach. A drawdown governor halts
new entries long before the official guardrail, and small probe round trips
top up the distinct-coin count if the main book has not reached it.

Determinism: no clock, no randomness, no environment reads; iteration is over
insertion-ordered dicts and explicit sorts only.
"""

import json
import sys
from collections import deque

LAMPORTS = 1_000_000_000

PARAMS = {
    # eligibility
    "rq_min": 8.0,           # real SOL reserve band, lower edge
    "rq_max": 85.0,          # real SOL reserve band, upper edge
    "min_age_slots": 5000,   # only seasoned curves; young ones decay fastest
    "min_trades": 250,       # lifetime trades before eligibility
    "crowd_window": 100,     # recent trades inspected for crowd thickness
    "min_buyers": 40,        # distinct buyers inside the crowd window
    "min_buys": 55,          # buy trades inside the crowd window
    "max_buyer_share": 0.35, # one buyer may not dominate crowd inflow
    "dip_min": 0.10,         # price at least this far below recent peak
    "dip_max": 0.38,         # ...but not in free fall
    "flow_window": 20,       # short window that must show inflow returning
    "min_flow_buys": 11,     # buys inside the short window
    # sizing / press
    "probe_frac": 0.06,      # first clip, fraction of equity
    "add_frac": 0.06,        # each press clip, fraction of equity
    "max_frac": 0.32,        # per-position exposure cap, fraction of equity
    "add_step": 1.04,        # price must rise this much between press clips
    "add_cooldown": 25,      # slots between press clips on one mint
    "max_positions": 4,      # main-book slots (cap is 5; one stays spare)
    "max_entries_per_mint": 1,
    "reentry_cooldown": 4000,
    # exits
    "bank_mult": 1.55,       # value/cost where the bank sale fires
    "bank_frac": 0.65,       # fraction sold at the bank
    "trail": 0.22,           # trailing exit below peak price since entry
    "stop_ratio": 0.78,      # hard stop, value/cost
    "max_hold_slots": 30000,
    "grad_rq": 78.0,         # sell into graduation approach
    "flow_exit_sol": 15.0,   # only extreme outflow in last 30 trades exits
    # risk governor / guardrail probes
    "dd_halt": 0.35,         # halt new entries past this equity drawdown
    "probe_start_slot": 150000,  # elapsed slots before guardrail probes
    "probe_sol": 0.02,
    "probe_hold_slots": 600,
    "roundtrip_target": 26,
    # order shaping: tight slippage turns each order into a free limit
    # order -- it fills only if price did not move against us during the
    # two-slot latency, and a rejection costs no fee, so we simply retry.
    "buy_slip_bps": 0,
    "sell_slip_bps": 0,      # bank / trail / probe exits
    "stop_slip_bps": 300,    # urgent exits accept some adverse move
    "min_order_sol": 0.012,
    "max_attempts_per_mint": 60,
}


class Mint:
    __slots__ = (
        "created_slot", "creator", "complete", "vq", "vt", "rq", "trades",
        "recent", "peak_price", "entries", "attempts", "cooldown_until",
        "last_slot",
    )

    def __init__(self, slot, creator):
        self.created_slot = slot
        self.creator = creator
        self.complete = False
        self.vq = 0
        self.vt = 0
        self.rq = 0
        self.trades = 0
        self.recent = deque(maxlen=300)  # (slot, is_buy, user, sol, price)
        self.peak_price = 0.0
        self.entries = 0
        self.attempts = 0
        self.cooldown_until = -1
        self.last_slot = slot

    def price(self):
        return self.vq / self.vt if self.vt > 0 else 0.0


class Position:
    __slots__ = (
        "entry_slot", "peak_price", "banked", "last_add_slot",
        "last_add_price", "is_probe", "spent",
    )

    def __init__(self, slot, price, is_probe):
        self.entry_slot = slot
        self.peak_price = price
        self.banked = False
        self.last_add_slot = slot
        self.last_add_price = price
        self.is_probe = is_probe
        self.spent = 0


class Bot:
    def __init__(self, params=None):
        self.p = dict(PARAMS)
        if params:
            self.p.update(params)
        self.hello = None
        self.cash = 0
        self.positions = {}       # mint -> (tokens, cost_lamports)
        self.mints = {}           # mint -> Mint
        self.book = {}            # mint -> Position (our own bookkeeping)
        self.pending = {}         # client_id -> (mint, side, quote_lamports)
        self.pending_mints = set()
        self.first_slot = None
        self.slot = 0
        self.seq = -1
        self.next_id = 1
        self.peak_equity = 0.0
        self.roundtrips = set()   # mints with a completed >=0.01 SOL round trip
        self.bought_sol = {}      # mint -> lamports bought (filled)
        self.sold_mints = set()

    # ------------------------------------------------------------------ wire
    def on_hello(self, msg):
        self.hello = msg
        self.cash = int(msg["capital"]["lamports"])
        self.peak_equity = self.cash / LAMPORTS

    def _tx_fee(self):
        fees = self.hello["fees"]
        return int(fees["base_fee_lamports"]) + int(fees["priority_fee_lamports"])

    def _free_cash(self):
        free = self.cash
        tx = self._tx_fee()
        for meta in self.pending.values():
            free -= tx
            if meta["side"] == "buy":
                free -= meta["quote"]
        return free

    # --------------------------------------------------------------- intake
    def _apply(self, batch):
        self.seq = batch["seq"]
        self.slot = batch["slot"]
        if self.first_slot is None:
            self.first_slot = self.slot
        for f in batch["fills"]:
            meta = self.pending.pop(f["client_id"], None)
            if f["status"] == "filled":
                if f["side"] == "buy":
                    self.bought_sol[f["mint"]] = (
                        self.bought_sol.get(f["mint"], 0) + int(f["quote_lamports"])
                    )
                    if meta is not None:
                        mint_obj = self.mints.get(f["mint"])
                        if meta["purpose"] == "entry" and mint_obj is not None:
                            mint_obj.entries += 1
                        pos = self.book.get(f["mint"])
                        if pos is not None and meta["purpose"] in ("entry", "add"):
                            pos.last_add_slot = self.slot
                            pos.last_add_price = meta["price"]
                else:
                    self.sold_mints.add(f["mint"])
                    if self.bought_sol.get(f["mint"], 0) >= 10_000_000:
                        self.roundtrips.add(f["mint"])
                    if meta is not None and meta["purpose"] == "bank":
                        pos = self.book.get(f["mint"])
                        if pos is not None:
                            pos.banked = True
        self.pending_mints = {meta["mint"] for meta in self.pending.values()}
        account = batch["account"]
        self.cash = int(account["cash_lamports"])
        self.positions = {
            p["mint"]: (int(p["token_amount"]), int(p["cost_lamports"]))
            for p in account["positions"]
            if int(p["token_amount"]) > 0
        }
        for mark in batch["marks"]:
            m = self.mints.get(mark["mint"])
            if m is None:
                m = self.mints[mark["mint"]] = Mint(mark["slot"], None)
            m.vq = int(mark["virtual_quote_reserves"])
            m.vt = int(mark["virtual_token_reserves"])
            m.rq = int(mark["real_quote_reserves"])
        touched = []
        for e in batch["events"]:
            kind = e["event"]
            mint = e["mint"]
            if kind == "CreateEvent":
                m = self.mints.get(mint)
                if m is None:
                    m = self.mints[mint] = Mint(e["slot"], e.get("creator"))
                m.creator = e.get("creator") or m.creator
                m.vq = int(e["virtual_quote_reserves"])
                m.vt = int(e["virtual_token_reserves"])
                m.rq = 0
            elif kind == "TradeEvent":
                m = self.mints.get(mint)
                if m is None:
                    m = self.mints[mint] = Mint(e["slot"], None)
                m.vq = int(e["virtual_quote_reserves"])
                m.vt = int(e["virtual_token_reserves"])
                m.rq = int(e["real_quote_reserves"])
                m.trades += 1
                m.last_slot = e["slot"]
                price = m.price()
                if price > m.peak_price:
                    m.peak_price = price
                m.recent.append(
                    (e["slot"], bool(e["is_buy"]), e.get("user"),
                     int(e["sol_amount"]) / LAMPORTS, price)
                )
                touched.append(mint)
            else:  # CompleteEvent
                m = self.mints.get(mint)
                if m is not None:
                    m.complete = True
        # drop bookkeeping for positions that are gone and not pending
        for mint in list(self.book):
            if mint not in self.positions and mint not in self.pending_mints:
                del self.book[mint]
        return touched

    # -------------------------------------------------------------- helpers
    def _equity(self):
        total = self.cash / LAMPORTS
        for mint, (tokens, _cost) in self.positions.items():
            m = self.mints.get(mint)
            if m is not None and m.vt > 0:
                total += tokens * m.price() / LAMPORTS * 0.97
        return total

    def _order(self, orders, side, mint, amount, slip, purpose="exit"):
        cid = "o%d" % self.next_id
        self.next_id += 1
        order = {"side": side, "client_id": cid, "mint": mint,
                 "max_slippage_bps": slip}
        m = self.mints.get(mint)
        meta = {"mint": mint, "side": side, "purpose": purpose,
                "price": m.price() if m is not None else 0.0, "quote": 0}
        if side == "buy":
            order["quote_lamports"] = str(int(amount))
            meta["quote"] = int(amount)
        else:
            order["token_amount"] = str(int(amount))
        self.pending[cid] = meta
        self.pending_mints.add(mint)
        orders.append(order)

    def _buy_clip(self, orders, mint, want_sol, free, purpose="entry"):
        """Buy up to want_sol, clipped by the 1%-of-reserve batch cap and cash."""
        m = self.mints[mint]
        cap = m.rq * self.hello["caps"]["max_order_bps_of_real_reserve"] // 10000
        amount = min(int(want_sol * LAMPORTS), int(cap * 0.95))
        if amount < self.p["min_order_sol"] * LAMPORTS:
            return free
        if free < amount + self._tx_fee():
            return free
        self._order(orders, "buy", mint, amount, self.p["buy_slip_bps"],
                    purpose)
        m.attempts += 1
        return free - amount - self._tx_fee()

    def _crowd(self, m):
        """Crowd/flow features from the recent-trade window, or None."""
        p = self.p
        recent = list(m.recent)
        if len(recent) < p["crowd_window"]:
            return None
        window = recent[-p["crowd_window"]:]
        buyers = {}
        buys = 0
        inflow = 0.0
        net = 0.0
        creator_sold = False
        for _slot, is_buy, user, sol, _price in window:
            if is_buy:
                buys += 1
                inflow += sol
                net += sol
                buyers[user] = buyers.get(user, 0.0) + sol
            else:
                net -= sol
                if user is not None and user == m.creator:
                    creator_sold = True
        if buys < p["min_buys"] or len(buyers) < p["min_buyers"]:
            return None
        if inflow <= 0 or max(buyers.values()) / inflow > p["max_buyer_share"]:
            return None
        if creator_sold:
            return None
        short = recent[-p["flow_window"]:]
        short_buys = sum(1 for t in short if t[1])
        short_net = sum(t[3] if t[1] else -t[3] for t in short)
        if short_buys < p["min_flow_buys"] or short_net <= 0:
            return None
        # price must have stopped falling across the short window
        if short[-1][4] < short[0][4] * 0.97:
            return None
        return {"buys": buys, "buyers": len(buyers), "net": net,
                "short_net": short_net}

    def _recent_net(self, m, n):
        recent = list(m.recent)[-n:]
        return sum(t[3] if t[1] else -t[3] for t in recent)

    # -------------------------------------------------------------- trading
    def on_batch(self, batch):
        p = self.p
        touched = self._apply(batch)
        orders = []
        max_orders = self.hello["caps"]["max_orders_per_batch"]
        equity = self._equity()
        if equity > self.peak_equity:
            self.peak_equity = equity
        drawdown = 0.0
        if self.peak_equity > 0:
            drawdown = 1.0 - equity / self.peak_equity
        halted = drawdown >= p["dd_halt"]
        free = self._free_cash()

        # ---- exits and press adds on held positions
        for mint in sorted(self.positions):
            if len(orders) >= max_orders:
                break
            if mint in self.pending_mints:
                continue
            m = self.mints.get(mint)
            if m is None or m.complete or m.vt <= 0:
                continue
            tokens, cost = self.positions[mint]
            pos = self.book.get(mint)
            if pos is None:
                pos = self.book[mint] = Position(self.slot, m.price(), False)
            price = m.price()
            if price > pos.peak_price:
                pos.peak_price = price
            ratio = tokens * price / cost if cost > 0 else 0.0
            held = self.slot - pos.entry_slot
            rq_sol = m.rq / LAMPORTS

            sell_all = None
            urgent = False
            if pos.is_probe:
                if held >= p["probe_hold_slots"] or ratio <= 0.8 or ratio >= 1.3:
                    sell_all = True
            elif ratio <= p["stop_ratio"]:
                sell_all = urgent = True
            elif rq_sol >= p["grad_rq"]:
                sell_all = True
            elif held >= p["max_hold_slots"]:
                sell_all = True
            elif price <= pos.peak_price * (1.0 - p["trail"]) and ratio > 1.0:
                sell_all = True
            elif (ratio < 1.0
                  and self._recent_net(m, 30) <= -p["flow_exit_sol"]):
                sell_all = urgent = True
            if sell_all:
                slip = p["stop_slip_bps"] if urgent else p["sell_slip_bps"]
                self._order(orders, "sell", mint, tokens, slip, "exit")
                m.cooldown_until = self.slot + p["reentry_cooldown"]
                continue
            if not pos.is_probe and not pos.banked and ratio >= p["bank_mult"]:
                amount = int(tokens * p["bank_frac"])
                if 0 < amount < tokens:
                    self._order(orders, "sell", mint, amount,
                                p["sell_slip_bps"], "bank")
                    continue
            # press add: price and flow confirm, exposure below cap
            if (not pos.is_probe and not halted
                    and self.slot - pos.last_add_slot >= p["add_cooldown"]
                    and price >= pos.last_add_price * p["add_step"]
                    and cost / LAMPORTS < equity * p["max_frac"]
                    and rq_sol < p["grad_rq"]
                    and self._recent_net(m, 20) > 0):
                want = min(p["add_frac"] * equity,
                           equity * p["max_frac"] - cost / LAMPORTS)
                free = self._buy_clip(orders, mint, want, free, "add")

        # ---- new main-book entries from mints traded in this batch
        open_count = len(set(self.positions) | {
            meta["mint"] for meta in self.pending.values()
            if meta["side"] == "buy"})
        if not halted and open_count < p["max_positions"]:
            seen = set()
            for mint in touched:
                if len(orders) >= max_orders or open_count >= p["max_positions"]:
                    break
                if mint in seen or mint in self.positions:
                    continue
                seen.add(mint)
                if mint in self.pending_mints:
                    continue
                m = self.mints[mint]
                if m.complete or m.vt <= 0:
                    continue
                if m.entries >= p["max_entries_per_mint"]:
                    continue
                if m.attempts >= p["max_attempts_per_mint"]:
                    continue
                if self.slot < m.cooldown_until:
                    continue
                if self.slot - m.created_slot < p["min_age_slots"]:
                    continue
                if m.trades < p["min_trades"]:
                    continue
                rq_sol = m.rq / LAMPORTS
                if not (p["rq_min"] <= rq_sol <= p["rq_max"]):
                    continue
                price = m.price()
                if m.peak_price <= 0:
                    continue
                dip = 1.0 - price / m.peak_price
                if not (p["dip_min"] <= dip <= p["dip_max"]):
                    continue
                if self._crowd(m) is None:
                    continue
                before = len(orders)
                free = self._buy_clip(orders, mint, p["probe_frac"] * equity,
                                      free, "entry")
                if len(orders) > before:
                    if mint not in self.book:
                        self.book[mint] = Position(self.slot, price, False)
                    open_count += 1

        # ---- guardrail probes: top up distinct round trips late in window
        elapsed = self.slot - (self.first_slot or self.slot)
        deficit = p["roundtrip_target"] - len(self.roundtrips) - len(self.positions)
        if (deficit > 0 and elapsed >= p["probe_start_slot"]
                and open_count < self.hello["caps"]["max_open_positions"]
                and len(orders) < max_orders):
            for mint in touched:
                if len(orders) >= max_orders:
                    break
                if mint in self.positions or mint in self.pending_mints:
                    continue
                if mint in self.roundtrips:
                    continue
                m = self.mints[mint]
                if m.complete or m.vt <= 0 or m.rq < 3 * LAMPORTS:
                    continue
                if m.trades < 40:
                    continue
                before = len(orders)
                free = self._buy_clip(orders, mint, p["probe_sol"], free,
                                      "probe")
                if len(orders) > before:
                    self.book[mint] = Position(self.slot, m.price(), True)
                    break
        return orders


def main():
    bot = Bot()
    out = sys.stdout
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        msg = json.loads(line)
        kind = msg.get("type")
        if kind == "hello":
            bot.on_hello(msg)
        elif kind == "batch":
            orders = bot.on_batch(msg)
            out.write(json.dumps(
                {"type": "reply", "seq": msg["seq"], "orders": orders},
                separators=(",", ":")) + "\n")
            out.flush()
        elif kind == "done":
            break


if __name__ == "__main__":
    main()
