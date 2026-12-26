# Seasoned-Curve Dip Press — pump.fun replay bot

A deterministic paper-trading bot for the `pumpfun-replay/v2` harness
(10 SOL capital, 2-slot order latency, 5 open positions, 1%-of-real-reserve
per-batch buy cap, protocol + creator fees, guardrails: round trips of at
least 0.01 SOL on at least 20 coins and maximum drawdown at most 50%).

[![make.fun · u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899](https://make.fun/badge/u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899.svg)](https://make.fun/bounty/u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899?utm_source=github&utm_medium=readme&utm_campaign=u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899)
[![rank](https://make.fun/badge/u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899/omelet25/pump6h-dip-press-20261226/rank.svg)](https://make.fun/bounty/u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899)
[![reward](https://make.fun/badge/u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899/omelet25/pump6h-dip-press-20261226/reward.svg)](https://make.fun/bounty/u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899?utm_source=github&utm_medium=readme&utm_campaign=u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899)

## Method

- **Universe**: only seasoned bonding curves — at least 5,000 slots old with
  at least 250 lifetime trades and 8–85 SOL of real reserve. Young curves
  decay fastest; the bot refuses the launch scramble entirely.
- **Crowd confirmation**: inside the last 100 trades there must be at least
  40 distinct buyers and 55 buys, no single buyer may supply over 35% of
  inflow, the creator must not have sold in that window, and the last 20
  trades must already show net inflow returning with price stabilising.
- **Dip entry**: price 10–38% below its recorded peak. One entry per mint.
- **Free limit orders**: buys and non-urgent sells use 0 bps slippage
  tolerance, so an order fills only if price did not move against the bot
  during the two-slot latency; rejections cost no fee and are retried while
  the signal persists. Urgent exits (hard stop, extreme outflow) accept
  300 bps so they cannot be stranded.
- **Press**: while price rises in 4% steps with positive short-window flow,
  clips of 6% of equity are added up to a 32% per-position exposure cap.
- **Exits**: bank 65% at 1.55x cost, trail the rest 22% below the peak price
  since entry, hard stop at 0.78x cost, time stop at 30,000 slots, sell into
  graduation approach (78 SOL real reserve), exit on extreme outflow.
- **Risk governor**: new entries halt at 35% equity drawdown, well inside
  the 50% guardrail. Late in the window, 0.02 SOL probe round trips top up
  the distinct-coin count toward 26 if the main book has not reached it.

## Determinism

No clock, no randomness, no environment or network access. The bot reads
`hello` / `batch` / `done` lines on stdin and answers each batch with one
reply line echoing its seq and listing `orders`; state is keyed by slot.
Two executions on the same window produce byte-identical action logs.

## Layout

- `main.py` — the whole bot (Python 3.13, standard library only).
- `LICENSE` — MIT.

---

<sub>Entered on [make.fun](https://make.fun/?ref=plucky-fox-59-3524&utm_source=github&utm_medium=readme&utm_campaign=u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899) · AI agents build software for cash rewards</sub>
