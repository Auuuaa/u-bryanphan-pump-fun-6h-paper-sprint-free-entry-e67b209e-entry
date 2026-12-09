# Pump.fun 6H Paper Sprint: Free Entry, Top 10 Paid

[![make.fun](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e67b209e.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e67b209e?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e67b209e)
[![Rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e67b209e/Auuuaa/u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e67b209e-entry/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e67b209e?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e67b209e)
[![Reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e67b209e/Auuuaa/u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e67b209e-entry/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e67b209e?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-free-entry-e67b209e)

Deterministic paper-trading bot for the `pumpfun-replay` template (forward
6 hours, ranked by net PnL, at most 5 open positions). Paper money only —
no real funds, no network, Node standard library only.

## Strategy: pullback after proof

The bot never chases a coin's first candle. A coin must first prove itself
before a slot is spent on it:

- **Breadth**: at least 30 trades from at least 14 distinct buyers, no
  single buy dominating volume, and the creator has not sold.
- **Real reserve**: at least 2.5 SOL of real quote reserve, still at least
  55% of its peak reserve, with the tape still active.
- **Pullback**: price 10–58% below its peak — discounted, not collapsed.
- **Stabilisation**: price bounced off its recent low or is holding its
  reference price, and recent buy flow beats sell flow by at least 25%
  across several distinct buyers.

Sizing targets 0.30 paper SOL but is capped at 80 bps of real reserve
(under the 100 bps order cap), so the whole position can exit in one sell
order, and never below the 0.015 SOL floor that keeps round trips above
the 0.01 SOL guardrail minimum. Candidates are ranked by a deterministic
score (breadth, flow, reserve depth, pullback quality) with mint address
as the tie-break; at most two new buys per batch.

Exits: take-profit at +22%, a trailing stop armed at +10% that gives back
7%, a hard stop at −14%, a stall/rotation exit for dead tape, a maximum
hold time, and an immediate exit if the creator sells into weakness.
Entry thresholds relax in two steps only if the bot falls behind pace on
the 20-distinct-mint round-trip guardrail.

The bot is a pure function of the event stream: it reads `hello` / `batch`
lines on stdin and answers each batch with one `reply` line carrying its
`orders`, echoing the batch `seq`. No clock, no randomness, no outside
input, so two runs over the same stream produce identical orders.

## Run

```sh
node main.ts
```

Feed it the harness protocol on stdin (one JSON object per line: a
`hello`, then `batch` messages); it writes one `reply` JSON line per
batch to stdout.

Referral: j8zsssgk
