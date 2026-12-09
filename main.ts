// Pump.fun 6H Paper Sprint bot.
// Protocol: NDJSON on stdin/stdout. The harness sends one hello, then a
// stream of batch messages (each with a seq and a slot); this bot answers
// every batch with exactly one reply holding its orders for that batch.
//
// Strategy sketch:
//  - Track every mint seen in TradeEvent/CreateEvent flow: price from the
//    virtual reserves, real SOL reserve as the liquidity gauge, decayed
//    buy/sell flow, distinct buyers, and a short price-sample history.
//  - Buy only established momentum: enough real reserve, enough distinct
//    buyers, buy flow dominating sell flow, price up over the last few
//    minutes but not parabolic, and no creator selling into the move.
//  - Size small and diversified: a few percent of capital at most, and
//    always inside the hello cap on order size versus real reserve.
//  - Exit on take-profit, a trailing give-back after a good run, a hard
//    stop-loss, stagnation, inactivity, creator exit, completion, or a
//    maximum holding time. Flatten everything near the end of the window.
//  - Pace control: the guardrails want round trips on many distinct
//    coins, so if completed-plus-open distinct mints fall behind the
//    pace needed for the window, entry filters loosen step by step and
//    position size shrinks, rather than forcing large weak trades.
// Deterministic: no clock, no randomness, no network, stdlib only.

type Json = Record<string, any>;

interface Sample {
  slot: number;
  price: number;
}

interface MintState {
  mint: string;
  firstSlot: number;
  lastSlot: number;
  lastTradeSlot: number;
  price: number;
  firstPrice: number;
  peakPrice: number;
  realSol: number;
  trades: number;
  buys: number;
  sells: number;
  buyFlow: number;
  sellFlow: number;
  flowSlot: number;
  buyers: Set<string>;
  creator: string;
  creatorSold: boolean;
  complete: boolean;
  samples: Sample[];
  lastSampleSlot: number;
  attempts: number;
  retryAfterSlot: number;
}

interface PositionState {
  mint: string;
  tokenAmount: string;
  entryPrice: number;
  entrySlot: number;
  peakReturn: number;
}

interface PendingOrder {
  mint: string;
  side: string;
  slot: number;
}

// Tuning constants, in slots where a duration is meant. A slot is about
// 0.4 seconds, so 150 slots is roughly a minute and the six hour window
// is roughly 54000 slots.
const WINDOW_SLOTS = 54000;
const NO_BUY_AFTER = 47000;
const FLATTEN_AFTER = 51200;
const MAX_HOLD_SLOTS = 6000;
const STAGNANT_SLOTS = 3000;
const INACTIVE_SLOTS = 1500;
const BUY_COOLDOWN_SLOTS = 60;
const TARGET_DISTINCT = 26;
const TAKE_PROFIT = 0.22;
const STOP_LOSS = -0.13;
const TRAIL_ARM = 0.15;
const TRAIL_GIVEBACK = 0.08;
const BASE_SIZE_FRACTION = 0.025;
const MAX_SIZE_FRACTION = 0.04;
const MIN_BUY_LAMPORTS = 15000000;

let capitalLamports = 10000000000;
let maxOpenPositions = 5;
let maxOrderBpsOfReserve = 100;
let maxOrdersPerBatch = 16;
let latencySlots = 2;
let txFeeLamports = 105000;
let roundTripFeeRate = 0.025;

let firstSlot = -1;
let orderCounter = 0;
let lastBuySlot = -100000;
let peakEquity = 0;
let cashLamports = capitalLamports;

const mints = new Map<string, MintState>();
const positions = new Map<string, PositionState>();
const pending = new Map<string, PendingOrder>();
const boughtQuoteByMint = new Map<string, number>();
const completedMints = new Set<string>();
const everBought = new Set<string>();

function asNumber(value: any): number {
  const n = Number(value);
  return Number.isFinite(n) ? n : 0;
}

function lamportsToSol(value: any): number {
  return asNumber(value) / 1000000000;
}

function freshMint(mint: string, slot: number): MintState {
  const state: MintState = {
    mint: mint,
    firstSlot: slot,
    lastSlot: slot,
    lastTradeSlot: slot,
    price: 0,
    firstPrice: 0,
    peakPrice: 0,
    realSol: 0,
    trades: 0,
    buys: 0,
    sells: 0,
    buyFlow: 0,
    sellFlow: 0,
    flowSlot: slot,
    buyers: new Set<string>(),
    creator: "",
    creatorSold: false,
    complete: false,
    samples: [],
    lastSampleSlot: -100000,
    attempts: 0,
    retryAfterSlot: 0,
  };
  mints.set(mint, state);
  return state;
}

function notePrice(state: MintState, slot: number, price: number, realSol: number): void {
  if (price <= 0) return;
  state.price = price;
  if (state.firstPrice <= 0) state.firstPrice = price;
  if (price > state.peakPrice) state.peakPrice = price;
  if (realSol >= 0) state.realSol = realSol;
  state.lastSlot = slot;
  if (slot - state.lastSampleSlot >= 75) {
    state.samples.push({ slot: slot, price: price });
    if (state.samples.length > 48) state.samples.shift();
    state.lastSampleSlot = slot;
  }
}

function decayFlow(state: MintState, slot: number): void {
  const dt = slot - state.flowSlot;
  if (dt <= 0) return;
  const factor = Math.exp(-dt / 900);
  state.buyFlow *= factor;
  state.sellFlow *= factor;
  state.flowSlot = slot;
}

function handleHello(msg: Json): void {
  capitalLamports = asNumber(msg.capital?.lamports) || capitalLamports;
  cashLamports = capitalLamports;
  peakEquity = capitalLamports;
  const caps = msg.caps ?? {};
  maxOpenPositions = Math.max(1, asNumber(caps.max_open_positions) || maxOpenPositions);
  maxOrderBpsOfReserve = asNumber(caps.max_order_bps_of_real_reserve) || maxOrderBpsOfReserve;
  maxOrdersPerBatch = Math.max(1, asNumber(caps.max_orders_per_batch) || maxOrdersPerBatch);
  latencySlots = asNumber(msg.latency_slots);
  const fees = msg.fees ?? {};
  txFeeLamports =
    asNumber(fees.base_fee_lamports) + asNumber(fees.priority_fee_lamports) || txFeeLamports;
  const feeBps = asNumber(fees.protocol_bps_fallback) + asNumber(fees.creator_bps_fallback);
  if (feeBps > 0) roundTripFeeRate = (2 * feeBps) / 10000;
}

function handleEvent(ev: Json, batchSlot: number): void {
  const mint = String(ev.mint ?? "");
  if (!mint) return;
  const slot = asNumber(ev.slot) || batchSlot;
  let state = mints.get(mint);
  if (!state) state = freshMint(mint, slot);

  if (ev.event === "CreateEvent") {
    state.creator = String(ev.creator ?? state.creator);
    const vq = asNumber(ev.virtual_quote_reserves) || asNumber(ev.virtual_sol_reserves);
    const vt = asNumber(ev.virtual_token_reserves);
    if (vq > 0 && vt > 0) notePrice(state, slot, vq / vt, 0);
    return;
  }
  if (ev.event === "CompleteEvent") {
    state.complete = true;
    state.lastSlot = slot;
    return;
  }
  if (ev.event !== "TradeEvent") return;

  if (ev.creator) state.creator = String(ev.creator);
  decayFlow(state, slot);
  const solAmount = lamportsToSol(ev.sol_amount ?? ev.quote_amount);
  state.trades += 1;
  state.lastTradeSlot = slot;
  if (ev.is_buy) {
    state.buys += 1;
    state.buyFlow += solAmount;
    if (ev.user && state.buyers.size < 400) state.buyers.add(String(ev.user));
  } else {
    state.sells += 1;
    state.sellFlow += solAmount;
    if (ev.user && state.creator && String(ev.user) === state.creator) {
      state.creatorSold = true;
    }
  }
  const vq = asNumber(ev.virtual_quote_reserves) || asNumber(ev.virtual_sol_reserves);
  const vt = asNumber(ev.virtual_token_reserves);
  const real = lamportsToSol(ev.real_quote_reserves ?? ev.real_sol_reserves);
  if (vq > 0 && vt > 0) notePrice(state, slot, vq / vt, real);
  else state.lastSlot = slot;
}

function handleMark(mark: Json, batchSlot: number): void {
  const mint = String(mark.mint ?? "");
  const state = mints.get(mint);
  if (!state) return;
  const slot = asNumber(mark.slot) || batchSlot;
  const vq = asNumber(mark.virtual_quote_reserves);
  const vt = asNumber(mark.virtual_token_reserves);
  const real = lamportsToSol(mark.real_quote_reserves);
  if (vq > 0 && vt > 0) notePrice(state, slot, vq / vt, real);
}

function handleFill(fill: Json, batchSlot: number): void {
  const clientId = String(fill.client_id ?? "");
  const mint = String(fill.mint ?? "");
  pending.delete(clientId);
  if (!mint) return;
  const slot = asNumber(fill.slot) || batchSlot;
  if (fill.status !== "filled") {
    const state = mints.get(mint);
    if (state && fill.side === "buy") {
      state.retryAfterSlot = slot + 750;
    }
    return;
  }
  if (fill.side === "buy") {
    everBought.add(mint);
    const quote = asNumber(fill.quote_lamports);
    boughtQuoteByMint.set(mint, (boughtQuoteByMint.get(mint) ?? 0) + quote);
    const tokens = asNumber(fill.token_amount);
    if (tokens > 0 && quote > 0 && !positions.has(mint)) {
      positions.set(mint, {
        mint: mint,
        tokenAmount: String(fill.token_amount),
        entryPrice: quote / tokens,
        entrySlot: slot,
        peakReturn: 0,
      });
    }
  } else if (fill.side === "sell") {
    positions.delete(mint);
    if ((boughtQuoteByMint.get(mint) ?? 0) >= 10000000) {
      completedMints.add(mint);
    }
  }
}

function syncAccount(account: Json, batchSlot: number): void {
  if (!account) return;
  cashLamports = asNumber(account.cash_lamports);
  const seen = new Set<string>();
  for (const pos of account.positions ?? []) {
    const mint = String(pos.mint ?? "");
    if (!mint) continue;
    seen.add(mint);
    const existing = positions.get(mint);
    if (existing) {
      existing.tokenAmount = String(pos.token_amount);
    } else {
      const tokens = asNumber(pos.token_amount);
      const cost = asNumber(pos.cost_lamports);
      positions.set(mint, {
        mint: mint,
        tokenAmount: String(pos.token_amount),
        entryPrice: tokens > 0 && cost > 0 ? cost / tokens : 0,
        entrySlot: batchSlot,
        peakReturn: 0,
      });
      everBought.add(mint);
      if (!boughtQuoteByMint.has(mint)) boughtQuoteByMint.set(mint, cost);
    }
  }
  for (const mint of Array.from(positions.keys())) {
    if (!seen.has(mint)) positions.delete(mint);
  }
}

function priceAgo(state: MintState, targetSlot: number): number {
  let found = 0;
  for (const sample of state.samples) {
    if (sample.slot <= targetSlot) found = sample.price;
    else break;
  }
  return found;
}

function momentumOver(state: MintState, now: number, span: number): number | null {
  const old = priceAgo(state, now - span);
  if (old <= 0 || state.price <= 0) return null;
  return state.price / old - 1;
}

function equityLamports(): number {
  let total = cashLamports;
  for (const pos of positions.values()) {
    const state = mints.get(pos.mint);
    const price = state && state.price > 0 ? state.price : pos.entryPrice;
    total += asNumber(pos.tokenAmount) * price;
  }
  return total;
}

function distinctInProgress(): number {
  const set = new Set<string>(completedMints);
  for (const mint of positions.keys()) set.add(mint);
  for (const order of pending.values()) {
    if (order.side === "buy") set.add(order.mint);
  }
  return set.size;
}

function loosenLevel(elapsed: number): number {
  const expected = TARGET_DISTINCT * Math.min(1, elapsed / NO_BUY_AFTER);
  const deficit = expected - distinctInProgress();
  if (deficit > 6) return 2;
  if (deficit > 3) return 1;
  return 0;
}

function candidateScore(state: MintState, now: number, level: number): number | null {
  if (state.complete || state.creatorSold) return null;
  if (everBought.has(state.mint) || positions.has(state.mint)) return null;
  if (now < state.retryAfterSlot) return null;
  if (state.attempts >= 2) return null;
  for (const order of pending.values()) {
    if (order.mint === state.mint) return null;
  }
  const age = now - state.firstSlot;
  if (age < 100) return null;
  if (now - state.lastTradeSlot > 150) return null;

  const minReal = level === 2 ? 1.8 : level === 1 ? 2.6 : 4.0;
  const minTrades = level === 2 ? 5 : level === 1 ? 8 : 12;
  const minBuyers = level === 2 ? 3 : level === 1 ? 5 : 8;
  const minMomentum = level === 2 ? -0.02 : level === 1 ? 0.01 : 0.04;
  if (state.realSol < minReal || state.realSol > 72) return null;
  if (state.trades < minTrades) return null;
  if (state.buyers.size < minBuyers) return null;
  if (state.sells > state.buys * 0.9 + 2) return null;

  decayFlow(state, now);
  const flowRatio = state.buyFlow / Math.max(0.05, state.sellFlow);
  const minFlowRatio = level === 2 ? 1.1 : level === 1 ? 1.35 : 1.6;
  if (flowRatio < minFlowRatio) return null;
  if (state.buyFlow < (level === 2 ? 0.4 : 0.8)) return null;

  const mom5 = momentumOver(state, now, 750);
  const mom1 = momentumOver(state, now, 150);
  if (mom5 === null) {
    if (level === 0) return null;
  } else {
    if (mom5 < minMomentum || mom5 > 0.65) return null;
  }
  if (mom1 !== null && mom1 < -0.05) return null;
  if (state.firstPrice > 0 && state.price / state.firstPrice > 9) return null;
  if (state.peakPrice > 0 && state.price < state.peakPrice * 0.82) return null;

  let score = 0;
  score += Math.min(2.2, Math.log(1 + state.buyFlow));
  score += Math.min(1.4, Math.max(0, (mom5 ?? 0) * 4));
  score += Math.min(1.0, state.buyers.size / 25);
  score += Math.min(0.8, Math.log(Math.max(1, flowRatio)));
  const liquiditySweet = 1 - Math.min(1, Math.abs(Math.log(state.realSol / 18)) / 2.2);
  score += 0.7 * liquiditySweet;
  if (mom1 !== null) score += Math.min(0.5, Math.max(-0.5, mom1 * 3));
  return score;
}

function buySizeLamports(state: MintState, score: number, level: number, equity: number): number {
  let fraction = BASE_SIZE_FRACTION * (0.65 + Math.min(0.55, score / 7));
  if (level === 2) fraction *= 0.45;
  else if (level === 1) fraction *= 0.7;
  const equityRatio = equity / Math.max(1, capitalLamports);
  if (equityRatio < 0.97) fraction *= 0.6;
  else if (equityRatio < 0.99) fraction *= 0.8;
  fraction = Math.min(fraction, MAX_SIZE_FRACTION);

  let size = capitalLamports * fraction;
  // Stay inside the hello cap: at most maxOrderBpsOfReserve of the real
  // reserve, with a small buffer because the reserve can move during the
  // latency slots before the order lands.
  const reserveCap = state.realSol * 1000000000 * (maxOrderBpsOfReserve / 10000) * 0.9;
  size = Math.min(size, reserveCap);
  size = Math.min(size, Math.max(0, cashLamports - txFeeLamports * 4));
  return Math.floor(size);
}

function shouldExit(pos: PositionState, now: number, elapsed: number): boolean {
  const state = mints.get(pos.mint);
  if (elapsed >= FLATTEN_AFTER) return true;
  if (!state) return now - pos.entrySlot > MAX_HOLD_SLOTS;
  if (state.complete) return true;
  if (state.creatorSold) return true;
  const held = now - pos.entrySlot;
  if (held >= MAX_HOLD_SLOTS) return true;
  if (now - state.lastTradeSlot > INACTIVE_SLOTS && held > 300) return true;
  if (pos.entryPrice <= 0 || state.price <= 0) return false;

  const gross = state.price / pos.entryPrice - 1;
  if (gross > pos.peakReturn) pos.peakReturn = gross;
  if (gross >= TAKE_PROFIT) return true;
  if (gross <= STOP_LOSS) return true;
  if (pos.peakReturn >= TRAIL_ARM && gross <= pos.peakReturn - TRAIL_GIVEBACK) return true;
  if (held >= STAGNANT_SLOTS && gross > -0.04 && gross < roundTripFeeRate + 0.015) return true;
  decayFlow(state, now);
  if (
    held > 300 &&
    pos.peakReturn > 0.04 &&
    gross < pos.peakReturn - 0.06 &&
    state.sellFlow > state.buyFlow * 1.2
  ) {
    return true;
  }
  return false;
}

function pruneMints(now: number): void {
  if (mints.size < 4000) return;
  for (const [mint, state] of Array.from(mints.entries())) {
    if (positions.has(mint)) continue;
    if (now - state.lastSlot > 9000) mints.delete(mint);
  }
}

function handleBatch(msg: Json): Json {
  const seq = asNumber(msg.seq);
  const slot = asNumber(msg.slot);
  if (firstSlot < 0) firstSlot = slot;
  const elapsed = Math.max(0, slot - firstSlot);

  for (const ev of msg.events ?? []) handleEvent(ev, slot);
  for (const mark of msg.marks ?? []) handleMark(mark, slot);
  for (const fill of msg.fills ?? []) handleFill(fill, slot);
  syncAccount(msg.account, slot);

  // Drop pending orders whose fill never arrived; a fresh decision can
  // then be made instead of waiting forever on a lost order.
  for (const [clientId, order] of Array.from(pending.entries())) {
    const limit = elapsed >= FLATTEN_AFTER ? 75 : 300;
    if (slot - order.slot > limit) pending.delete(clientId);
  }

  const equity = equityLamports();
  if (equity > peakEquity) peakEquity = equity;
  const drawdown = peakEquity > 0 ? 1 - equity / peakEquity : 0;

  const orders: Json[] = [];

  // Exits first: freeing a position slot matters more than a new entry,
  // and the orders cap per batch is shared.
  const pendingSellMints = new Set<string>();
  for (const order of pending.values()) {
    if (order.side === "sell") pendingSellMints.add(order.mint);
  }
  const exitList = Array.from(positions.values()).sort((a, b) =>
    a.mint < b.mint ? -1 : a.mint > b.mint ? 1 : 0,
  );
  for (const pos of exitList) {
    if (orders.length >= maxOrdersPerBatch) break;
    if (pendingSellMints.has(pos.mint)) continue;
    if (!shouldExit(pos, slot, elapsed)) continue;
    orderCounter += 1;
    const clientId = "s" + orderCounter;
    orders.push({
      side: "sell",
      client_id: clientId,
      mint: pos.mint,
      token_amount: String(pos.tokenAmount),
      // Wider tolerance while flattening at the end of the window: an
      // exit that fails on slippage there leaves a position to the
      // harness close, which is worse than accepting the curve price.
      max_slippage_bps: elapsed >= FLATTEN_AFTER ? 2500 : 1500,
    });
    pending.set(clientId, { mint: pos.mint, side: "sell", slot: slot });
  }

  // Entries: respect the open-position cap counting buys still in flight
  // over the latency slots, the batch orders cap, and the end of window.
  const level = loosenLevel(elapsed);
  const behindPace = distinctInProgress() < 20;
  const buyWindowOpen = elapsed < NO_BUY_AFTER || (behindPace && elapsed < 50000);
  let pendingBuys = 0;
  for (const order of pending.values()) {
    if (order.side === "buy") pendingBuys += 1;
  }
  const openSlots = maxOpenPositions - positions.size - pendingBuys;
  const cooldownOk = slot - lastBuySlot >= BUY_COOLDOWN_SLOTS || level === 2;
  const riskOk = drawdown < 0.18 || level === 2;

  if (buyWindowOpen && openSlots > 0 && cooldownOk && riskOk && orders.length < maxOrdersPerBatch) {
    const ranked: Array<{ state: MintState; score: number }> = [];
    for (const state of mints.values()) {
      const score = candidateScore(state, slot, level);
      if (score !== null) ranked.push({ state: state, score: score });
    }
    ranked.sort((a, b) => {
      if (b.score !== a.score) return b.score - a.score;
      return a.state.mint < b.state.mint ? -1 : 1;
    });
    const maxBuysThisBatch = level === 2 ? 2 : 1;
    let buysPlaced = 0;
    for (const entry of ranked) {
      if (buysPlaced >= maxBuysThisBatch) break;
      if (buysPlaced >= openSlots) break;
      if (orders.length >= maxOrdersPerBatch) break;
      const size = buySizeLamports(entry.state, entry.score, level, equity);
      if (size < MIN_BUY_LAMPORTS) continue;
      orderCounter += 1;
      const clientId = "b" + orderCounter;
      orders.push({
        side: "buy",
        client_id: clientId,
        mint: entry.state.mint,
        quote_lamports: String(size),
        max_slippage_bps: 600,
      });
      pending.set(clientId, { mint: entry.state.mint, side: "buy", slot: slot });
      entry.state.attempts += 1;
      lastBuySlot = slot;
      cashLamports -= size + txFeeLamports;
      buysPlaced += 1;
    }
  }

  pruneMints(slot);
  return { type: "reply", seq: seq, orders: orders };
}

let buffer = "";
process.stdin.setEncoding("utf8");
process.stdin.on("data", (chunk: string) => {
  buffer += chunk;
  let newline = buffer.indexOf("\n");
  while (newline >= 0) {
    const line = buffer.slice(0, newline).trim();
    buffer = buffer.slice(newline + 1);
    newline = buffer.indexOf("\n");
    if (!line) continue;
    let msg: Json;
    try {
      msg = JSON.parse(line) as Json;
    } catch {
      continue;
    }
    if (msg.type === "hello") {
      handleHello(msg);
    } else if (msg.type === "batch") {
      const reply = handleBatch(msg);
      process.stdout.write(JSON.stringify(reply) + "\n");
    }
    // A done message needs no reply; stdin closing ends the process.
  }
});
