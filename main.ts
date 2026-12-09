// Paper-trading bot driven purely by the NDJSON stream on stdin.
// Strategy in one breath: wait for a coin to show broad demand, let it
// cool off from its high, confirm the tape has steadied, then take a
// modest slot. Winners are banked, fading positions are rotated out,
// while entry gates loosen only when distinct-mint pace slips behind.

import { createInterface as lineReader } from 'node:readline';

type Rec = Record<string, any>;

const CFG = {
  lamportsPerSol: 1_000_000_000,
  slotsHeldAtOnce: 5,
  desiredSpend: 300_000_000,
  smallestSpend: 15_000_000,
  reserveCapBps: 80,
  profitTarget: 1.22,
  trailStartsAt: 1.1,
  trailFloor: 0.93,
  stopLoss: 0.86,
  stallAfter: 1000,
  longestHold: 4500,
  assumedWindow: 54000,
  distinctAim: 24,
} as const;

interface Print {
  at: number;
  bought: boolean;
  lamports: number;
  wallet: string;
  px: number;
}

interface CoinState {
  id: string;
  maker: string;
  bornAt: number;
  seenAt: number;
  touchedAt: number;
  printCount: number;
  buyCount: number;
  sellCount: number;
  boughtLamports: number;
  soldLamports: number;
  largestBuy: number;
  distinctBuyers: Set<string>;
  makerExited: boolean;
  graduated: boolean;
  px: number;
  highestPx: number;
  reserve: number;
  highestReserve: number;
  prints: Print[];
}

interface PositionNote {
  openedAt: number;
  bestRatio: number;
  rememberedPx: number;
}

interface FlowSummary {
  bought: number;
  sold: number;
  buys: number;
  wallets: number;
  lowest: number;
  anchor: number;
}

const asNumber = (value: unknown): number => {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : 0;
};

class PaperBot {
  private readonly catalogue = new Map<string, CoinState>();
  private readonly notes = new Map<string, PositionNote>();
  private readonly awaiting = new Map<string, string>();
  private readonly awaitingMints = new Set<string>();
  private readonly roundTripped = new Set<string>();
  private streamStart = -1;
  private nextOrderNumber = 0;
  private cash = 10 * CFG.lamportsPerSol;
  private batchOrderLimit = 16;
  private reserveOrderCapBps = 100;

  private coinFor(id: string, slot: number): CoinState {
    const known = this.catalogue.get(id);
    if (known) return known;
    const fresh: CoinState = {
      id,
      maker: '',
      bornAt: slot,
      seenAt: slot,
      touchedAt: slot,
      printCount: 0,
      buyCount: 0,
      sellCount: 0,
      boughtLamports: 0,
      soldLamports: 0,
      largestBuy: 0,
      distinctBuyers: new Set<string>(),
      makerExited: false,
      graduated: false,
      px: 0,
      highestPx: 0,
      reserve: 0,
      highestReserve: 0,
      prints: [],
    };
    this.catalogue.set(id, fresh);
    return fresh;
  }

  private absorbQuote(coin: CoinState, source: Rec): void {
    const quoteSide = asNumber(source.virtual_quote_reserves);
    const tokenSide = asNumber(source.virtual_token_reserves);
    if (quoteSide > 0 && tokenSide > 0) {
      coin.px = quoteSide / tokenSide;
      coin.highestPx = Math.max(coin.highestPx, coin.px);
    }
    const realSide = asNumber(source.real_quote_reserves);
    if (realSide > 0 || coin.reserve === 0) {
      coin.reserve = realSide;
      coin.highestReserve = Math.max(coin.highestReserve, realSide);
    }
  }

  private ingestEvent(event: Rec): void {
    const mint = String(event.mint ?? '');
    if (mint.length === 0) return;
    const slot = asNumber(event.slot);
    const coin = this.coinFor(mint, slot);
    coin.touchedAt = Math.max(coin.touchedAt, slot);

    switch (event.event) {
      case 'CreateEvent':
        coin.bornAt = slot;
        coin.maker = String(event.creator ?? event.user ?? '');
        this.absorbQuote(coin, event);
        return;
      case 'CompleteEvent':
        coin.graduated = true;
        return;
      case 'TradeEvent':
        break;
      default:
        return;
    }

    if (coin.maker === '' && event.creator) coin.maker = String(event.creator);
    this.absorbQuote(coin, event);

    const amount = asNumber(event.quote_amount) || asNumber(event.sol_amount);
    const wallet = String(event.user ?? '');
    coin.printCount += 1;

    if (event.is_buy === true) {
      coin.buyCount += 1;
      coin.boughtLamports += amount;
      coin.largestBuy = Math.max(coin.largestBuy, amount);
      if (wallet) coin.distinctBuyers.add(wallet);
    } else {
      coin.sellCount += 1;
      coin.soldLamports += amount;
      if (wallet !== '' && coin.maker !== '' && wallet === coin.maker) {
        coin.makerExited = true;
      }
    }

    if (coin.px > 0) {
      coin.prints.push({
        at: slot,
        bought: event.is_buy === true,
        lamports: amount,
        wallet,
        px: coin.px,
      });
      while (coin.prints.length > 0 && coin.prints[0].at < slot - 900) {
        coin.prints.shift();
      }
      if (coin.prints.length > 400) {
        coin.prints.splice(0, coin.prints.length - 400);
      }
    }
  }

  private ingestBatch(batch: Rec): void {
    const slot = asNumber(batch.slot);
    if (this.streamStart < 0) this.streamStart = slot;

    for (const fill of batch.fills ?? []) {
      const clientId = String(fill.client_id);
      const mint = this.awaiting.get(clientId);
      if (mint !== undefined) {
        this.awaiting.delete(clientId);
        this.awaitingMints.delete(mint);
      }
      if (fill.status === 'filled' && fill.side === 'buy') {
        this.roundTripped.add(String(fill.mint));
      }
    }

    this.cash = asNumber(batch.account?.cash_lamports) || this.cash;

    for (const mark of batch.marks ?? []) {
      const coin = this.coinFor(String(mark.mint), asNumber(mark.slot));
      this.absorbQuote(coin, mark);
      coin.touchedAt = Math.max(coin.touchedAt, asNumber(mark.slot));
    }

    for (const event of batch.events ?? []) this.ingestEvent(event);

    const liveMints = new Set<string>();
    for (const position of batch.account?.positions ?? []) {
      const mint = String(position.mint);
      liveMints.add(mint);
      if (!this.notes.has(mint)) {
        this.notes.set(mint, { openedAt: slot, bestRatio: 1, rememberedPx: 0 });
      }
    }
    for (const mint of Array.from(this.notes.keys())) {
      if (!liveMints.has(mint) && !this.awaitingMints.has(mint)) {
        this.notes.delete(mint);
      }
    }

    if (slot % 2000 < 1) {
      for (const [mint, coin] of Array.from(this.catalogue.entries())) {
        const disposable =
          !liveMints.has(mint) &&
          !this.awaitingMints.has(mint) &&
          slot - coin.touchedAt > 8000;
        if (disposable) this.catalogue.delete(mint);
      }
    }
  }

  private flowOver(coin: CoinState, slot: number, span: number): FlowSummary {
    const summary: FlowSummary = {
      bought: 0,
      sold: 0,
      buys: 0,
      wallets: 0,
      lowest: Infinity,
      anchor: 0,
    };
    const wallets = new Set<string>();
    for (const print of coin.prints) {
      if (print.at < slot - span) continue;
      summary.lowest = Math.min(summary.lowest, print.px);
      if (summary.anchor === 0) summary.anchor = print.px;
      if (print.bought) {
        summary.bought += print.lamports;
        summary.buys += 1;
        if (print.wallet) wallets.add(print.wallet);
      } else {
        summary.sold += print.lamports;
      }
    }
    summary.wallets = wallets.size;
    return summary;
  }

  private pacePressure(slot: number): number {
    const elapsed = Math.max(0, slot - this.streamStart);
    const covered = this.roundTripped.size + this.notes.size;
    const expectedByNow = (CFG.distinctAim * Math.min(elapsed, 42000)) / 42000;
    if (elapsed > 12000 && covered < expectedByNow - 6) return 2;
    if (elapsed > 6000 && covered < expectedByNow - 3) return 1;
    return 0;
  }

  private gradeCandidate(coin: CoinState, slot: number, pressure: number): number {
    const blocked =
      coin.graduated ||
      coin.makerExited ||
      coin.px <= 0 ||
      coin.highestPx <= 0 ||
      this.notes.has(coin.id) ||
      this.awaitingMints.has(coin.id) ||
      (this.roundTripped.has(coin.id) && this.roundTripped.size < CFG.distinctAim);
    if (blocked) return -1;

    const gates =
      pressure === 2
        ? { age: 60, prints: 18, buyers: 9, reserveSol: 1.4, pullbackCeiling: 0.94, flowRatio: 1.05 }
        : pressure === 1
          ? { age: 90, prints: 24, buyers: 11, reserveSol: 1.9, pullbackCeiling: 0.9, flowRatio: 1.15 }
          : { age: 120, prints: 30, buyers: 14, reserveSol: 2.5, pullbackCeiling: 0.9, flowRatio: 1.25 };

    const age = slot - Math.min(coin.bornAt, coin.seenAt);
    if (age < gates.age) return -1;
    if (coin.printCount < gates.prints) return -1;
    if (coin.distinctBuyers.size < gates.buyers) return -1;
    if (coin.reserve < gates.reserveSol * CFG.lamportsPerSol) return -1;
    if (slot - coin.touchedAt > 45) return -1;
    if (coin.highestReserve > 0 && coin.reserve < 0.55 * coin.highestReserve) return -1;
    if (coin.boughtLamports <= 0) return -1;
    if (coin.largestBuy > 0.32 * coin.boughtLamports) return -1;
    if (coin.boughtLamports < 1.05 * coin.soldLamports) return -1;

    const pullback = coin.px / coin.highestPx;
    if (pullback > gates.pullbackCeiling || pullback < 0.42) return -1;

    const flow = this.flowOver(coin, slot, 300);
    const bounced =
      flow.lowest > 0 && flow.lowest < Infinity && coin.px >= 1.035 * flow.lowest;
    const holding = flow.anchor > 0 && coin.px >= 0.99 * flow.anchor;
    if (!bounced && !holding) return -1;
    if (flow.buys < 5 || flow.wallets < 4) return -1;
    if (flow.bought < gates.flowRatio * Math.max(flow.sold, 1)) return -1;

    const breadthPart = (Math.min(coin.distinctBuyers.size, 60) / 60) * 3;
    const flowPart = (Math.min(flow.bought / Math.max(flow.sold, 1), 4) / 4) * 3;
    const depthPart = Math.min(coin.reserve / (30 * CFG.lamportsPerSol), 1) * 2;
    const shapePart = (1 - Math.abs(pullback - 0.72)) * 2;
    return breadthPart + flowPart + depthPart + shapePart;
  }

  private planOrders(batch: Rec): Rec[] {
    const slot = asNumber(batch.slot);
    const positions: Rec[] = batch.account?.positions ?? [];
    const elapsed = Math.max(0, slot - this.streamStart);
    const closingStretch = elapsed > CFG.assumedWindow - 2500;
    const orders: Rec[] = [];

    for (const position of positions) {
      const mint = String(position.mint);
      if (this.awaitingMints.has(mint)) continue;
      const tokens = asNumber(position.token_amount);
      const cost = asNumber(position.cost_lamports);
      if (tokens <= 0 || cost <= 0) continue;

      const coin = this.catalogue.get(mint);
      let note = this.notes.get(mint);
      if (!note) {
        note = { openedAt: slot, bestRatio: 1, rememberedPx: 0 };
        this.notes.set(mint, note);
      }
      const px = coin && coin.px > 0 ? coin.px : note.rememberedPx;
      if (px > 0) note.rememberedPx = px;
      const ratio = px > 0 ? (px * tokens) / cost : 1;
      note.bestRatio = Math.max(note.bestRatio, ratio);
      const ageInSlots = slot - note.openedAt;

      let shouldSell = false;
      let pressing = false;
      if (coin?.graduated) {
        shouldSell = true;
      } else if (ratio >= CFG.profitTarget) {
        shouldSell = true;
      } else if (note.bestRatio >= CFG.trailStartsAt && ratio <= note.bestRatio * CFG.trailFloor) {
        shouldSell = true;
      } else if (ratio <= CFG.stopLoss) {
        shouldSell = true;
        pressing = true;
      } else if (coin?.makerExited && ratio < 1.05) {
        shouldSell = true;
        pressing = true;
      } else if (ageInSlots >= CFG.longestHold) {
        shouldSell = true;
      } else if (ageInSlots >= CFG.stallAfter && ratio < 1.02) {
        const flow = coin ? this.flowOver(coin, slot, 300) : null;
        if (!coin || slot - coin.touchedAt > 200 || (flow !== null && flow.bought < flow.sold)) {
          shouldSell = true;
        }
      }
      if (closingStretch && ratio < 1.0) shouldSell = true;

      if (shouldSell && orders.length < this.batchOrderLimit) {
        this.nextOrderNumber += 1;
        const clientId = `s${this.nextOrderNumber}`;
        orders.push({
          side: 'sell',
          client_id: clientId,
          mint,
          token_amount: String(position.token_amount),
          max_slippage_bps: pressing ? 900 : 450,
        });
        this.awaiting.set(clientId, mint);
        this.awaitingMints.add(mint);
      }
    }

    const buysAwaiting = Array.from(this.awaiting.keys()).filter((id) =>
      id.startsWith('b'),
    ).length;
    const freeSlots = CFG.slotsHeldAtOnce - positions.length - buysAwaiting;

    if (freeSlots > 0 && !closingStretch) {
      const pressure = this.pacePressure(slot);
      const shortlist: Array<{ coin: CoinState; grade: number }> = [];
      for (const coin of this.catalogue.values()) {
        const grade = this.gradeCandidate(coin, slot, pressure);
        if (grade >= 0) shortlist.push({ coin, grade });
      }
      shortlist.sort(
        (left, right) =>
          right.grade - left.grade || (left.coin.id < right.coin.id ? -1 : 1),
      );

      let opened = 0;
      let cashRemaining = this.cash;
      for (const { coin } of shortlist) {
        if (opened >= Math.min(freeSlots, 2)) break;
        if (orders.length >= this.batchOrderLimit) break;
        const reserveCap = Math.floor(
          (coin.reserve * Math.min(CFG.reserveCapBps, this.reserveOrderCapBps)) / 10000,
        );
        const spend = Math.min(
          CFG.desiredSpend,
          reserveCap,
          Math.floor(cashRemaining * 0.25),
        );
        if (spend < CFG.smallestSpend) continue;
        this.nextOrderNumber += 1;
        const clientId = `b${this.nextOrderNumber}`;
        orders.push({
          side: 'buy',
          client_id: clientId,
          mint: coin.id,
          quote_lamports: String(Math.floor(spend)),
          max_slippage_bps: 300,
        });
        this.awaiting.set(clientId, coin.id);
        this.awaitingMints.add(coin.id);
        this.notes.set(coin.id, {
          openedAt: slot,
          bestRatio: 1,
          rememberedPx: coin.px,
        });
        cashRemaining -= spend;
        opened += 1;
      }
    }

    return orders;
  }

  handle(rawLine: string): void {
    const text = rawLine.trim();
    if (text === '') return;
    let message: Rec;
    try {
      message = JSON.parse(text) as Rec;
    } catch {
      return;
    }

    if (message.type === 'hello') {
      this.cash = asNumber(message.capital?.lamports) || this.cash;
      this.batchOrderLimit =
        asNumber(message.caps?.max_orders_per_batch) || this.batchOrderLimit;
      this.reserveOrderCapBps =
        asNumber(message.caps?.max_order_bps_of_real_reserve) ||
        this.reserveOrderCapBps;
      return;
    }

    if (message.type === 'batch') {
      this.ingestBatch(message);
      const reply = { type: 'reply', seq: message.seq, orders: this.planOrders(message) };
      process.stdout.write(`${JSON.stringify(reply)}\n`);
    }
  }
}

const bot = new PaperBot();
const reader = lineReader({ input: process.stdin, crlfDelay: Infinity });
reader.on('line', (line: string) => bot.handle(line));
