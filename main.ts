// Established-curve flow bot for the pump.fun bonding-curve replay
// (agent-fun/replay/v2: hello, then one orders reply per batch/slot).
//
// Shape of the strategy, from earlier paper-sprint windows: buying fresh
// launches or chasing fast momentum loses steadily, because by the time a
// 2-slot-latency fill lands the move is over and curve fees (~1.25% a side)
// plus adverse selection eat what is left. The segment that held up was
// older, liquid curves -- real SOL reserve well above launch levels, age in
// the thousands of slots -- showing broad, moderate net buy flow over a few
// hundred slots with the price up only slightly: those coins survived the
// launch dump, still attract buyers, and have not yet run. Entry therefore
// waits for that confirmation and buys once, small, with no pyramiding.
//
// Exits are mechanical: a hard stop against cost, half the position banked
// at the first take-profit, a trailing stop on the rest once the trade has
// worked, a full take-profit far above, and a time stop. A global loss
// budget stops new main entries if estimated net PnL falls too far, and the
// total number of buys is capped so a slightly negative stretch cannot grind
// the bankroll down trade by trade.
//
// A second, tiny tier exists only for the guardrail (a round trip of at
// least 0.01 SOL on at least 20 coins): if the distinct-coin pace falls
// behind what a 6-hour window needs, looser-filter micro-buys fill the gap
// instead of forcing full-size weak trades.
//
// Deterministic: no clock, no environment, no randomness, no network.
// Iteration is over insertion-ordered maps fed by the batch stream and ties
// break by mint string, so both grading executions send identical orders.
// The wire protocol is implemented here directly; stdout carries replies
// only.

import { createInterface } from 'node:readline';

const LAMPORTS = 1e9;
const FEE_SHARE = 0.0125; // protocol + creator bps, for close-value estimates
const MIN_ROUND_TRIP_SOL = 0.01;

// ---- main tier: established curve + moderate confirmed buy flow
const WINDOW_SLOTS = 300; // rolling flow window (~4.7 slots/sec)
const MIN_AGE_SLOTS = 6000; // curve must be well past its launch phase
const MIN_REAL_SOL = 15; // liquid: real reserve far above launch level
const MAX_REAL_SOL = 75; // ...but not so large the curve is nearly done
const MIN_NET_FLOW_SOL = 0.5; // moderate net buying inside the window
const MIN_BUYS = 3;
const MIN_BUYERS = 3; // broad flow, not one wallet
const MAX_BUYER_SHARE = 0.55; // no single buyer may dominate the flow
const MIN_RISE = 0; // price up only slightly across the window:
const MAX_RISE = 0.15; // momentum confirmed, not already run
const NEAR_HIGH = 0.9; // price still near the window high
const BUY_SOL = 0.16; // one buy per position, hard size ceiling
const BUY_SLIP_BPS = 600;
const COOLDOWN_SLOTS = 1500; // wait before re-entering the same curve
const MAX_ENTRIES_PER_COIN = 3;
const LOSS_BUDGET_SOL = 0.3; // stop main entries below this estimated PnL
const MAX_TOTAL_BUYS = 90;

// ---- main exits
const HARD_STOP = 0.17; // sell all at -17% of cost
const PARTIAL_TP = 0.2; // bank half at +20%
const TRAIL_ARM = 1.15; // trailing stop arms at +15% peak value
const TRAIL_DROP = 0.92; // ...and exits 8% under the peak value
const FULL_TP = 0.45; // sell everything at +45%
const MAX_HOLD_SLOTS = 1500;

// ---- filler tier: guardrail pace only, tiny size, looser filter
const FILLER_TARGET_COINS = 23;
const FILLER_HORIZON_SLOTS = 45000;
const FILLER_SOL = 0.012;
const FILLER_MIN_AGE_SLOTS = 300;
const FILLER_MIN_REAL_SOL = 3;
const FILLER_MIN_NET_FLOW_SOL = -2;
const FILLER_MIN_RISE = -0.5;
const FILLER_MAX_RISE = 0.8;
const FILLER_STOP = 0.12;
const FILLER_TP = 0.15;
const FILLER_MAX_HOLD_SLOTS = 400;

interface TapeTrade {
  slot: number;
  buy: boolean;
  sol: number;
  user: string;
  price: number;
}

interface Coin {
  createdSlot: number | null;
  tape: TapeTrade[];
  entries: number;
  lastExitSlot: number;
  boughtSol: number;
  roundTripped: boolean;
}

interface Curve {
  virtualToken: number;
  virtualQuote: number;
  realQuote: number;
  complete: boolean;
}

interface Held {
  openedSlot: number;
  filler: boolean;
  buyPending: boolean;
  sellPending: boolean;
  sellWasPartial: boolean;
  partialDone: boolean;
  peakRatio: number;
}

interface Order {
  side: string;
  client_id: string;
  mint: string;
  quote_lamports?: string;
  token_amount?: string;
  max_slippage_bps: number;
}

const coins = new Map<string, Coin>();
const curves = new Map<string, Curve>();
const held = new Map<string, Held>();
const positions = new Map<string, { tokens: bigint; cost: bigint }>();
const pending = new Map<string, Order>();

let cashLamports = 0n;
let maxOpenPositions = 5;
let maxOrdersPerBatch = 16;
let maxOrderBps = 100;
let txFeeLamports = 105000n;
let firstSlot = -1;
let realizedSol = 0;
let totalBuys = 0;
let nextOrderId = 1;

function coinOf(mint: string): Coin {
  let c = coins.get(mint);
  if (c === undefined) {
    c = {
      createdSlot: null,
      tape: [],
      entries: 0,
      lastExitSlot: -1000000,
      boughtSol: 0,
      roundTripped: false,
    };
    coins.set(mint, c);
  }
  return c;
}

function curveOf(mint: string): Curve {
  let c = curves.get(mint);
  if (c === undefined) {
    c = { virtualToken: 0, virtualQuote: 0, realQuote: 0, complete: false };
    curves.set(mint, c);
  }
  return c;
}

/** Estimated SOL received for selling the whole position now, fees deducted. */
function closeValueSol(mint: string): number | null {
  const pos = positions.get(mint);
  const curve = curves.get(mint);
  if (pos === undefined || curve === undefined) return null;
  const t = Number(pos.tokens);
  if (t <= 0 || curve.virtualToken <= 0 || curve.virtualQuote <= 0) return null;
  const gross = ((t * curve.virtualQuote) / (curve.virtualToken + t)) / LAMPORTS;
  return gross * (1 - FEE_SHARE) - Number(txFeeLamports) / LAMPORTS;
}

interface Flow {
  net: number;
  buys: number;
  buyers: number;
  maxBuyerShare: number;
  firstPrice: number;
  highPrice: number;
  trades: number;
}

function flowOver(c: Coin, nowSlot: number): Flow {
  const from = nowSlot - WINDOW_SLOTS;
  let net = 0;
  let buys = 0;
  let buySol = 0;
  let firstPrice = 0;
  let highPrice = 0;
  let trades = 0;
  const byBuyer = new Map<string, number>();
  for (let i = c.tape.length - 1; i >= 0; i--) {
    const t = c.tape[i] as TapeTrade;
    if (t.slot < from) break;
    trades++;
    firstPrice = t.price;
    if (t.price > highPrice) highPrice = t.price;
    if (t.buy) {
      net += t.sol;
      buys++;
      buySol += t.sol;
      byBuyer.set(t.user, (byBuyer.get(t.user) ?? 0) + t.sol);
    } else {
      net -= t.sol;
    }
  }
  let maxBuyer = 0;
  for (const v of byBuyer.values()) if (v > maxBuyer) maxBuyer = v;
  return {
    net,
    buys,
    buyers: byBuyer.size,
    maxBuyerShare: buySol > 0 ? maxBuyer / buySol : 1,
    firstPrice,
    highPrice,
    trades,
  };
}

interface Bounds {
  minAge: number;
  minReal: number;
  minNet: number;
  minRise: number;
  maxRise: number;
  strict: boolean;
}

/** Shared established-curve filter; the filler tier passes looser bounds. */
function signalFlow(slot: number, mint: string, c: Coin, b: Bounds): Flow | null {
  const curve = curves.get(mint);
  if (curve === undefined || curve.complete) return null;
  if (c.createdSlot === null) return null;
  if (slot - c.createdSlot < b.minAge) return null;
  const realSol = curve.realQuote / LAMPORTS;
  if (realSol < b.minReal || realSol > MAX_REAL_SOL) return null;
  if (curve.virtualToken <= 0 || curve.virtualQuote <= 0) return null;
  const price = curve.virtualQuote / curve.virtualToken;
  const f = flowOver(c, slot);
  if (f.trades === 0 || f.firstPrice <= 0 || f.highPrice <= 0) return null;
  if (f.net < b.minNet) return null;
  const rise = price / f.firstPrice - 1;
  if (rise < b.minRise || rise > b.maxRise) return null;
  if (b.strict) {
    if (f.buys < MIN_BUYS || f.buyers < MIN_BUYERS) return null;
    if (f.maxBuyerShare > MAX_BUYER_SHARE) return null;
    if (price < NEAR_HIGH * f.highPrice) return null;
  }
  return f;
}

function onBatch(batch: any): Order[] {
  const slot: number = batch.slot;
  if (firstSlot < 0) firstSlot = slot;
  const txSol = Number(txFeeLamports) / LAMPORTS;

  // Account snapshot first: positions and cash after this batch's fills.
  cashLamports = BigInt(batch.account.cash_lamports);
  positions.clear();
  for (const p of batch.account.positions) {
    const tokens = BigInt(p.token_amount);
    if (tokens > 0n) positions.set(p.mint, { tokens, cost: BigInt(p.cost_lamports) });
  }
  for (const m of batch.marks) {
    const curve = curveOf(m.mint);
    curve.virtualToken = Number(m.virtual_token_reserves);
    curve.virtualQuote = Number(m.virtual_quote_reserves);
    curve.realQuote = Number(m.real_quote_reserves);
  }

  // Fold fills into our own bookkeeping.
  for (const f of batch.fills) {
    pending.delete(f.client_id);
    const c = coinOf(f.mint);
    const h = held.get(f.mint);
    if (f.status === 'filled' && f.side === 'buy') {
      const spent = Number(f.quote_lamports) / LAMPORTS;
      c.boughtSol += spent;
      realizedSol -= spent + txSol;
      if (h !== undefined) h.buyPending = false;
    } else if (f.status === 'filled' && f.side === 'sell') {
      realizedSol += Number(f.quote_lamports) / LAMPORTS - txSol;
      if (c.boughtSol >= MIN_ROUND_TRIP_SOL) c.roundTripped = true;
      if (h !== undefined) {
        h.sellPending = false;
        if (!positions.has(f.mint)) {
          held.delete(f.mint);
          c.lastExitSlot = slot;
        }
      }
    } else {
      if (h !== undefined) {
        if (f.side === 'buy') {
          h.buyPending = false;
          if (!positions.has(f.mint)) {
            held.delete(f.mint);
            c.entries = Math.max(0, c.entries - 1);
          }
        } else {
          h.sellPending = false;
          if (h.sellWasPartial) h.partialDone = false;
        }
      }
      if (f.status === 'failed') realizedSol -= txSol;
    }
  }
  // Positions closed by the harness (curve complete / flatten) just vanish.
  for (const mint of [...held.keys()]) {
    const h = held.get(mint) as Held;
    if (!positions.has(mint) && !h.buyPending) {
      held.delete(mint);
      const c = coinOf(mint);
      c.lastExitSlot = slot;
      if (c.boughtSol >= MIN_ROUND_TRIP_SOL) c.roundTripped = true;
    }
  }

  // Record this batch's events: curve reserves and each coin's tape.
  const touched: string[] = [];
  const touchedSet = new Set<string>();
  for (const e of batch.events) {
    const c = coinOf(e.mint);
    const curve = curveOf(e.mint);
    if (e.event === 'CreateEvent') {
      c.createdSlot = e.slot;
      curve.virtualToken = Number(e.virtual_token_reserves);
      curve.virtualQuote = Number(e.virtual_quote_reserves);
      curve.realQuote = 0;
    } else if (e.event === 'TradeEvent') {
      curve.virtualToken = Number(e.virtual_token_reserves);
      curve.virtualQuote = Number(e.virtual_quote_reserves);
      curve.realQuote = Number(e.real_quote_reserves);
      c.tape.push({
        slot: e.slot,
        buy: e.is_buy,
        sol: Number(e.quote_amount) / LAMPORTS,
        user: e.user,
        price: curve.virtualToken > 0 ? curve.virtualQuote / curve.virtualToken : 0,
      });
      if (c.tape.length > 4000) c.tape.splice(0, c.tape.length - 3000);
    } else if (e.event === 'CompleteEvent') {
      curve.complete = true;
    }
    if (!touchedSet.has(e.mint)) {
      touchedSet.add(e.mint);
      touched.push(e.mint);
    }
  }

  const orders: Order[] = [];
  // Free cash and open slots, net of orders still in flight.
  let freeLamports = cashLamports;
  const committed = new Set<string>(positions.keys());
  for (const o of pending.values()) {
    freeLamports -= txFeeLamports;
    if (o.side === 'buy') {
      freeLamports -= BigInt(o.quote_lamports as string);
      committed.add(o.mint);
    }
  }
  let freeSol = Number(freeLamports) / LAMPORTS;
  let openSlots = maxOpenPositions - committed.size;

  const sendSell = (mint: string, tokens: bigint, partial: boolean): boolean => {
    if (orders.length >= maxOrdersPerBatch || freeSol < txSol) return false;
    const order: Order = {
      side: 'sell',
      client_id: `o${nextOrderId++}`,
      mint,
      token_amount: tokens.toString(),
      max_slippage_bps: 10000, // exits must fill even in a fast drop
    };
    orders.push(order);
    pending.set(order.client_id, order);
    freeSol -= txSol;
    const h = held.get(mint) as Held;
    h.sellPending = true;
    h.sellWasPartial = partial;
    if (partial) h.partialDone = true;
    return true;
  };

  // ---- exits first: freeing a slot matters more than opening a position.
  for (const mint of [...held.keys()].sort()) {
    if (orders.length >= maxOrdersPerBatch) break;
    const h = held.get(mint) as Held;
    const pos = positions.get(mint);
    if (pos === undefined || h.sellPending) continue;
    const curve = curves.get(mint);
    if (curve !== undefined && curve.complete) continue; // harness closes it
    const value = closeValueSol(mint);
    if (value === null) continue;
    const cost = Number(pos.cost) / LAMPORTS;
    if (cost <= 0) continue;
    const ratio = value / cost;
    if (ratio > h.peakRatio) h.peakRatio = ratio;
    const heldSlots = slot - h.openedSlot;

    if (h.filler) {
      if (ratio <= 1 - FILLER_STOP || ratio >= 1 + FILLER_TP || heldSlots >= FILLER_MAX_HOLD_SLOTS) {
        sendSell(mint, pos.tokens, false);
      }
      continue;
    }
    if (ratio <= 1 - HARD_STOP || ratio >= 1 + FULL_TP || heldSlots >= MAX_HOLD_SLOTS) {
      sendSell(mint, pos.tokens, false);
    } else if (h.peakRatio >= TRAIL_ARM && ratio <= h.peakRatio * TRAIL_DROP) {
      sendSell(mint, pos.tokens, false);
    } else if (!h.partialDone && ratio >= 1 + PARTIAL_TP) {
      sendSell(mint, pos.tokens / 2n, true);
    }
  }

  // Estimated net PnL for the loss budget: realized plus open close values.
  let openValue = 0;
  for (const mint of held.keys()) {
    const value = closeValueSol(mint);
    if (value !== null) openValue += value;
  }
  const budgetBlown = realizedSol + openValue < -LOSS_BUDGET_SOL;

  const tryBuy = (mint: string, wantSol: number, filler: boolean): boolean => {
    if (orders.length >= maxOrdersPerBatch || openSlots <= 0) return false;
    if (totalBuys >= MAX_TOTAL_BUYS) return false;
    const curve = curves.get(mint);
    if (curve === undefined || curve.complete) return false;
    const capSol = (curve.realQuote / LAMPORTS) * (maxOrderBps / 10000);
    const amount = Math.min(wantSol, capSol);
    if (amount < MIN_ROUND_TRIP_SOL + 0.0005) return false;
    if (freeSol < amount + txSol) return false;
    const order: Order = {
      side: 'buy',
      client_id: `o${nextOrderId++}`,
      mint,
      quote_lamports: String(Math.floor(amount * LAMPORTS)),
      max_slippage_bps: BUY_SLIP_BPS,
    };
    orders.push(order);
    pending.set(order.client_id, order);
    freeSol -= amount + txSol;
    openSlots -= 1;
    totalBuys += 1;
    held.set(mint, {
      openedSlot: slot,
      filler,
      buyPending: true,
      sellPending: false,
      sellWasPartial: false,
      partialDone: false,
      peakRatio: 1,
    });
    coinOf(mint).entries += 1;
    return true;
  };

  // ---- main entries among coins that traded in this batch, strongest flow first.
  if (!budgetBlown && openSlots > 0) {
    const candidates: { mint: string; net: number }[] = [];
    for (const mint of touched) {
      if (held.has(mint)) continue;
      const c = coinOf(mint);
      if (c.entries >= MAX_ENTRIES_PER_COIN) continue;
      if (slot - c.lastExitSlot < COOLDOWN_SLOTS) continue;
      const f = signalFlow(slot, mint, c, {
        minAge: MIN_AGE_SLOTS,
        minReal: MIN_REAL_SOL,
        minNet: MIN_NET_FLOW_SOL,
        minRise: MIN_RISE,
        maxRise: MAX_RISE,
        strict: true,
      });
      if (f !== null) candidates.push({ mint, net: f.net });
    }
    candidates.sort((a, b) => b.net - a.net || (a.mint < b.mint ? -1 : 1));
    for (const cand of candidates) {
      if (openSlots <= 0) break;
      tryBuy(cand.mint, BUY_SOL, false);
    }
  }

  // ---- filler entries: only when distinct-coin pace lags the guardrail.
  const elapsed = slot - firstSlot;
  let coinsDone = 0;
  for (const c of coins.values()) if (c.roundTripped) coinsDone++;
  const paceNeeded = Math.floor((FILLER_TARGET_COINS * elapsed) / FILLER_HORIZON_SLOTS);
  if (openSlots > 0 && coinsDone + held.size < paceNeeded && coinsDone < FILLER_TARGET_COINS) {
    const candidates: { mint: string; net: number }[] = [];
    for (const mint of touched) {
      if (held.has(mint)) continue;
      const c = coinOf(mint);
      if (c.roundTripped || c.boughtSol >= MIN_ROUND_TRIP_SOL) continue;
      if (slot - c.lastExitSlot < COOLDOWN_SLOTS) continue;
      const f = signalFlow(slot, mint, c, {
        minAge: FILLER_MIN_AGE_SLOTS,
        minReal: FILLER_MIN_REAL_SOL,
        minNet: FILLER_MIN_NET_FLOW_SOL,
        minRise: FILLER_MIN_RISE,
        maxRise: FILLER_MAX_RISE,
        strict: false,
      });
      if (f !== null) candidates.push({ mint, net: f.net });
    }
    candidates.sort((a, b) => b.net - a.net || (a.mint < b.mint ? -1 : 1));
    for (const cand of candidates) {
      if (openSlots <= 0) break;
      if (coinsDone + held.size >= paceNeeded) break;
      tryBuy(cand.mint, FILLER_SOL, true);
    }
  }

  return orders;
}

const rl = createInterface({ input: process.stdin, crlfDelay: Infinity });
for await (const line of rl) {
  if (line.trim() === '') continue;
  const msg = JSON.parse(line);
  if (msg.type === 'hello') {
    cashLamports = BigInt(msg.capital.lamports);
    maxOpenPositions = msg.caps.max_open_positions;
    maxOrdersPerBatch = msg.caps.max_orders_per_batch;
    maxOrderBps = msg.caps.max_order_bps_of_real_reserve;
    txFeeLamports = BigInt(msg.fees.base_fee_lamports) + BigInt(msg.fees.priority_fee_lamports);
  } else if (msg.type === 'batch') {
    const orders = onBatch(msg);
    process.stdout.write(JSON.stringify({ type: 'reply', seq: msg.seq, orders }) + '\n');
  } else if (msg.type === 'done') {
    break;
  }
}
