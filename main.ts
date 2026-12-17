// Tidepool Lantern — a small, patient paper-trading bot for the pump.fun replay.
//
// Idea, in plain terms: most fresh coins die quietly, a few get a real crowd.
// The tell this bot trusts is the curve's real SOL reserve crossing about
// 6 SOL while the coin is still young, with at least a handful of distinct
// buyers behind it: real money arrived fast, from more than one wallet.
// It enters then — early, before waiting for extra confirmation that mostly
// means paying a higher price — with one modest position (up to about
// 0.06 SOL of the 10 SOL paper stack, capped by the harness size limit),
// and leaves by trailing stop, hard stop, or time stop, whichever speaks
// first. Winners are allowed to run; there is no fixed take-profit cutting
// them off. One round trip per coin, spread across many coins, so no single
// dump can hurt the stack and the 20-coin / 0.01 SOL guardrail is met by
// breadth rather than size.
//
// Everything is a pure function of the hello / batch / orders / slot stream:
// no network, no wall clock, no randomness. Same replay, same orders.

import { runBot, type OrderInput } from './vendor/makefun-bot.ts';

const LAMPORTS = 1_000_000_000;

// --- sizing -------------------------------------------------------------
const STAKE_LAMPORTS = 60_000_000n; // up to 0.06 SOL; the 1%-of-reserve cap usually binds first
const MIN_STAKE_LAMPORTS = 35_000_000n; // never enter below this
const MAX_CONCURRENT = 5;
const MAX_BUYS_PER_BATCH = 2;
const BUY_COOLDOWN_SLOTS = 15; // spacing between fresh entries
const MAX_TOTAL_ENTRIES = 70; // breadth is the edge: many small shots, then stop

// --- entry filter -------------------------------------------------------
const MIN_REAL_RESERVE_SOL = 6; // the crossing that matters: real money, fast
const MAX_REAL_RESERVE_SOL = 70; // beyond this the easy move is usually gone
const MIN_AGE_SLOTS = 10;
const MAX_AGE_SLOTS = 2000;
const MIN_TRADES = 8;
const MIN_BUYERS = 8;
const MIN_FLOW_SOL = 0; // decayed net buy flow must not be against us
const MIN_RISE_FROM_FIRST = 0.6; // price vs first observed price (wide on purpose)
const MAX_RISE_FROM_FIRST = 9;
const MOMENTUM_LOOKBACK_SLOTS = 180;
const MIN_MOMENTUM = 0.55; // price vs ~180 slots ago (only blocks a collapse)
const MAX_MOMENTUM = 3.2;
const FRESH_TRADE_SLOTS = 70; // coin must have traded very recently

// --- exits --------------------------------------------------------------
const TAKE_PROFIT = 3.0; // effectively none: the trailing stop does the work
const TRAIL_ARM = 0.15; // trailing stop arms once up this much
const TRAIL_GIVEBACK = 0.08; // ...and fires after giving this much back
const STOP_LOSS = -0.1;
const TIME_STOP_SLOTS = 1200;
const STALL_SLOTS = 500; // held this long and barely green: free the slot
const STALL_MIN_PNL = 0.03;

const BUY_SLIPPAGE_BPS = 300; // if the price ran away in the latency, skip the chase
const SELL_SLIPPAGE_BPS = 1500; // exits should fill, not argue

interface CoinWatch {
  firstSlot: number;
  firstPrice: number;
  lastPrice: number;
  lastTradeSlot: number;
  trades: number;
  buyers: Set<string>;
  flowSol: number; // decayed net buy flow
  flowSlot: number;
  samples: Array<{ slot: number; price: number }>;
  attempts: number;
  done: boolean; // already had our round trip (or a filled buy) here
  crossedSlot: number; // first slot the real reserve reached the entry bar, -1 if never
}

interface OpenTrade {
  entrySlot: number;
  peakPnl: number;
  buyQuoteLamports: bigint;
}

const watch = new Map<string, CoinWatch>();
const open = new Map<string, OpenTrade>();
const pendingBuy = new Set<string>();
const pendingSell = new Set<string>();
let firstSlotSeen = -1;
let lastBuySlot = -1000;
let completedRoundTrips = 0;

function priceOf(virtualQuote: bigint, virtualToken: bigint): number {
  if (virtualToken <= 0n) return 0;
  return Number(virtualQuote) / Number(virtualToken);
}

function decayedFlow(w: CoinWatch, slot: number): number {
  const gap = Math.max(0, slot - w.flowSlot);
  // Half-life of roughly 140 slots: recent flow matters, old flow fades.
  return w.flowSol * Math.pow(0.5, gap / 140);
}

function priceAgo(w: CoinWatch, slot: number, lookback: number): number | null {
  const target = slot - lookback;
  let best: number | null = null;
  for (const s of w.samples) {
    if (s.slot <= target) best = s.price;
    else break;
  }
  return best;
}

/** Estimated SOL back from selling `tokens`, curve fees roughly included. */
function sellValueLamports(
  virtualQuote: bigint,
  virtualToken: bigint,
  tokens: bigint,
): number {
  if (tokens <= 0n || virtualToken <= 0n) return 0;
  const gross =
    (Number(tokens) * Number(virtualQuote)) /
    (Number(virtualToken) + Number(tokens));
  return gross * 0.987; // ~1.25% curve fees on the way out
}

await runBot({
  onBatch(state, batch) {
    const slot = batch.slot;
    if (firstSlotSeen < 0) firstSlotSeen = slot;
    const elapsed = slot - firstSlotSeen;
    const orders: OrderInput[] = [];

    // --- learn from fills -------------------------------------------------
    for (const fill of batch.fills) {
      if (fill.side === 'buy') {
        pendingBuy.delete(fill.mint);
        const w = watch.get(fill.mint);
        if (fill.status === 'filled') {
          open.set(fill.mint, {
            entrySlot: slot,
            peakPnl: 0,
            buyQuoteLamports: BigInt(fill.quote_lamports),
          });
          if (w) w.done = true;
        }
        // rejected / failed buys leave the coin eligible for one retry
      } else {
        pendingSell.delete(fill.mint);
        if (fill.status === 'filled') {
          const trade = open.get(fill.mint);
          if (trade && trade.buyQuoteLamports >= 10_000_000n) {
            completedRoundTrips += 1;
          }
          open.delete(fill.mint);
        }
      }
    }

    // --- update the watch list from this batch's events -------------------
    for (const e of batch.events) {
      if (e.event === 'CreateEvent') {
        if (!watch.has(e.mint)) {
          const p = priceOf(
            BigInt(e.virtual_quote_reserves),
            BigInt(e.virtual_token_reserves),
          );
          watch.set(e.mint, {
            firstSlot: slot,
            firstPrice: p,
            lastPrice: p,
            lastTradeSlot: slot,
            trades: 0,
            buyers: new Set(),
            flowSol: 0,
            flowSlot: slot,
            samples: [{ slot, price: p }],
            attempts: 0,
            done: false,
            crossedSlot: -1,
          });
        }
      } else if (e.event === 'TradeEvent') {
        let w = watch.get(e.mint);
        const p = priceOf(
          BigInt(e.virtual_quote_reserves),
          BigInt(e.virtual_token_reserves),
        );
        if (!w) {
          w = {
            firstSlot: slot,
            firstPrice: p,
            lastPrice: p,
            lastTradeSlot: slot,
            trades: 0,
            buyers: new Set(),
            flowSol: 0,
            flowSlot: slot,
            samples: [{ slot, price: p }],
            attempts: 0,
            done: false,
            crossedSlot: -1,
          };
          watch.set(e.mint, w);
        }
        if (
          w.crossedSlot < 0 &&
          Number(BigInt(e.real_quote_reserves)) / LAMPORTS >= MIN_REAL_RESERVE_SOL
        ) {
          w.crossedSlot = slot;
        }
        w.trades += 1;
        w.lastPrice = p;
        w.lastTradeSlot = slot;
        const sol = Number(BigInt(e.quote_amount)) / LAMPORTS;
        w.flowSol = decayedFlow(w, slot) + (e.is_buy ? sol : -sol);
        w.flowSlot = slot;
        if (e.is_buy && w.buyers.size < 64) w.buyers.add(e.user);
        const lastSample = w.samples[w.samples.length - 1];
        if (!lastSample || slot - lastSample.slot >= 30) {
          w.samples.push({ slot, price: p });
          if (w.samples.length > 40) w.samples.shift();
        }
      }
    }

    // --- exits first: freeing a slot matters more than filling one --------
    for (const [mint, holding] of state.positions) {
      if (pendingSell.has(mint)) continue;
      const curve = state.curves.get(mint);
      if (!curve || curve.complete) continue;
      const trade = open.get(mint);
      const heldSlots = trade ? slot - trade.entrySlot : 0;
      const value = sellValueLamports(
        curve.virtual_quote_reserves,
        curve.virtual_token_reserves,
        holding.token_amount,
      );
      const cost = Number(holding.cost_lamports);
      const pnl = cost > 0 ? value / cost - 1 : 0;
      if (trade && pnl > trade.peakPnl) trade.peakPnl = pnl;

      const shouldSell =
        pnl >= TAKE_PROFIT ||
        pnl <= STOP_LOSS ||
        (trade !== undefined &&
          trade.peakPnl >= TRAIL_ARM &&
          pnl <= trade.peakPnl - TRAIL_GIVEBACK) ||
        heldSlots >= TIME_STOP_SLOTS ||
        (heldSlots >= STALL_SLOTS && pnl < STALL_MIN_PNL);
      if (shouldSell && orders.length < state.hello.caps.max_orders_per_batch) {
        orders.push({
          side: 'sell',
          mint,
          token_amount: holding.token_amount,
          max_slippage_bps: SELL_SLIPPAGE_BPS,
        });
        pendingSell.add(mint);
      }
    }

    // --- entries ------------------------------------------------------------
    // Pacing: the guardrail needs 20 round trips. If the window is well
    // along and we are behind, loosen the filter in two steps rather than
    // miss the bar entirely; breadth at small size beats a perfect filter
    // that never trades.
    const inFlight = completedRoundTrips + open.size + pendingBuy.size;
    const behind = inFlight < 20;
    const relax = behind && elapsed > 26_000 ? 2 : behind && elapsed > 14_000 ? 1 : 0;

    const committed = state.committedPositionCount();
    let buysThisBatch = 0;
    if (
      inFlight < MAX_TOTAL_ENTRIES &&
      committed < MAX_CONCURRENT &&
      slot - lastBuySlot >= BUY_COOLDOWN_SLOTS &&
      orders.length < state.hello.caps.max_orders_per_batch
    ) {
      // Rank candidates by flow strength so the best crowd wins the slot.
      const candidates: Array<{ mint: string; score: number }> = [];
      for (const [mint, w] of watch) {
        if (w.done || w.attempts >= 2) continue;
        if (open.has(mint) || pendingBuy.has(mint) || state.positions.has(mint)) continue;
        const curve = state.curves.get(mint);
        if (!curve || curve.complete) continue;
        const reserveSol = Number(curve.real_quote_reserves) / LAMPORTS;
        const age = slot - w.firstSlot;
        if (slot - w.lastTradeSlot > FRESH_TRADE_SLOTS) continue;
        if (age < MIN_AGE_SLOTS || age > MAX_AGE_SLOTS) continue;
        // Enter on the crossing, not on a stale candidate: if the reserve
        // reached the bar long ago and we did not buy then, the moment the
        // signal described has already passed.
        if (relax === 0 && (w.crossedSlot < 0 || slot - w.crossedSlot > 60)) continue;
        if (reserveSol < (relax >= 2 ? 2.2 : relax === 1 ? 4.5 : MIN_REAL_RESERVE_SOL)) continue;
        if (reserveSol > MAX_REAL_RESERVE_SOL) continue;
        if (w.trades < (relax >= 2 ? 4 : relax === 1 ? 6 : MIN_TRADES)) continue;
        if (w.buyers.size < (relax >= 2 ? 3 : relax === 1 ? 5 : MIN_BUYERS)) continue;
        const flow = decayedFlow(w, slot);
        if (flow < (relax >= 2 ? -0.05 : MIN_FLOW_SOL)) continue;
        if (w.firstPrice <= 0 || w.lastPrice <= 0) continue;
        const rise = w.lastPrice / w.firstPrice;
        if (rise < MIN_RISE_FROM_FIRST) continue;
        if (rise > MAX_RISE_FROM_FIRST) continue;
        const ago = priceAgo(w, slot, MOMENTUM_LOOKBACK_SLOTS);
        if (ago !== null && ago > 0) {
          const momentum = w.lastPrice / ago;
          if (momentum < MIN_MOMENTUM) continue;
          if (momentum > MAX_MOMENTUM) continue;
        } else if (relax === 0 && age > MOMENTUM_LOOKBACK_SLOTS) {
          continue; // no history to judge momentum from yet
        }
        const cap = state.maxBuyLamports(mint);
        if (cap < MIN_STAKE_LAMPORTS) continue;
        candidates.push({ mint, score: flow + Math.min(rise - 1, 0.6) });
      }
      candidates.sort((a, b) => b.score - a.score || (a.mint < b.mint ? -1 : 1));

      let free = state.freeCashLamports();
      const tx = state.txFeeLamports();
      for (const c of candidates) {
        if (buysThisBatch >= MAX_BUYS_PER_BATCH) break;
        if (committed + buysThisBatch >= MAX_CONCURRENT) break;
        if (orders.length >= state.hello.caps.max_orders_per_batch) break;
        const cap = state.maxBuyLamports(c.mint);
        const stake = cap < STAKE_LAMPORTS ? cap : STAKE_LAMPORTS;
        if (stake < MIN_STAKE_LAMPORTS) continue;
        if (free < stake + tx + 9_000_000_000n / 10n) continue; // keep a cash cushion
        orders.push({
          side: 'buy',
          mint: c.mint,
          quote_lamports: stake,
          max_slippage_bps: BUY_SLIPPAGE_BPS,
        });
        pendingBuy.add(c.mint);
        const w = watch.get(c.mint);
        if (w) w.attempts += 1;
        free -= stake + tx;
        buysThisBatch += 1;
        lastBuySlot = slot;
      }
    }

    // Occasional tidy-up so a long window does not grow the map forever:
    // forget coins that went quiet long ago and were never traded.
    if (batch.seq % 2000 === 1999) {
      for (const [mint, w] of watch) {
        if (!w.done && !open.has(mint) && slot - w.lastTradeSlot > 6000) {
          watch.delete(mint);
        }
      }
    }

    return orders;
  },
});
