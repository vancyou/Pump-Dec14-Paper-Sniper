// Pump-Dec14-Paper-Sniper — a launch sniper that pyramids into strength.
// Parameters carried over from the Dec 12 entry: its stress retest favoured
// smaller tickets and a -30% stop, so this entry keeps those settings.
//
// Strategy, tuned against the kit's dev window with a local simulator:
//  - First buys only on very young curves (age <= 3 slots) holding some real
//    SOL, where the creator bought at most 2.5 SOL in the create slot, at
//    most 10 other wallets have bought, and the creator has not sold. The
//    opening ticket is tiny (0.005 SOL, never above the harness cap of 1%
//    of the curve's real reserve) and a fill is refused when the price
//    moved more than 2% during latency.
//  - Adds only into strength: a larger tranche (again capped at 1% of real
//    reserve) once price is at least 20% above the last buy's decision
//    price and at least 5 slots have passed, up to 5 adds. False starts
//    cost only the tiny first ticket; a genuine runner gets real size
//    while it is still climbing.
//  - Whole-position exit on the first trigger: value at 3x cost, value
//    down 30% from cost, a 40% fall from the best value after reaching
//    +20%, 1000 slots held, the creator selling, or 80 slots with no
//    trade. The stop was tightened from -70% after the kit's stress
//    copies showed the dev score leaning on a few coins while most
//    rebuilt windows bled; a later retest (10 rebuilt copies) favoured
//    quartering the first ticket, a -30% stop and at most 5 adds, which
//    improved 9 of 10 copies and cut the median copy's loss by about a
//    third, at some cost to the dev window's score.
//
// Deterministic by construction: no clock, no randomness, no I/O. Maps
// iterate in insertion order over the batch stream, so both graded
// executions emit identical action logs.

import { runBot, type Batch, type BotState, type OrderInput, type Pubkey } from './vendor/makefun-bot.ts';

const BPS = 10_000n;
const SELL_FEE_BPS = 125n; // protocol + creator fee charged on a sell

const CFG = {
  maxAgeSlots: 3, // a first buy must land within 3 slots of CreateEvent
  firstTicket: 5_000_000n, // 0.005 SOL opening ticket
  minTicket: 5_000_000n, // below this a buy is not worth the tx fee
  minRealSol: 300_000_000n, // acceptable real-SOL window at entry
  maxRealSol: 30_000_000_000n,
  maxCreatorBuy: 2_500_000_000n, // creator's create-slot buys, at most
  maxEarlyBuyers: 10, // distinct non-creator buyers before entry, at most
  maxSlippageBps: 200, // refuse a buy whose price jumped >2% in latency
  maxAdds: 5,
  addStepBps: 2_000n, // an add needs >=20% over the last buy's price
  addDelaySlots: 5, // minimum slots between buys on one coin
  addTicket: 2_000_000_000n, // per add, still capped by the 1% rule
  takeProfitBps: 20_000n, // exit at 3x cost
  stopLossBps: 3_000n, // exit at -30% of cost
  trailArmBps: 2_000n, // trailing stop arms at +20%
  trailDropBps: 4_000n, // ...and exits on a 40% fall from the best value
  maxHoldSlots: 1_000, // a curve that has not run within 1000 slots rarely will
  staleSlots: 80, // exit after 80 slots without a single trade on the coin
};

interface TrackedCoin {
  mint: Pubkey;
  createSlot: number;
  creator: Pubkey;
  creatorBuy: bigint;
  buyers: Set<Pubkey>;
  creatorSold: boolean;
  lastTradeSlot: number;
  buysSent: number;
  lastBuyQuote: bigint;
  lastBuyToken: bigint;
  lastBuySlot: number;
  finished: boolean;
  completed: boolean;
}

interface OpenPosition {
  openedSlot: number;
  feesPaid: bigint;
  bestValue: bigint;
  creatorSoldAtOpen: boolean;
}

/** Net lamports a sell of `tokens` returns against reserves (quote, token), after curve fees. */
function sellValue(tokens: bigint, quote: bigint, token: bigint): bigint {
  if (tokens <= 0n || token <= 0n) return 0n;
  const gross = (tokens * quote) / (token + tokens);
  const fee = (gross * SELL_FEE_BPS + BPS - 1n) / BPS;
  return gross - fee;
}

const tracked = new Map<Pubkey, TrackedCoin>();
const openPositions = new Map<Pubkey, OpenPosition>();
const exitPending = new Set<Pubkey>();

function ingestEvents(batch: Batch): void {
  for (const event of batch.events) {
    if (event.event === 'CreateEvent') {
      tracked.set(event.mint, {
        mint: event.mint,
        createSlot: event.slot,
        creator: event.creator,
        creatorBuy: 0n,
        buyers: new Set(),
        creatorSold: false,
        lastTradeSlot: event.slot,
        buysSent: 0,
        lastBuyQuote: 0n,
        lastBuyToken: 1n,
        lastBuySlot: 0,
        finished: false,
        completed: false,
      });
      continue;
    }
    const coin = tracked.get(event.mint);
    if (coin === undefined) continue;
    if (event.event === 'TradeEvent') {
      coin.lastTradeSlot = event.slot;
      const fromCreator = event.user === coin.creator;
      if (event.is_buy) {
        if (fromCreator && event.slot === coin.createSlot) coin.creatorBuy += BigInt(event.sol_amount);
        else if (!fromCreator) coin.buyers.add(event.user);
      } else if (fromCreator) {
        coin.creatorSold = true;
      }
    } else {
      coin.completed = true;
      coin.finished = true;
    }
  }
}

function hasPending(state: BotState, mint: Pubkey, side: 'buy' | 'sell'): boolean {
  for (const pending of state.pending.values()) {
    if (pending.order.mint === mint && pending.order.side === side) return true;
  }
  return false;
}

function onBatch(state: BotState, batch: Batch): OrderInput[] {
  ingestEvents(batch);
  const orders: OrderInput[] = [];
  const orderCap = state.hello.caps.max_orders_per_batch;
  const fee = state.txFeeLamports();
  const markByMint = new Map<Pubkey, { quote: bigint; token: bigint }>();
  for (const mark of batch.marks) {
    markByMint.set(mark.mint, {
      quote: BigInt(mark.virtual_quote_reserves),
      token: BigInt(mark.virtual_token_reserves),
    });
  }

  // Fold fills into the cost basis: every tx fee actually paid counts.
  for (const fill of batch.fills) {
    if (fill.client_id.startsWith('_')) {
      openPositions.delete(fill.mint);
      exitPending.delete(fill.mint);
      continue;
    }
    const existing = openPositions.get(fill.mint);
    if (fill.status !== 'rejected' && existing !== undefined) {
      existing.feesPaid += BigInt(fill.tx_fee_lamports);
    }
    if (fill.side === 'buy' && fill.status === 'filled' && existing === undefined) {
      openPositions.set(fill.mint, {
        openedSlot: fill.slot,
        feesPaid: BigInt(fill.tx_fee_lamports),
        bestValue: 0n,
        creatorSoldAtOpen: tracked.get(fill.mint)?.creatorSold ?? false,
      });
    }
  }
  for (const mint of [...exitPending]) {
    if (!hasPending(state, mint, 'sell')) exitPending.delete(mint);
  }
  for (const mint of [...openPositions.keys()]) {
    const stillOpen =
      state.positions.has(mint) || exitPending.has(mint) || hasPending(state, mint, 'buy');
    if (!stillOpen) openPositions.delete(mint);
  }

  // Exits run first, so a reply never spends cash a sell is about to free.
  for (const [mint, position] of state.positions) {
    if (orders.length >= orderCap) break;
    if (exitPending.has(mint)) continue;
    const coin = tracked.get(mint);
    let held = openPositions.get(mint);
    if (held === undefined) {
      held = {
        openedSlot: state.slot,
        feesPaid: fee,
        bestValue: 0n,
        creatorSoldAtOpen: coin?.creatorSold ?? false,
      };
      openPositions.set(mint, held);
    }
    let mark = markByMint.get(mint);
    if (mark === undefined) {
      const curveState = state.curves.get(mint);
      if (curveState === undefined) continue;
      mark = { quote: curveState.virtual_quote_reserves, token: curveState.virtual_token_reserves };
    }
    const netValue = sellValue(position.token_amount, mark.quote, mark.token) - fee;
    const costBasis = position.cost_lamports + held.feesPaid;
    if (netValue > held.bestValue) held.bestValue = netValue;
    let shouldExit = state.slot - held.openedSlot >= CFG.maxHoldSlots;
    if (costBasis > 0n) {
      const hitTarget = netValue * BPS >= costBasis * (BPS + CFG.takeProfitBps);
      const hitStop = netValue * BPS <= costBasis * (BPS - CFG.stopLossBps);
      const hitTrail =
        held.bestValue * BPS >= costBasis * (BPS + CFG.trailArmBps) &&
        netValue * BPS <= held.bestValue * (BPS - CFG.trailDropBps);
      shouldExit = shouldExit || hitTarget || hitStop || hitTrail;
    }
    if (coin !== undefined) {
      if (coin.creatorSold && !held.creatorSoldAtOpen) shouldExit = true;
      if (state.slot - coin.lastTradeSlot >= CFG.staleSlots) shouldExit = true;
    }
    if (!shouldExit) continue;
    orders.push({ side: 'sell', mint, token_amount: position.token_amount, max_slippage_bps: 10_000 });
    exitPending.add(mint);
    if (coin !== undefined) coin.finished = true;
  }

  // Entries and pyramid adds.
  let freeCash = state.freeCashLamports() - fee * BigInt(orders.length);
  let openCount = state.committedPositionCount();
  for (const coin of tracked.values()) {
    if (orders.length >= orderCap) break;
    if (coin.finished || coin.completed) continue;
    const ageSlots = state.slot - coin.createSlot;
    const isAdd = coin.buysSent > 0;
    if (!isAdd && ageSlots > CFG.maxAgeSlots) {
      coin.finished = true;
      continue;
    }
    if (isAdd) {
      if (coin.buysSent > CFG.maxAdds) continue;
      if (!state.positions.has(coin.mint) || exitPending.has(coin.mint)) continue;
      if (hasPending(state, coin.mint, 'buy')) continue;
    } else if (openCount >= state.hello.caps.max_open_positions) {
      continue;
    }
    const curve = state.curves.get(coin.mint);
    if (curve === undefined || curve.complete) continue;
    if (coin.creatorSold) {
      if (!isAdd) coin.finished = true;
      continue;
    }
    const quoteRes = curve.virtual_quote_reserves;
    const tokenRes = curve.virtual_token_reserves;

    if (isAdd) {
      // Pyramid into strength only: price at least 20% over the last buy.
      if (state.slot - coin.lastBuySlot < CFG.addDelaySlots) continue;
      const strongEnough =
        quoteRes * coin.lastBuyToken * BPS >= coin.lastBuyQuote * tokenRes * (BPS + CFG.addStepBps);
      if (!strongEnough) continue;
      const capAmount = state.maxBuyLamports(coin.mint);
      const ticket = CFG.addTicket < capAmount ? CFG.addTicket : capAmount;
      if (ticket < CFG.minTicket || freeCash < ticket + fee * 6n) continue;
      orders.push({ side: 'buy', mint: coin.mint, quote_lamports: ticket, max_slippage_bps: CFG.maxSlippageBps });
      freeCash -= ticket + fee;
      coin.buysSent += 1;
      coin.lastBuyQuote = quoteRes;
      coin.lastBuyToken = tokenRes;
      coin.lastBuySlot = state.slot;
      continue;
    }

    // First buy: the rug filter.
    const realQuote = curve.real_quote_reserves;
    if (realQuote < CFG.minRealSol || realQuote > CFG.maxRealSol) continue;
    if (coin.creatorBuy > CFG.maxCreatorBuy) continue;
    if (coin.buyers.size > CFG.maxEarlyBuyers) continue;
    const capAmount = state.maxBuyLamports(coin.mint);
    const ticket = CFG.firstTicket < capAmount ? CFG.firstTicket : capAmount;
    if (ticket < CFG.minTicket) continue;
    if (freeCash < ticket + fee * 6n) continue;
    orders.push({ side: 'buy', mint: coin.mint, quote_lamports: ticket, max_slippage_bps: CFG.maxSlippageBps });
    freeCash -= ticket + fee;
    coin.buysSent += 1;
    coin.lastBuyQuote = quoteRes;
    coin.lastBuyToken = tokenRes;
    coin.lastBuySlot = state.slot;
    openCount += 1;
  }
  return orders;
}

await runBot({ onBatch });
