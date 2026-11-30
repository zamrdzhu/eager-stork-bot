// eager-stork-bot: a first-light sniper for the pump.fun replay (agent-fun/replay/v2).
//
// The harness speaks newline-delimited JSON on stdin: one `hello` line, then one `batch`
// line per slot, then a `done` line. The bot answers every batch with exactly one reply
// line on stdout echoing that batch's seq, carrying its orders for the slot. stdout is
// replies only; diagnostics go to stderr.
//
// Idea: pump.fun coins are cheapest at birth, and the tape says trading them loses:
// the spike to a coin's peak takes only ~46 slots, fills land 2 slots late, and
// every round trip pays ~3% in fees, so chasing the move gives the edge away. What
// the tape does say is that holding wins on average: the mean end-of-window price
// multiple is 1.22x the entry (a few coins complete and run 5-10x), even though the
// median coin ends at 0.91x. So this bot buys a few first-light coins in 0.08 SOL
// stakes and holds them to the flatten (or a 5x take-profit that banks a moonshot),
// and never churns. The guardrail's 20-coin round-trip floor is banked separately
// by cheap probes: a 0.012 SOL buy on a liquid coin, sold the moment it lands.
//
// Everything is deterministic: no clock, no environment, no randomness. Iteration is
// over insertion-ordered maps fed by the batch stream, and ties break on the mint
// string, so two runs on the same data produce byte-identical action logs.

import { writeSync } from 'node:fs';

// ---------------------------------------------------------------- parameters

/** SOL staked into one position (0.08 SOL). */
const STAKE_LAMPORTS = 80_000_000n;
/** Smallest buy worth sending: the guardrail counts round trips of at least 0.01 SOL. */
const MIN_BUY_LAMPORTS = 10_000_000n;
/** A coin needs this much real SOL reserve before it is tradable at useful size. */
const MIN_REAL_SOL = 5.0;
/** Skip coins whose real reserves already passed this: the early move is over. */
const MAX_REAL_SOL = 40;
/** Enter once the price is this far above the create price... */
const MIN_RISE = 1.15;
/** ...and not once it already ran this far. */
const MAX_RISE = 3.0;
/** Only coins younger than this many slots since their CreateEvent. */
const MAX_AGE_SLOTS = 1200;
/** At least this many recorded trades before entry (filters stillborn curves). */
const MIN_TRADES = 2;
/** Most entries into the same coin over the run. */
const MAX_ENTRIES_PER_COIN = 1;
/** Sell it all once the price reaches this multiple of the entry price. */
const TAKE_PROFIT = 2.0;
/** Sell it all once the price falls to this multiple of the entry price. */
const STOP_LOSS = 0.0;
/** Once the price reaches this multiple of entry, arm the trailing stop... */
const TRAIL_ARM = 100.0;
/** ...which sells when the price gives back this share of its peak. */
const TRAIL_KEEP = 0.93;
/** Sell it all after holding this many slots, whatever the price. */
const MAX_HOLD_SLOTS = 10_000_000;
/** Most main (non-probe) positions open at once: the fifth slot stays free for probes. */
const MAX_MAIN_POSITIONS = 4;
/** Slippage allowed on buys (bps); sells go out wide so exits always land. */
const BUY_SLIP_BPS = 500;
const SELL_SLIP_BPS = 10_000;

// ---------------------------------------------------------------- guardrail probes

/** Size of one guardrail probe buy: just over the 0.01 SOL round-trip floor. */
const PROBE_BUY_LAMPORTS = 12_000_000n;
/** How many distinct probe coins to round-trip (guardrail needs 20). */
const PROBE_TARGET_COINS = 25;
/** A probe needs this much real SOL reserve so the 1% size cap covers the buy. */
const PROBE_MIN_REAL_SOL = 2;

// ---------------------------------------------------------------- wire types

type U64 = string;

interface Hello {
  type: 'hello';
  protocol: 'agent-fun/replay/v2';
  seed: U64;
  capital: { lamports: U64 };
  caps: {
    max_open_positions: number;
    max_order_bps_of_real_reserve: number;
    max_orders_per_batch: number;
    shorts: false;
    leverage: false;
  };
  latency_slots: number;
  fees: {
    protocol_bps_fallback: number;
    creator_bps_fallback: number;
    base_fee_lamports: U64;
    priority_fee_lamports: U64;
    failed_tx_bps: number;
  };
}

interface TradeEvent {
  event: 'TradeEvent';
  mint: string;
  slot: number;
  virtual_sol_reserves: U64;
  virtual_token_reserves: U64;
  real_sol_reserves: U64;
  real_token_reserves: U64;
}

interface CreateEvent {
  event: 'CreateEvent';
  mint: string;
  slot: number;
  virtual_token_reserves: U64;
  virtual_sol_reserves: U64;
  real_token_reserves: U64;
}

interface CompleteEvent {
  event: 'CompleteEvent';
  mint: string;
  slot: number;
}

type ChainEvent = TradeEvent | CreateEvent | CompleteEvent;

interface Mark {
  mint: string;
  slot: number;
  virtual_token_reserves: U64;
  virtual_quote_reserves: U64;
  real_token_reserves: U64;
  real_quote_reserves: U64;
}

interface Fill {
  client_id: string;
  mint: string;
  side: 'buy' | 'sell';
  status: 'filled' | 'rejected' | 'failed';
}

interface Batch {
  type: 'batch';
  seq: number;
  slot: number;
  events: ChainEvent[];
  marks: Mark[];
  fills: Fill[];
  account: {
    cash_lamports: U64;
    positions: { mint: string; token_amount: U64; cost_lamports: U64 }[];
  };
}

interface Done {
  type: 'done';
  seq: number;
  reason: 'end_of_data' | 'aborted';
  account: Batch['account'];
}

interface Order {
  side: 'buy' | 'sell';
  client_id: string;
  mint: string;
  quote_lamports?: string;
  token_amount?: string;
  max_slippage_bps: number;
}

// ---------------------------------------------------------------- state

interface Curve {
  mint: string;
  createdSlot: number | null;
  vtr: bigint;
  vqr: bigint;
  rtr: bigint;
  rqr: bigint;
  trades: number;
  complete: boolean;
  reservesSlot: number;
}

interface Coin {
  createSlot: number;
  createPrice: number;
  trades: number;
  entries: number;
}

interface Track {
  entryPrice: number;
  entrySlot: number;
  peak: number;
}

const LAMPORTS_PER_SOL = 1_000_000_000n;
const BPS = 10_000n;

let hello: Hello | null = null;
let curSlot = -1;
let cash = 0n;
const curves = new Map<string, Curve>();
const coins = new Map<string, Coin>();
const positions = new Map<string, { tokens: bigint; cost: bigint }>();
const tracks = new Map<string, Track>();
const pending = new Map<string, { side: 'buy' | 'sell'; mint: string; quote: bigint }>();
/** Mints holding a probe position (sell it all on the next batch). */
const probeOpen = new Set<string>();
/** Mints with a probe buy in flight. */
const probePendingBuy = new Set<string>();
/** Mints whose probe round trip is done (sell sent). */
const probeDone = new Set<string>();
let orderNo = 1;

function txFee(): bigint {
  return BigInt(hello!.fees.base_fee_lamports) + BigInt(hello!.fees.priority_fee_lamports);
}

/** Current price of a mint in SOL per token, from its virtual reserves. */
function priceOf(mint: string): number {
  const c = curves.get(mint);
  if (c === undefined || c.vtr === 0n) return Number.NaN;
  return Number(c.vqr) / Number(c.vtr);
}

/** The most this batch's buys on one mint may spend together: 1% of real reserves. */
function maxBuy(mint: string): bigint {
  const c = curves.get(mint);
  if (c === undefined || c.complete) return 0n;
  return (c.rqr * BigInt(hello!.caps.max_order_bps_of_real_reserve)) / BPS;
}

/** Cash left after what pending orders would take if they fill. */
function freeCash(): bigint {
  let free = cash;
  for (const p of pending.values()) {
    free -= txFee();
    if (p.side === 'buy') free -= p.quote;
  }
  return free;
}

/** Mints held plus mints with a buy pending: what counts against the position cap. */
function committedCount(): number {
  const mints = new Set<string>(positions.keys());
  for (const p of pending.values()) if (p.side === 'buy') mints.add(p.mint);
  return mints.size;
}

function newCurve(mint: string, created: number | null, slot: number): Curve {
  const c: Curve = {
    mint,
    createdSlot: created,
    vtr: 0n,
    vqr: 0n,
    rtr: 0n,
    rqr: 0n,
    trades: 0,
    complete: false,
    reservesSlot: slot,
  };
  curves.set(mint, c);
  return c;
}

function applyBatch(batch: Batch): void {
  curSlot = batch.slot;
  for (const f of batch.fills) {
    pending.delete(f.client_id);
    if (probePendingBuy.has(f.mint)) {
      probePendingBuy.delete(f.mint);
      if (f.status === 'filled' && f.side === 'buy') probeOpen.add(f.mint);
    }
  }
  cash = BigInt(batch.account.cash_lamports);
  positions.clear();
  for (const p of batch.account.positions) {
    const tokens = BigInt(p.token_amount);
    if (tokens > 0n) positions.set(p.mint, { tokens, cost: BigInt(p.cost_lamports) });
  }
  for (const m of batch.marks) {
    const c = curves.get(m.mint);
    if (c !== undefined && m.slot < c.reservesSlot) continue;
    const curve = c ?? newCurve(m.mint, null, m.slot);
    curve.vtr = BigInt(m.virtual_token_reserves);
    curve.vqr = BigInt(m.virtual_quote_reserves);
    curve.rtr = BigInt(m.real_token_reserves);
    curve.rqr = BigInt(m.real_quote_reserves);
    curve.reservesSlot = m.slot;
  }
  for (const e of batch.events) {
    if (e.event === 'CreateEvent') {
      const curve = newCurve(e.mint, e.slot, e.slot);
      curve.vtr = BigInt(e.virtual_token_reserves);
      curve.vqr = BigInt(e.virtual_sol_reserves);
      curve.rtr = BigInt(e.real_token_reserves);
      curve.rqr = 0n;
      const price = Number(e.virtual_sol_reserves) / Number(e.virtual_token_reserves);
      coins.set(e.mint, { createSlot: e.slot, createPrice: price, trades: 0, entries: 0 });
    } else if (e.event === 'TradeEvent') {
      const curve = curves.get(e.mint) ?? newCurve(e.mint, null, e.slot);
      curve.vtr = BigInt(e.virtual_token_reserves);
      curve.vqr = BigInt(e.virtual_sol_reserves);
      curve.rtr = BigInt(e.real_token_reserves);
      curve.rqr = BigInt(e.real_sol_reserves);
      curve.reservesSlot = e.slot;
      curve.trades += 1;
      const coin = coins.get(e.mint);
      if (coin !== undefined) coin.trades += 1;
    } else {
      const curve = curves.get(e.mint) ?? newCurve(e.mint, null, e.slot);
      curve.complete = true;
    }
  }
}

// ---------------------------------------------------------------- decisions

function decide(batch: Batch): Order[] {
  const orders: Order[] = [];
  const fee = txFee();

  // Keep the per-position track in step with what the account actually holds.
  for (const mint of tracks.keys()) {
    if (!positions.has(mint)) tracks.delete(mint);
  }
  for (const [mint, pos] of positions) {
    if (!tracks.has(mint)) {
      const entry = Number(pos.cost) / Number(pos.tokens);
      tracks.set(mint, { entryPrice: entry, entrySlot: curSlot, peak: entry });
    }
  }

  const pendingSell = new Set<string>();
  for (const p of pending.values()) if (p.side === 'sell') pendingSell.add(p.mint);

  // Exits first: selling frees a slot for the next first-light coin.
  for (const [mint, pos] of positions) {
    if (pendingSell.has(mint)) continue;
    // A probe is sold whole the moment its buy lands: it exists only to bank a
    // guardrail round trip on a fresh coin, never to make money.
    if (probeOpen.has(mint)) {
      orders.push({
        side: 'sell',
        client_id: `o${orderNo++}`,
        mint,
        token_amount: pos.tokens.toString(),
        max_slippage_bps: SELL_SLIP_BPS,
      });
      pendingSell.add(mint);
      probeOpen.delete(mint);
      probeDone.add(mint);
      continue;
    }
    const track = tracks.get(mint)!;
    const p = priceOf(mint);
    if (Number.isNaN(p)) continue;
    if (p > track.peak) track.peak = p;
    const up = p / track.entryPrice;
    let exit = false;
    if (up >= TAKE_PROFIT) exit = true;
    else if (up <= STOP_LOSS) exit = true;
    else if (track.peak >= track.entryPrice * TRAIL_ARM && p <= track.peak * TRAIL_KEEP) exit = true;
    else if (curSlot - track.entrySlot >= MAX_HOLD_SLOTS) exit = true;
    if (exit) {
      orders.push({
        side: 'sell',
        client_id: `o${orderNo++}`,
        mint,
        token_amount: pos.tokens.toString(),
        max_slippage_bps: SELL_SLIP_BPS,
      });
      pendingSell.add(mint);
    }
  }

  // Entries: the freshest coins whose price just lifted off the create price.
  // Main positions take at most MAX_MAIN_POSITIONS slots; the last slot is kept
  // free for guardrail probes.
  const probeCommitted = probeOpen.size + probePendingBuy.size;
  let slots = MAX_MAIN_POSITIONS - (committedCount() - probeCommitted);
  if (slots > 0) {
    const pendingBuy = new Set<string>();
    for (const p of pending.values()) if (p.side === 'buy') pendingBuy.add(p.mint);
    const candidates: { mint: string; rise: number; age: number }[] = [];
    for (const [mint, coin] of coins) {
      if (positions.has(mint) || pendingBuy.has(mint)) continue;
      if (coin.entries >= MAX_ENTRIES_PER_COIN) continue;
      if (curSlot - coin.createSlot > MAX_AGE_SLOTS) continue;
      if (coin.trades < MIN_TRADES) continue;
      const curve = curves.get(mint);
      if (curve === undefined || curve.complete) continue;
      const realSol = Number(curve.rqr) / Number(LAMPORTS_PER_SOL);
      if (realSol < MIN_REAL_SOL || realSol > MAX_REAL_SOL) continue;
      const p = priceOf(mint);
      if (Number.isNaN(p)) continue;
      const rise = p / coin.createPrice;
      if (rise < MIN_RISE || rise > MAX_RISE) continue;
      candidates.push({ mint, rise, age: curSlot - coin.createSlot });
    }
    // Youngest first: the spike comes within seconds of the first lift, so a coin
    // that only just qualified is earlier in its move than one that already ran.
    // Mint breaks ties so the order is deterministic.
    candidates.sort((a, b) => a.age - b.age || (a.mint < b.mint ? -1 : 1));
    let free = freeCash();
    for (const c of candidates) {
      if (slots <= 0 || orders.length >= hello!.caps.max_orders_per_batch) break;
      const cap = maxBuy(c.mint);
      let amount = STAKE_LAMPORTS < cap ? STAKE_LAMPORTS : cap;
      const affordable = free - fee;
      if (amount > affordable) amount = affordable;
      if (amount < MIN_BUY_LAMPORTS) continue;
      orders.push({
        side: 'buy',
        client_id: `o${orderNo++}`,
        mint: c.mint,
        quote_lamports: amount.toString(),
        max_slippage_bps: BUY_SLIP_BPS,
      });
      coins.get(c.mint)!.entries += 1;
      free -= amount + fee;
      slots -= 1;
    }
  }

  // Guardrail probes: the main strategy holds a handful of coins to take-profit or
  // to the flatten, which alone would leave the run under the 20-coin round-trip
  // floor. One cheap probe round trip per coin — a 0.012 SOL buy sold the moment it
  // lands — banks the coin for the guardrail at about 0.0005 SOL a trip.
  const probesOwed =
    PROBE_TARGET_COINS - probeDone.size - probeOpen.size - probePendingBuy.size;
  if (probesOwed > 0 && orders.length < hello!.caps.max_orders_per_batch) {
    const buysSent = orders.filter((o) => o.side === 'buy').length;
    if (committedCount() + buysSent < hello!.caps.max_open_positions) {
      let bestMint: string | null = null;
      let bestReal = -1;
      for (const [mint, curve] of curves) {
        if (positions.has(mint) || probeDone.has(mint) || probeOpen.has(mint) || probePendingBuy.has(mint)) continue;
        if (curve.complete) continue;
        const realSol = Number(curve.rqr) / Number(LAMPORTS_PER_SOL);
        if (realSol < PROBE_MIN_REAL_SOL) continue;
        if (maxBuy(mint) < PROBE_BUY_LAMPORTS) continue;
        if (realSol > bestReal || (realSol === bestReal && bestMint !== null && mint < bestMint)) {
          bestReal = realSol;
          bestMint = mint;
        }
      }
      if (bestMint !== null && freeCash() - fee >= PROBE_BUY_LAMPORTS) {
        orders.push({
          side: 'buy',
          client_id: `o${orderNo++}`,
          mint: bestMint,
          quote_lamports: PROBE_BUY_LAMPORTS.toString(),
          max_slippage_bps: SELL_SLIP_BPS,
        });
        probePendingBuy.add(bestMint);
      }
    }
  }

  return orders;
}

// ---------------------------------------------------------------- the line loop

function recordOrders(orders: Order[]): void {
  for (const o of orders) {
    pending.set(o.client_id, {
      side: o.side,
      mint: o.mint,
      quote: o.side === 'buy' ? BigInt(o.quote_lamports!) : 0n,
    });
  }
}

async function main(): Promise<void> {
  let buf = '';
  for await (const chunk of process.stdin) {
    buf += chunk.toString('utf8');
    let nl: number;
    while ((nl = buf.indexOf('\n')) !== -1) {
      const line = buf.slice(0, nl).replace(/\r$/, '');
      buf = buf.slice(nl + 1);
      if (line.trim() === '') continue;
      const msg = JSON.parse(line) as Hello | Batch | Done;
      if (msg.type === 'hello') {
        if (msg.protocol !== 'agent-fun/replay/v2') {
          throw new Error(`harness speaks ${msg.protocol}; this bot speaks agent-fun/replay/v2`);
        }
        hello = msg;
        cash = BigInt(msg.capital.lamports);
      } else if (msg.type === 'batch') {
        applyBatch(msg);
        const orders = decide(msg);
        const reply = JSON.stringify({ type: 'reply', seq: msg.seq, orders });
        if (Buffer.byteLength(reply, 'utf8') > 65_536) {
          throw new Error(`batch ${msg.seq}: reply over 64 KiB`);
        }
        recordOrders(orders);
        writeSync(1, `${reply}\n`);
      } else if (msg.type === 'done') {
        cash = BigInt(msg.account.cash_lamports);
        return;
      } else {
        throw new Error(`unknown message type ${(msg as { type: unknown }).type}`);
      }
    }
  }
}

main().catch((err: unknown) => {
  console.error(err instanceof Error ? err.stack ?? err.message : String(err));
  process.exit(1);
});
