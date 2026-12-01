import test from "node:test";
import assert from "node:assert/strict";
import { buildConsensusSignals, classifyMarket, verifyRecentBuys } from "./consensus.js";

const wallet = n => "0x" + String(n).padStart(40, "0");
const baseMarket = {
  conditionId: "c1", question: "Will BTC be above $100k?",
  category: "Crypto", active: true, closed: false,
  endDate: "2026-11-18T23:00:00Z"
};
const tokenResolution = new Map([
  ["t1", { tokenId: "t1", conditionId: "c1", resolved: false, finalPrice: null }],
  ["t2", { tokenId: "t2", conditionId: "c1", resolved: false, finalPrice: null }]
]);
const qualifiedTrader = walletId => ({
  wallet: walletId, name: "Trader", rank: 1, selectedPeriodPnl: 100, pnl: 100,
  wins: 90, losses: 10, settlementWins: 90, settlementLosses: 10,
  resolvedMarkets: 100, winRate: 90, recordComplete: true,
  settlementRecordComplete: true, qualified: true,
  recordBasis: "Verified settlement-only token payout and condition finality; pre-resolution exits excluded."
});
const pos = (walletId, token = "t1", outcome = "Yes") => ({
  wallet: walletId,
  trader: qualifiedTrader(walletId),
  position: {
    condition_id: "c1", token_id: token, outcome, status: "OPEN",
    current_size: 20, current_value: 12, entry_cost_usdc: 10
  }
});

test("classifies only supported sports, esports and crypto markets", () => {
  assert.equal(classifyMarket({ category: "Politics", question: "Bitcoin election poll" }), "excluded");
  assert.equal(classifyMarket({ category: "Sports", question: "NBA over 22.5 points" }), "sports");
  assert.equal(classifyMarket({ category: "Esports", question: "League of Legends winner" }), "esports");
  assert.equal(classifyMarket({ category: "Crypto", question: "Bitcoin above $100k" }), "crypto");
});

test("requires recent same-token BUY activity and minimum entry cost", async () => {
  const rows = [pos(wallet(1))];
  const verified = await verifyRecentBuys(rows, {
    nowMs: Date.parse("2026-11-18T12:00:00Z"),
    fetchAllPages: async () => [{ condition_id: "c1", token_id: "t1", usdc_size: 15 }]
  });
  assert.equal(verified.size, 1);
  assert.equal(verified.values().next().value.entryCostUsd, 10);
});

test("groups only same outcome token held by multiple qualified wallets", async () => {
  const rows = [pos(wallet(1)), pos(wallet(2)), pos(wallet(3), "t2")];
  const result = await buildConsensusSignals(
    rows.map(row => row.trader),
    {
      nowMs: Date.parse("2026-11-18T12:00:00Z"),
      fetchQualifiedOpenPositions: undefined,
      fetchAllPages: async (_path, params) => {
        if (params.status === "OPEN") return rows.filter(row => row.wallet === params.user).map(row => row.position);
        return [{ condition_id: "c1", token_id: "t1", usdc_size: 12 }];
      },
      fetchGammaMarkets: async () => [baseMarket],
      fetchTokenResolutionIndex: async () => tokenResolution
    }
  );
  assert.equal(result.signals.length, 1);
  assert.equal(result.signals[0].qualifiedWalletCount, 2);
  assert.equal(result.signals[0].signalTier, "Strong Signals");
  assert.equal(result.signals[0].signalStrength, "strong");
  assert.equal(result.signals[0].sameSide, 2);
  assert.equal(result.signals[0].outcome, "Yes");
  assert.equal(result.signals[0].marketMetadataVerified, true);
  assert.equal(result.signals[0].marketClosed, false);
  assert.equal(result.signals[0].traders[0].wins, 90);
  assert.equal(result.signals[0].traders[0].losses, 10);
  assert.equal(result.signals[0].traders[0].winRate, 90);
  assert.equal(result.signals[0].traders[0].side, "Yes");
  assert.equal(result.signals[0].traders[0].qualified, true);
});

test("excludes consensus traders with fewer than 5 verified settlements", async () => {
  const trader = {
    ...qualifiedTrader(wallet(9)),
    wins: 4, losses: 0, settlementWins: 4, settlementLosses: 0,
    resolvedMarkets: 4, winRate: 100
  };
  const result = await buildConsensusSignals([trader], {
    nowMs: Date.parse("2026-11-18T12:00:00Z"),
    fetchAllPages: async () => []
  });
  assert.equal(result.signals.length, 0);
  assert.equal(result.diagnostics.qualifiedWallets, 0);
});

test("accepts consensus traders with exactly 5 verified settlements", async () => {
  const trader = {
    ...qualifiedTrader(wallet(10)),
    wins: 5, losses: 0, settlementWins: 5, settlementLosses: 0,
    resolvedMarkets: 5, winRate: 100
  };
  const result = await buildConsensusSignals([trader], {
    nowMs: Date.parse("2026-11-18T12:00:00Z"),
    fetchAllPages: async () => []
  });
  assert.equal(result.diagnostics.qualifiedWallets, 1);
});

test("suppresses a condition when both outcome sides independently reach consensus", async () => {
  const rows = [
    pos(wallet(1), "t1", "Yes"),
    pos(wallet(2), "t1", "Yes"),
    pos(wallet(3), "t2", "No"),
    pos(wallet(4), "t2", "No")
  ];
  const result = await buildConsensusSignals(
    rows.map(row => row.trader),
    {
      nowMs: Date.parse("2026-11-18T12:00:00Z"),
      fetchAllPages: async (_path, params) => {
        if (params.status === "OPEN") return rows.filter(row => row.wallet === params.user).map(row => row.position);
        return [
          { condition_id: "c1", token_id: "t1", usdc_size: 12 },
          { condition_id: "c1", token_id: "t2", usdc_size: 12 }
        ];
      },
      fetchGammaMarkets: async () => [baseMarket],
      fetchTokenResolutionIndex: async () => tokenResolution
    }
  );
  assert.equal(result.signals.length, 0);
  assert.equal(result.diagnostics.excludedOppositeSideConditions, 1);
});


test("excludes closed markets from active consensus", async () => {
  const rows = [pos(wallet(1)), pos(wallet(2))];
  const result = await buildConsensusSignals(
    rows.map(row => row.trader),
    {
      nowMs: Date.parse("2026-11-18T12:00:00Z"),
      fetchAllPages: async (_path, params) => {
        if (params.status === "OPEN") return rows.filter(row => row.wallet === params.user).map(row => row.position);
        return [{ condition_id: "c1", token_id: "t1", usdc_size: 12 }];
      },
      fetchGammaMarkets: async () => [{ ...baseMarket, closed: true }],
      fetchTokenResolutionIndex: async () => tokenResolution
    }
  );
  assert.equal(result.signals.length, 0);
  assert.equal(result.diagnostics.excludedClosedMarket, 2);
});

test("reports an explicit zero-signal count when no open positions exist", async () => {
  const result = await buildConsensusSignals(
    [{ wallet: wallet(1), name: "Trader" }],
    { fetchAllPages: async () => [] }
  );
  assert.deepEqual(result.signals, []);
  assert.equal(result.diagnostics.openPositions, 0);
  assert.equal(result.diagnostics.conditions, 0);
  assert.equal(result.diagnostics.signals, 0);
});
