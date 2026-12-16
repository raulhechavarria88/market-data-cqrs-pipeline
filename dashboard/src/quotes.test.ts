import { describe, expect, it } from "vitest";
import { sparklinePoints, spread, upsertQuote } from "./quotes";
import type { Candle, Quote } from "./types";

const quote = (symbol: string, bid: number, timestamp: string): Quote => ({
  symbol,
  bid,
  ask: bid + 0.02,
  volume: 10,
  timestamp,
});

const candle = (close: number): Candle => ({
  start: "2026-12-11T14:30:00Z",
  open: close,
  high: close,
  low: close,
  close,
  volume: 1,
});

describe("upsertQuote", () => {
  it("adds new symbols in alphabetical order", () => {
    const list = upsertQuote([quote("MSFT", 1, "2026-12-11T14:30:00Z")], quote("AAPL", 1, "2026-12-11T14:30:00Z"));
    expect(list.map((q) => q.symbol)).toEqual(["AAPL", "MSFT"]);
  });

  it("replaces a symbol with a newer quote", () => {
    const list = upsertQuote([quote("AAPL", 1, "2026-12-11T14:30:00Z")], quote("AAPL", 2, "2026-12-11T14:30:01Z"));
    expect(list).toHaveLength(1);
    expect(list[0].bid).toBe(2);
  });

  it("ignores an update older than the quote it has", () => {
    const current = [quote("AAPL", 2, "2026-12-11T14:30:05Z")];
    expect(upsertQuote(current, quote("AAPL", 1, "2026-12-11T14:30:00Z"))).toBe(current);
  });

  it("compares timestamps as instants, not strings", () => {
    // As strings "…:01Z" sorts after "…:01.500Z", but the second one is later.
    const list = upsertQuote([quote("AAPL", 1, "2026-12-11T14:30:01Z")], quote("AAPL", 2, "2026-12-11T14:30:01.500Z"));
    expect(list[0].bid).toBe(2);
  });
});

describe("sparklinePoints", () => {
  it("is empty with fewer than two candles", () => {
    expect(sparklinePoints([], 100, 10)).toBe("");
    expect(sparklinePoints([candle(1)], 100, 10)).toBe("");
  });

  it("scales closes to the box, highest at the top", () => {
    expect(sparklinePoints([candle(10), candle(20), candle(15)], 100, 10)).toBe("0,10 50,0 100,5");
  });

  it("draws a flat series through the middle", () => {
    expect(sparklinePoints([candle(5), candle(5)], 100, 10)).toBe("0,5 100,5");
  });
});

describe("spread", () => {
  it("is ask minus bid", () => {
    expect(spread({ ...quote("AAPL", 100, "2026-12-11T14:30:00Z"), ask: 100.5 })).toBeCloseTo(0.5);
  });
});
