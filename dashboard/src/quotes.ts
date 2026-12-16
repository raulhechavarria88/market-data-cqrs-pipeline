import type { Candle, Quote } from "./types";

/** Returns a new list with the quote added or replaced, sorted by symbol. Older updates are ignored. */
export function upsertQuote(quotes: readonly Quote[], update: Quote): Quote[] {
  const existing = quotes.find((q) => q.symbol === update.symbol);
  if (existing && Date.parse(existing.timestamp) > Date.parse(update.timestamp)) {
    return quotes as Quote[];
  }
  return [...quotes.filter((q) => q.symbol !== update.symbol), update].sort((a, b) =>
    a.symbol.localeCompare(b.symbol),
  );
}

/** SVG polyline points for candle closes, scaled to fit width x height. Empty for fewer than 2 candles. */
export function sparklinePoints(candles: readonly Candle[], width: number, height: number): string {
  if (candles.length < 2) return "";
  const closes = candles.map((c) => c.close);
  const min = Math.min(...closes);
  const max = Math.max(...closes);
  const range = max - min || 1;
  const stepX = width / (closes.length - 1);
  return closes
    .map((close, i) => {
      const x = i * stepX;
      // A flat series sits in the middle instead of on the bottom edge.
      const y = max === min ? height / 2 : height - ((close - min) / range) * height;
      return `${round(x)},${round(y)}`;
    })
    .join(" ");
}

export function spread(quote: Quote): number {
  return quote.ask - quote.bid;
}

function round(n: number): number {
  return Math.round(n * 100) / 100;
}
