import type { Candle, Quote } from "./types";

/** Thrown when the gateway answers with its circuit breaker fallback. */
export class DegradedError extends Error {
  constructor() {
    super("Quotes are temporarily unavailable");
  }
}

async function getJson<T>(path: string): Promise<T> {
  const res = await fetch(path);
  if (res.status === 503) throw new DegradedError();
  if (!res.ok) throw new Error(`${path} failed with ${res.status}`);
  return (await res.json()) as T;
}

export const fetchQuotes = () => getJson<Quote[]>("/api/quotes");

export const fetchCandles = (symbol: string, minutes = 30) =>
  getJson<Candle[]>(`/api/quotes/${encodeURIComponent(symbol)}/candles?minutes=${minutes}`);
