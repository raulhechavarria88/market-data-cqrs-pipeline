/** Mirrors dev.rhp.marketdata.common.Quote. BigDecimal values arrive as JSON numbers. */
export interface Quote {
  symbol: string;
  bid: number;
  ask: number;
  volume: number;
  timestamp: string;
}

/** Mirrors dev.rhp.marketdata.query.Candle: one minute of mid prices. */
export interface Candle {
  start: string;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
}

/** live: streaming; degraded: gateway breaker open; reconnecting: stream dropped. */
export type ConnectionStatus = "connecting" | "live" | "degraded" | "reconnecting";
