/** Mirrors dev.rhp.marketdata.common.Quote. BigDecimal values arrive as numbers. */
export interface Quote {
  symbol: string;
  bid: number;
  ask: number;
  volume: number;
  timestamp: string;
}
