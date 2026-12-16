import { useEffect, useState } from "react";
import { fetchCandles } from "./api";
import { sparklinePoints } from "./quotes";
import type { Candle } from "./types";

const WIDTH = 120;
const HEIGHT = 28;
const REFRESH_MS = 30_000;

/** Last 30 one-minute closes for a symbol, refreshed every 30 seconds. */
export function Sparkline({ symbol }: { symbol: string }) {
  const [candles, setCandles] = useState<Candle[]>([]);

  useEffect(() => {
    let cancelled = false;
    const load = () =>
      fetchCandles(symbol)
        .then((c) => !cancelled && setCandles(c))
        .catch(() => undefined); // keep the last line on errors
    void load();
    const id = setInterval(load, REFRESH_MS);
    return () => {
      cancelled = true;
      clearInterval(id);
    };
  }, [symbol]);

  const points = sparklinePoints(candles, WIDTH, HEIGHT);
  const rising = candles.length > 1 && candles[candles.length - 1].close >= candles[0].close;

  return (
    <svg width={WIDTH} height={HEIGHT} role="img" aria-label={`${symbol} last 30 minutes`}>
      {points && (
        <polyline points={points} fill="none" strokeWidth={1.5} stroke={rising ? "#1a7f37" : "#cf222e"} />
      )}
    </svg>
  );
}
