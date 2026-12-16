import { useEffect, useState } from "react";
import type { Quote } from "./types";

type Status = "live" | "degraded" | "offline";

const POLL_MS = 1000;

export function App() {
  const [quotes, setQuotes] = useState<Quote[]>([]);
  const [status, setStatus] = useState<Status>("offline");

  useEffect(() => {
    let cancelled = false;
    const poll = async () => {
      try {
        const res = await fetch("/api/quotes");
        if (cancelled) return;
        if (res.status === 503) {
          // Gateway circuit breaker is open: keep showing the last good data.
          setStatus("degraded");
          return;
        }
        setQuotes(await res.json());
        setStatus("live");
      } catch {
        if (!cancelled) setStatus("offline");
      }
    };
    poll();
    const id = setInterval(poll, POLL_MS);
    return () => {
      cancelled = true;
      clearInterval(id);
    };
  }, []);

  return (
    <main style={{ fontFamily: "system-ui", padding: 24 }}>
      <h1>Market Data</h1>
      <p>
        Status: <strong>{status}</strong>
      </p>
      <table cellPadding={6}>
        <thead>
          <tr>
            <th align="left">Symbol</th>
            <th align="right">Bid</th>
            <th align="right">Ask</th>
            <th align="right">Spread</th>
            <th align="right">Volume</th>
            <th align="left">Updated</th>
          </tr>
        </thead>
        <tbody>
          {quotes.map((q) => (
            <tr key={q.symbol}>
              <td>{q.symbol}</td>
              <td align="right">{q.bid.toFixed(2)}</td>
              <td align="right">{q.ask.toFixed(2)}</td>
              <td align="right">{(q.ask - q.bid).toFixed(2)}</td>
              <td align="right">{q.volume}</td>
              <td>{new Date(q.timestamp).toLocaleTimeString()}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </main>
  );
}
