import { Sparkline } from "./Sparkline";
import { spread } from "./quotes";
import type { ConnectionStatus } from "./types";
import { useQuotes } from "./useQuotes";

const STATUS_COLORS: Record<ConnectionStatus, string> = {
  connecting: "#6e7781",
  live: "#1a7f37",
  degraded: "#9a6700",
  reconnecting: "#cf222e",
};

export function App() {
  const { quotes, status } = useQuotes();

  return (
    <main style={{ fontFamily: "system-ui, sans-serif", padding: 24, maxWidth: 900 }}>
      <h1>Market Data</h1>
      <p>
        Status: <strong style={{ color: STATUS_COLORS[status] }}>{status}</strong>
      </p>
      <table cellPadding={6} style={{ borderCollapse: "collapse", width: "100%" }}>
        <thead>
          <tr>
            <th align="left">Symbol</th>
            <th align="right">Bid</th>
            <th align="right">Ask</th>
            <th align="right">Spread</th>
            <th align="right">Volume</th>
            <th align="left">Last 30 min</th>
            <th align="left">Updated</th>
          </tr>
        </thead>
        <tbody>
          {quotes.map((q) => (
            <tr key={q.symbol} style={{ borderTop: "1px solid #d0d7de" }}>
              <td>{q.symbol}</td>
              <td align="right">{q.bid.toFixed(2)}</td>
              <td align="right">{q.ask.toFixed(2)}</td>
              <td align="right">{spread(q).toFixed(2)}</td>
              <td align="right">{q.volume}</td>
              <td>
                <Sparkline symbol={q.symbol} />
              </td>
              <td>{new Date(q.timestamp).toLocaleTimeString()}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </main>
  );
}
