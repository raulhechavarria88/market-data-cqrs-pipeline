import { useEffect, useState } from "react";
import { DegradedError, fetchQuotes } from "./api";
import { upsertQuote } from "./quotes";
import type { ConnectionStatus, Quote } from "./types";

const RETRY_MS = 3000;

/**
 * Loads a snapshot of the latest quotes, then applies live updates from the SSE stream.
 * The snapshot is reloaded whenever the stream reconnects, so updates missed while
 * disconnected are not lost.
 */
export function useQuotes(): { quotes: Quote[]; status: ConnectionStatus } {
  const [quotes, setQuotes] = useState<Quote[]>([]);
  const [status, setStatus] = useState<ConnectionStatus>("connecting");

  useEffect(() => {
    let cancelled = false;
    let retry: ReturnType<typeof setTimeout> | undefined;

    const loadSnapshot = async () => {
      try {
        const snapshot = await fetchQuotes();
        if (cancelled) return;
        // Merge rather than replace, so a stream update newer than the snapshot is kept.
        setQuotes((current) => snapshot.reduce(upsertQuote, current));
      } catch (e) {
        if (cancelled) return;
        // Keep showing the last good data.
        setStatus(e instanceof DegradedError ? "degraded" : "reconnecting");
        retry = setTimeout(loadSnapshot, RETRY_MS);
      }
    };

    const stream = new EventSource("/api/quotes/stream");
    stream.onopen = () => {
      setStatus("live");
      void loadSnapshot();
    };
    stream.addEventListener("quote", (event) => {
      const quote = JSON.parse((event as MessageEvent<string>).data) as Quote;
      setQuotes((current) => upsertQuote(current, quote));
    });
    // EventSource reconnects by itself; onopen fires again when it does.
    stream.onerror = () => setStatus("reconnecting");

    return () => {
      cancelled = true;
      clearTimeout(retry);
      stream.close();
    };
  }, []);

  return { quotes, status };
}
