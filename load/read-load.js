// Read-side load test through the gateway.
//   docker run --rm -i --network host -e BASE_URL=http://localhost:8080 grafana/k6 run - < load/read-load.js
import http from "k6/http";
import { check } from "k6";

const BASE_URL = __ENV.BASE_URL || "http://localhost:8080";
const RATE = Number(__ENV.RATE || 500);
const SYMBOLS = ["AAPL", "MSFT", "NVDA", "AMZN", "TSLA", "GOOG"];

export const options = {
  scenarios: {
    reads: {
      executor: "constant-arrival-rate",
      rate: RATE,
      timeUnit: "1s",
      duration: __ENV.DURATION || "60s",
      preAllocatedVUs: 50,
      maxVUs: 200,
    },
  },
  thresholds: {
    http_req_failed: ["rate<0.001"],
    http_req_duration: ["p(95)<50", "p(99)<100"],
  },
};

// The gateway rate limits per client. Each virtual user acts as its own client by sending the
// address a trusted proxy would add.
const clientHeaders = () => ({ "X-Forwarded-For": `10.0.${Math.floor(__VU / 250)}.${__VU % 250}` });

export default function () {
  const params = { headers: clientHeaders() };
  const symbol = SYMBOLS[Math.floor(Math.random() * SYMBOLS.length)];
  const roll = Math.random();
  let res;
  if (roll < 0.5) {
    res = http.get(`${BASE_URL}/api/quotes`, { ...params, tags: { name: "all quotes" } });
  } else if (roll < 0.8) {
    res = http.get(`${BASE_URL}/api/quotes/${symbol}`, { ...params, tags: { name: "one quote" } });
  } else {
    res = http.get(`${BASE_URL}/api/quotes/${symbol}/candles?minutes=30`, { ...params, tags: { name: "candles" } });
  }
  check(res, { "status is 200": (r) => r.status === 200 });
}
