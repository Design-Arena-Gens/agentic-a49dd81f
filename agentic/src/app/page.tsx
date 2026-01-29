"use client";

import { useEffect, useMemo, useRef, useState } from "react";

import { analyze, createEmptySnapshot, initializeAnalyzerState } from "@/lib/analyzer";
import {
  buildCandleFromKline,
  ingestBook,
  ingestHistoricalCandles,
  ingestTrade,
  withFundingAndOpenInterest,
} from "@/lib/aggregator";
import { formatNumber, formatPercent, formatPrice, formatTimestamp } from "@/lib/format";
import { AnalyzerState, MarketEvent, MarketSnapshot } from "@/lib/types";

const SYMBOL = "BTCUSDT";
const DISPLAY_SYMBOL = "BTC/USDT";
const STREAM_SYMBOL = SYMBOL.toLowerCase();
const STREAMS = [`${STREAM_SYMBOL}@trade`, `${STREAM_SYMBOL}@bookTicker`];
const STREAM_URL = `wss://stream.binance.com:9443/stream?streams=${STREAMS.join("/")}`;

const FUNDING_URL = `https://fapi.binance.com/fapi/v1/premiumIndex?symbol=${SYMBOL}`;
const OPEN_INTEREST_URL = `https://fapi.binance.com/fapi/v1/openInterest?symbol=${SYMBOL}`;
const BOOK_TICKER_URL = `https://api.binance.com/api/v3/ticker/bookTicker?symbol=${SYMBOL}`;
const KLINE_1M_URL = `https://api.binance.com/api/v3/klines?symbol=${SYMBOL}&interval=1m&limit=120`;
const KLINE_5M_URL = `https://api.binance.com/api/v3/klines?symbol=${SYMBOL}&interval=5m&limit=120`;

const FIVE_SECOND_ANALYSIS_MS = 5000;

type ConnectionStatus = "connecting" | "open" | "closed";

type LiveStats = {
  snapshot: MarketSnapshot;
  analyzer: AnalyzerState;
  alerts: MarketEvent[];
};

const initialSnapshot = createEmptySnapshot(SYMBOL);

const useMarketEngine = () => {
  const snapshotRef = useRef<MarketSnapshot>(initialSnapshot);
  const analyzerRef = useRef<AnalyzerState>(initializeAnalyzerState(initialSnapshot));

  const [liveStats, setLiveStats] = useState<LiveStats>({
    snapshot: snapshotRef.current,
    analyzer: analyzerRef.current,
    alerts: [],
  });
  const [connectionStatus, setConnectionStatus] = useState<ConnectionStatus>("connecting");
  const [lastSync, setLastSync] = useState<number | null>(null);
  const [warnings, setWarnings] = useState<string[]>([]);

  const updateSnapshot = (updater: (snapshot: MarketSnapshot) => MarketSnapshot) => {
    snapshotRef.current = updater(snapshotRef.current);
    analyzerRef.current = {
      ...analyzerRef.current,
      snapshot: snapshotRef.current,
    };
  };

  useEffect(() => {
    let cancelled = false;

    const loadHistory = async () => {
      try {
        const [bookRes, k1mRes, k5mRes, fundingRes, oiRes] = await Promise.all([
          fetch(BOOK_TICKER_URL),
          fetch(KLINE_1M_URL),
          fetch(KLINE_5M_URL),
          fetch(FUNDING_URL),
          fetch(OPEN_INTEREST_URL),
        ]);

        if (!bookRes.ok) throw new Error("Failed to load initial book data");
        const bookData = await bookRes.json();
        updateSnapshot((snapshot) =>
          ingestBook(snapshot, {
            bid: Number(bookData.bidPrice ?? bookData.b),
            ask: Number(bookData.askPrice ?? bookData.a),
            timestamp: Date.now(),
          })
        );

        if (k1mRes.ok) {
          const k1m = (await k1mRes.json()) as (number | string)[][];
          const candles = k1m.map((entry) => buildCandleFromKline(entry, 60000));
          updateSnapshot((snapshot) =>
            ingestHistoricalCandles(snapshot, {
              timeframe: "1m",
              candles,
            })
          );
        }

        if (k5mRes.ok) {
          const k5m = (await k5mRes.json()) as (number | string)[][];
          const candles = k5m.map((entry) => buildCandleFromKline(entry, 300000));
          updateSnapshot((snapshot) =>
            ingestHistoricalCandles(snapshot, {
              timeframe: "5m",
              candles,
            })
          );
        }

        if (fundingRes.ok) {
          const funding = await fundingRes.json();
          const fundingRate = Number(funding.lastFundingRate);
          if (Number.isFinite(fundingRate)) {
            updateSnapshot((snapshot) =>
              withFundingAndOpenInterest(snapshot, {
                fundingRate: fundingRate * 100,
              })
            );
          } else {
            setWarnings((prev) => [...prev, "Funding data missing"]);
          }
        } else {
          setWarnings((prev) => [...prev, "Funding data unavailable"]);
        }

        if (oiRes.ok) {
          const openInterest = await oiRes.json();
          const oi = Number(openInterest.openInterest);
          if (Number.isFinite(oi)) {
            updateSnapshot((snapshot) =>
              withFundingAndOpenInterest(snapshot, {
                openInterest: oi,
              })
            );
          } else {
            setWarnings((prev) => [...prev, "Open interest data missing"]);
          }
        } else {
          setWarnings((prev) => [...prev, "Open interest data unavailable"]);
        }

        analyzerRef.current = initializeAnalyzerState(snapshotRef.current);
        if (!cancelled) {
          setLiveStats((prev) => ({ ...prev, snapshot: snapshotRef.current, analyzer: analyzerRef.current }));
        }
      } catch (error) {
        console.error("Failed to load initial context", error);
        setWarnings((prev) => [...prev, "Failed to load initial context"]);
      }
    };

    loadHistory();

    return () => {
      cancelled = true;
    };
  }, []);

  useEffect(() => {
    const ws = new WebSocket(STREAM_URL);
    let heartbeat: ReturnType<typeof setInterval> | null = null;

    ws.onopen = () => {
      setConnectionStatus("open");
      heartbeat = setInterval(() => {
        if (ws.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify({ method: "LIST_SUBSCRIPTIONS", id: Date.now() }));
        }
      }, 30000);
    };

    ws.onclose = () => {
      setConnectionStatus("closed");
      if (heartbeat) clearInterval(heartbeat);
    };

    ws.onerror = () => {
      setConnectionStatus("closed");
    };

    ws.onmessage = (event) => {
      const payload = JSON.parse(event.data);
      const stream: string = payload.stream;
      const data = payload.data;
      const now = Date.now();

      if (stream.endsWith("@trade")) {
        const price = Number(data.p);
        const quantity = Number(data.q);
        const side = data.m ? "sell" : "buy";
        const timestamp = Number(data.T ?? now);
        updateSnapshot((snapshot) =>
          ingestTrade(snapshot, {
            price,
            quantity,
            side,
            timestamp,
          })
        );
      } else if (stream.endsWith("@bookTicker")) {
        const bid = Number(data.b);
        const ask = Number(data.a);
        const timestamp = Number(data.E ?? now);
        updateSnapshot((snapshot) => ingestBook(snapshot, { bid, ask, timestamp }));
      }

      setLastSync(now);
    };

    return () => {
      if (heartbeat) clearInterval(heartbeat);
      ws.close();
    };
  }, []);

  useEffect(() => {
    const syncTimer = setInterval(() => {
      setLiveStats((prev) => ({ ...prev, snapshot: snapshotRef.current, analyzer: analyzerRef.current }));
    }, 1000);

    return () => clearInterval(syncTimer);
  }, []);

  useEffect(() => {
    const cycle = setInterval(() => {
      analyzerRef.current = { ...analyzerRef.current, snapshot: snapshotRef.current };
      const { nextState, alert } = analyze(analyzerRef.current);
      analyzerRef.current = nextState;

      if (alert) {
        setLiveStats((prev) => ({
          snapshot: snapshotRef.current,
          analyzer: analyzerRef.current,
          alerts: [...prev.alerts.slice(-4), alert],
        }));
      } else {
        setLiveStats((prev) => ({ ...prev, snapshot: snapshotRef.current, analyzer: analyzerRef.current }));
      }
    }, FIVE_SECOND_ANALYSIS_MS);

    return () => clearInterval(cycle);
  }, []);

  return { liveStats, connectionStatus, lastSync, warnings };
};

const Badge = ({ label, value }: { label: string; value: string }) => (
  <div className="flex flex-col rounded-lg border border-white/10 bg-white/5 px-3 py-2">
    <span className="text-xs uppercase tracking-wider text-slate-400">{label}</span>
    <span className="text-sm font-semibold text-white">{value}</span>
  </div>
);

const AlertCard = ({ alert }: { alert: MarketEvent }) => (
  <div className="rounded-xl border border-amber-100/20 bg-amber-50/10 p-4 shadow-sm">
    <div className="flex items-start justify-between gap-4">
      <div>
        <p className="text-sm font-semibold text-amber-200">{alert.event.replace(/-/g, " ").toUpperCase()}</p>
        <p className="text-xs text-slate-300">{formatTimestamp(alert.timestamp)}</p>
      </div>
      <span
        className={`rounded-full px-2 py-1 text-xs font-semibold uppercase ${
          alert.bias === "bull"
            ? "bg-green-500/20 text-green-200"
            : alert.bias === "bear"
            ? "bg-red-500/20 text-red-200"
            : "bg-slate-500/20 text-slate-200"
        }`}
      >
        {alert.bias}
      </span>
    </div>
    <div className="mt-3 space-y-2 text-sm text-slate-200">
      <p>{alert.context}</p>
      <div className="grid grid-cols-2 gap-3 text-xs">
        <div>
          <span className="text-slate-400">Trigger</span>
          <p className="font-semibold text-white">{formatPrice(alert.triggerLevel)}</p>
        </div>
        <div>
          <span className="text-slate-400">Invalidation</span>
          <p className="font-semibold text-white">{formatPrice(alert.invalidationLevel)}</p>
        </div>
        <div>
          <span className="text-slate-400">Probability</span>
          <p className="font-semibold text-white">{formatPercent(alert.probability)}</p>
        </div>
        <div>
          <span className="text-slate-400">Risk</span>
          <p className="font-semibold text-white">{alert.riskNote}</p>
        </div>
      </div>
    </div>
  </div>
);

const MarketSummary = ({ snapshot }: { snapshot: MarketSnapshot }) => {
  const last = snapshot.oneSecond.at(-1) ?? snapshot.fiveSecond.at(-1);
  const hlDelta = last ? ((last.high - last.low) / last.open) * 100 : 0;
  const deltaNote = Number.isFinite(snapshot.volumeDelta5s)
    ? `${snapshot.volumeDelta5s > 0 ? "+" : ""}${formatNumber(snapshot.volumeDelta5s, 2)}`
    : "-";

  return (
    <div className="grid gap-4 md:grid-cols-2 lg:grid-cols-3">
      <Badge label="Last Price" value={formatPrice(snapshot.lastPrice)} />
      <Badge label="Bid" value={formatPrice(snapshot.bid)} />
      <Badge label="Ask" value={formatPrice(snapshot.ask)} />
      <Badge label="Spread" value={`${formatNumber(snapshot.spread, 2)} USD`} />
      <Badge label="5s Vol Delta" value={deltaNote} />
      <Badge label="5s Range" value={`${Number.isFinite(hlDelta) ? hlDelta.toFixed(2) : "-"}%`} />
      <Badge
        label="Realized Vol (bp)"
        value={Number.isFinite(snapshot.realizedVolatility) ? snapshot.realizedVolatility.toFixed(0) : "-"}
      />
      <Badge
        label="Funding (8h)"
        value={
          snapshot.fundingRate !== null
            ? `${snapshot.fundingRate.toFixed(3)}%`
            : "Unavailable"
        }
      />
      <Badge
        label="Open Interest"
        value={
          snapshot.openInterest !== null
            ? `${formatNumber(snapshot.openInterest, 0)} contracts`
            : "Unavailable"
        }
      />
    </div>
  );
};

const StructurePanel = ({ analyzer }: { analyzer: AnalyzerState }) => {
  const summary = useMemo(() => {
    switch (analyzer.regime) {
      case "trend-up":
        return "Uptrend: buyers controlling recent rotations.";
      case "trend-down":
        return "Downtrend: sellers pressing structure lower.";
      case "high-vol":
        return "High volatility: expect expansion and unstable levels.";
      default:
        return "Range-bound: liquidity cycling within recent extremes.";
    }
  }, [analyzer.regime]);

  return (
    <div className="space-y-3 rounded-2xl border border-white/10 bg-white/5 p-5">
      <div className="flex items-center justify-between">
        <div>
          <p className="text-xs uppercase tracking-widest text-slate-400">Market Regime</p>
          <p className="text-lg font-semibold text-white">{analyzer.regime}</p>
        </div>
        <div>
          <p className="text-xs uppercase tracking-widest text-slate-400">Bias</p>
          <p className="text-lg font-semibold text-white">{analyzer.bias}</p>
        </div>
      </div>
      <p className="text-sm text-slate-200">{summary}</p>
      {analyzer.keyLevels ? (
        <div className="grid grid-cols-2 gap-3 text-xs">
          <div>
            <span className="text-slate-400">Recent High</span>
            <p className="font-semibold text-white">{formatPrice(analyzer.keyLevels.recentHigh)}</p>
          </div>
          <div>
            <span className="text-slate-400">Recent Low</span>
            <p className="font-semibold text-white">{formatPrice(analyzer.keyLevels.recentLow)}</p>
          </div>
          <div>
            <span className="text-slate-400">Value Area High</span>
            <p className="font-semibold text-white">{formatPrice(analyzer.keyLevels.valueAreaHigh)}</p>
          </div>
          <div>
            <span className="text-slate-400">Value Area Low</span>
            <p className="font-semibold text-white">{formatPrice(analyzer.keyLevels.valueAreaLow)}</p>
          </div>
        </div>
      ) : (
        <p className="text-xs text-slate-400">Awaiting sufficient structure data.</p>
      )}
    </div>
  );
};

export default function Home() {
  const { liveStats, connectionStatus, lastSync, warnings } = useMarketEngine();
  const { snapshot, analyzer, alerts } = liveStats;

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100">
      <main className="mx-auto flex w-full max-w-6xl flex-col gap-8 px-6 py-10">
        <header className="flex flex-col gap-2 border-b border-white/5 pb-6">
          <div className="flex items-center justify-between">
            <div>
              <h1 className="text-2xl font-semibold tracking-tight text-white">{DISPLAY_SYMBOL} Microstructure Monitor</h1>
              <p className="text-sm text-slate-400">
                Live structural assessment, refreshed every 5 seconds. Alerts trigger only on high-quality signals.
              </p>
            </div>
            <div
              className={`rounded-full px-3 py-1 text-xs font-semibold uppercase ${
                connectionStatus === "open"
                  ? "bg-emerald-500/20 text-emerald-200"
                  : connectionStatus === "connecting"
                  ? "bg-amber-500/20 text-amber-200"
                  : "bg-red-500/20 text-red-200"
              }`}
            >
              {connectionStatus}
            </div>
          </div>
          <div className="flex flex-wrap items-center gap-3 text-xs text-slate-400">
            <span>Last sync: {lastSync ? formatTimestamp(lastSync) : "--"}</span>
            <span>History: {snapshot.historyLoaded ? "loaded" : "loading"}</span>
            {warnings.length > 0 && (
              <span className="text-amber-300">Data gaps: {warnings.join(", ")}</span>
            )}
          </div>
        </header>

        <section className="space-y-4">
          <h2 className="text-lg font-semibold text-white">Market Snapshot</h2>
          <MarketSummary snapshot={snapshot} />
        </section>

        <section className="space-y-4">
          <h2 className="text-lg font-semibold text-white">Structure & Regime</h2>
          <StructurePanel analyzer={analyzer} />
        </section>

        <section className="space-y-4">
          <div className="flex items-center justify-between">
            <h2 className="text-lg font-semibold text-white">Alerts</h2>
            <p className="text-xs text-slate-400">Silent unless a high-quality signal forms.</p>
          </div>
          {alerts.length === 0 ? (
            <p className="rounded-xl border border-white/5 bg-white/5 p-4 text-sm text-slate-300">
              No actionable alerts. Monitoring order flow and structure.
            </p>
          ) : (
            <div className="space-y-3">
              {alerts
                .slice()
                .reverse()
                .map((alert) => (
                  <AlertCard key={alert.timestamp + alert.event} alert={alert} />
                ))}
            </div>
          )}
        </section>
      </main>
    </div>
  );
}
