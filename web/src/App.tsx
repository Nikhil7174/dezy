import { useEffect, useRef, useState } from "react";

type Point = { lat: number; lng: number };
type Segment = {
  segment_id: string;
  points: Point[];
  h3_cells: string[];
};
type Feature = {
  feature_id: string;
  type: string;
  state: string;
  confidence: number;
  support_count: number;
  oppose_count: number;
  version: number;
  segment_id: string;
  position: Point;
};
type Change = {
  type?: string;
  cell: string;
  seq: number;
  reason?: string;
  feature: Feature;
};

const SCENARIOS: { name: string; title: string; detail: string }[] = [
  { name: "closure", title: "Three vehicles", detail: "A closure becomes active and is pushed" },
  { name: "duplicate", title: "Same batch, 10 times", detail: "Counted once" },
  { name: "single", title: "One vehicle, five reports", detail: "Stays a candidate" },
  { name: "drive", title: "Drive through", detail: "Disputed, then retired" },
  { name: "late", title: "Late open report", detail: "Does not overwrite the closure" },
];

const STATE_COLOR: Record<string, string> = {
  CANDIDATE: "#f5b301",
  ACTIVE: "#e10600",
  DISPUTED: "#6d28d9",
  RETIRED: "#0369a1",
  EXPIRED: "#44403c",
};

const CAR_COLORS = ["#0f766e", "#1d4ed8", "#be185d", "#15803d", "#b45309", "#0e7490"];

export function App() {
  const [health, setHealth] = useState("...");
  const [segments, setSegments] = useState<Segment[]>([]);
  const [features, setFeatures] = useState<Record<string, Feature>>({});
  const [log, setLog] = useState<string[]>([]);
  const [note, setNote] = useState("No open reports. Press a button. Cars drive in, then the road changes color.");
  const [cars, setCars] = useState<{ id: string; lng: number; color: string; label: string }[]>([]);
  const sequences = useRef<Record<string, number>>({});
  const cells = useRef<string[]>([]);
  const seen = useRef(new Set<string>());
  const driveToken = useRef(0);
  const driveFrame = useRef(0);
  const suppress = useRef(false);

  useEffect(() => {
    let socket: WebSocket | null = null;
    let stopped = false;

    async function boot() {
      const segmentBody = await fetch("/v1/map/segments").then((response) => response.json());
      const loaded: Segment[] = segmentBody.segments;
      setSegments(loaded);
      const allCells = [...new Set(loaded.flatMap((segment) => segment.h3_cells))];
      cells.current = allCells;
      await fetch("/v1/demo/reset", { method: "POST" });
      setFeatures({});
      setLog([]);
      await loadRegion(allCells);
      if (stopped) return;
      connect(allCells);
    }

    function connect(allCells: string[]) {
      socket = new WebSocket(`${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/v1/map/stream`);
      if (stopped) {
        socket.close();
        return;
      }
      socket.onopen = () => {
        socket?.send(JSON.stringify({ type: "subscribe", cells: allCells }));
        void loadRegion(allCells);
      };
      socket.onmessage = (event) => {
        const message = JSON.parse(event.data);
        if (message.type === "subscribed") {
          sequences.current = { ...sequences.current, ...message.sequences };
          return;
        }
        if (message.type === "reset") {
          setLog((current) => [`reset: ${message.reason}`, ...current].slice(0, 40));
          void loadRegion(cells.current);
          return;
        }
        if (message.type === "change") {
          void acceptChange(message as Change);
        }
      };
      socket.onclose = () => {
        if (stopped) return;
        window.setTimeout(() => {
          if (!stopped) connect(allCells);
        }, 1000);
      };
    }

    async function loadRegion(allCells: string[]) {
      if (allCells.length === 0) return;
      const body = await fetch(`/v1/map/region?cells=${allCells.join(",")}&include_retired=true`).then((response) => response.json());
      sequences.current = body.sequences;
      const next: Record<string, Feature> = {};
      for (const feature of body.features as Feature[]) next[feature.feature_id] = feature;
      setFeatures(next);
    }

    async function acceptChange(change: Change) {
      if (suppress.current) {
        const last = sequences.current[change.cell] ?? 0;
        if (change.seq === last + 1) sequences.current[change.cell] = change.seq;
        return;
      }
      const last = sequences.current[change.cell] ?? 0;
      if (change.seq <= last) return;
      if (change.seq !== last + 1) {
        setLog((current) => [`gap on ${change.cell} at ${change.seq}`, ...current].slice(0, 40));
        const response = await fetch(`/v1/map/changes?cell=${encodeURIComponent(change.cell)}&after_seq=${last}`);
        if (response.status === 410) {
          await loadRegion(cells.current);
          return;
        }
        const page = await response.json();
        for (const item of page.changes as Change[]) {
          sequences.current[item.cell] = item.seq;
          storeFeature(item.feature);
          remember(item);
        }
        return;
      }
      sequences.current[change.cell] = change.seq;
      storeFeature(change.feature);
      remember(change);
    }

    function storeFeature(feature: Feature) {
      setFeatures((current) => {
        const next = { ...current };
        if (feature.state === "EXPIRED") delete next[feature.feature_id];
        else next[feature.feature_id] = feature;
        return next;
      });
    }

    function remember(change: Change) {
      // One feature update is published once per map cell. The log keeps one line per version.
      const key = `${change.feature.feature_id}:${change.feature.version}:${change.feature.state}`;
      if (seen.current.has(key)) return;
      seen.current.add(key);
      const line = `${change.feature.type} ${change.feature.state} v${change.feature.version} conf ${change.feature.confidence.toFixed(2)}`;
      setLog((current) => (current.includes(line) ? current : [line, ...current].slice(0, 40)));
    }

    void boot();
    const timer = window.setInterval(() => {
      fetch("/health")
        .then((response) => setHealth(response.ok ? "live" : "degraded"))
        .catch(() => setHealth("down"));
    }, 3000);
    return () => {
      stopped = true;
      socket?.close();
      window.clearInterval(timer);
    };
  }, []);

  function playFleet(token: number, group: { id: string; color: string; label: string }[]) {
    const span = roadSpan(segments);
    const travelMs = 7500;
    const gapMs = 700;
    const started = performance.now();
    const duration = gapMs * (group.length - 1) + travelMs;
    return new Promise<void>((resolve) => {
      const frame = (now: number) => {
        if (driveToken.current !== token) {
          resolve();
          return;
        }
        const elapsed = now - started;
        setCars(
          group.flatMap((car, index) => {
            const progress = (elapsed - index * gapMs) / travelMs;
            if (progress <= 0 || progress >= 1) return [];
            return [{ ...car, lng: span.from + (span.to - span.from) * progress }];
          }),
        );
        if (elapsed < duration) driveFrame.current = requestAnimationFrame(frame);
        else {
          setCars([]);
          resolve();
        }
      };
      cancelAnimationFrame(driveFrame.current);
      driveFrame.current = requestAnimationFrame(frame);
    });
  }

  function makeFleet(name: string, count: number, labelStart: number) {
    return Array.from({ length: count }, (_, index) => ({
      id: `${name}-${labelStart + index}-${Date.now()}`,
      color: CAR_COLORS[(labelStart + index - 1) % CAR_COLORS.length],
      label: `car ${labelStart + index}`,
    }));
  }

  async function showRegion() {
    const allCells = cells.current;
    if (allCells.length === 0) return;
    const body = await fetch(`/v1/map/region?cells=${allCells.join(",")}&include_retired=true`).then((response) => response.json());
    sequences.current = body.sequences;
    const next: Record<string, Feature> = {};
    for (const feature of body.features as Feature[]) next[feature.feature_id] = feature;
    setFeatures(next);
  }

  async function run(name: string) {
    const token = ++driveToken.current;
    cancelAnimationFrame(driveFrame.current);
    setCars([]);
    if (name === "drive") {
      setNote("Three cars are crossing.");
      await playFleet(token, makeFleet(name, 3, 1));
      if (driveToken.current !== token) return;
      suppress.current = true;
      const disputed = await fetch("/v1/demo/scenarios/drive?wave=1", { method: "POST" });
      suppress.current = false;
      if (driveToken.current !== token) return;
      await showRegion();
      const disputedBody = await disputed.json();
      if (!disputed.ok) {
        setNote(disputedBody.detail || "scenario failed");
        return;
      }
      setNote("Disputed. A second group follows.");
      await new Promise((resolve) => window.setTimeout(resolve, 2500));
      if (driveToken.current !== token) return;
      setNote("Three more cars are resolving it.");
      await playFleet(token, makeFleet(name, 3, 4));
      if (driveToken.current !== token) return;
      suppress.current = true;
      const resolved = await fetch("/v1/demo/scenarios/drive?wave=2", { method: "POST" });
      suppress.current = false;
      if (driveToken.current !== token) return;
      await showRegion();
      const resolvedBody = await resolved.json();
      setNote(resolved.ok ? "Dispute resolved." : resolvedBody.detail || "scenario failed");
      return;
    }
    const count = name === "closure" || name === "late" ? 3 : 1;
    setNote(count === 3 ? "Three cars are crossing." : "A car is crossing.");
    await playFleet(token, makeFleet(name, count, 1));
    if (driveToken.current !== token) return;
    suppress.current = true;
    const response = await fetch(`/v1/demo/scenarios/${name}`, { method: "POST" });
    suppress.current = false;
    if (driveToken.current !== token) return;
    await showRegion();
    const body = await response.json();
    setNote(response.ok ? `${body.scenario} ${body.status}` : body.detail || "scenario failed");
  }

  const bounds = boundsOf(segments);
  const rows = Object.values(features).sort((a, b) => a.segment_id.localeCompare(b.segment_id));

  return (
    <div className="app">
      <aside>
        <p className="eyebrow">Operator console</p>
        <h1>City map state</h1>
        <div className="status">
          <span className={`dot ${health === "live" ? "ok" : health === "..." ? "" : "down"}`} />
          API {health}
        </div>
        <div className="scenarios">
          {SCENARIOS.map((scenario) => (
            <button key={scenario.name} onClick={() => void run(scenario.name)}>
              <strong>{scenario.title}</strong>
              <span>{scenario.detail}</span>
            </button>
          ))}
        </div>
        <p className="note">{note}</p>
      </aside>
      <main>
        <div className="legend">
          {Object.entries(STATE_COLOR).map(([state, color]) => (
            <span key={state}>
              <i className="swatch" style={{ background: color, color }} />
              {reportLabel(state).toLowerCase()}
            </span>
          ))}
        </div>
        <div className="map-wrap">
          {rows.length === 0 && <p className="empty-map">No open reports</p>}
          <svg viewBox="0 0 1000 640">
            {segments.map((segment) => {
              const path = segment.points
                .map((point) => {
                  const projected = project(point, bounds);
                  return `${projected.x},${projected.y}`;
                })
                .join(" ");
              return <polyline key={segment.segment_id} points={path} fill="none" stroke="#292524" strokeWidth="6" />;
            })}
            {rows.map((feature, index) => {
              const projected = project(feature.position, bounds);
              const color = STATE_COLOR[feature.state] || "#444";
              const above = index % 2 === 0;
              const labelY = projected.y + (above ? -36 : 28) + Math.floor(index / 2) * (above ? -18 : 18);
              return (
                <g key={feature.feature_id}>
                  <circle cx={projected.x} cy={projected.y} r="22" fill={color} opacity="0.18">
                    <animate attributeName="r" values="18;26;18" dur="1.8s" repeatCount="indefinite" />
                  </circle>
                  <circle cx={projected.x} cy={projected.y} r="11" fill={color} stroke="#fff" strokeWidth="3" />
                  <text
                    x={projected.x}
                    y={labelY}
                    textAnchor="middle"
                    fontSize="15"
                    fontWeight="700"
                    fill={color}
                    fontFamily="ui-sans-serif, system-ui"
                  >
                    {reportLabel(feature.state)} {feature.confidence.toFixed(2)}
                  </text>
                </g>
              );
            })}
            {cars.map((car) => {
              const projected = project({ lat: 12.9716, lng: car.lng }, bounds);
              return (
                <g key={car.id}>
                  <rect x={projected.x - 19} y={projected.y - 40} width="38" height="20" rx="5" fill={car.color} />
                  <text x={projected.x} y={projected.y - 26} textAnchor="middle" fontSize="12" fill="#fff" fontFamily="ui-sans-serif, system-ui">
                    {car.label}
                  </text>
                </g>
              );
            })}
          </svg>
        </div>
        <table>
          <thead>
            <tr>
              <th>Type</th>
              <th>State</th>
              <th>Confidence</th>
              <th>Support</th>
              <th>Oppose</th>
              <th>Version</th>
              <th>Segment</th>
            </tr>
          </thead>
          <tbody>
            {rows.length === 0 ? (
              <tr>
                <td colSpan={7}>No open reports.</td>
              </tr>
            ) : (
              rows.map((feature) => (
                <tr key={feature.feature_id}>
                  <td>{feature.type}</td>
                  <td>
                    <span className="pill" style={{ background: STATE_COLOR[feature.state] }}>
                      {reportLabel(feature.state)}
                    </span>
                  </td>
                  <td style={{ color: STATE_COLOR[feature.state], fontWeight: 700 }}>
                    {feature.confidence.toFixed(2)}
                  </td>
                  <td>{feature.support_count}</td>
                  <td>{feature.oppose_count}</td>
                  <td>{feature.version}</td>
                  <td>{feature.segment_id}</td>
                </tr>
              ))
            )}
          </tbody>
        </table>
        <div className="log">
          {log.length === 0 ? <div>Waiting for a change.</div> : log.map((line, index) => <div key={index}>{line}</div>)}
        </div>
      </main>
    </div>
  );
}

function reportLabel(state: string) {
  return state === "RETIRED" ? "RESOLVED" : state;
}

function roadSpan(segments: Segment[]) {
  const lngs = segments
    .flatMap((segment) => segment.points)
    .filter((point) => Math.abs(point.lat - 12.9716) < 0.0002)
    .map((point) => point.lng);
  if (lngs.length < 2) return { from: 77.59, to: 77.599 };
  return { from: Math.min(...lngs), to: Math.max(...lngs) };
}

function boundsOf(segments: Segment[]) {
  const points = segments.flatMap((segment) => segment.points);
  if (points.length === 0) return { minLat: 0, maxLat: 1, minLng: 0, maxLng: 1 };
  const lats = points.map((point) => point.lat);
  const lngs = points.map((point) => point.lng);
  const padLat = Math.max((Math.max(...lats) - Math.min(...lats)) * 0.2, 0.0008);
  const padLng = Math.max((Math.max(...lngs) - Math.min(...lngs)) * 0.08, 0.0004);
  return {
    minLat: Math.min(...lats) - padLat,
    maxLat: Math.max(...lats) + padLat,
    minLng: Math.min(...lngs) - padLng,
    maxLng: Math.max(...lngs) + padLng,
  };
}

function project(point: Point, bounds: { minLat: number; maxLat: number; minLng: number; maxLng: number }) {
  return {
    x: 40 + ((point.lng - bounds.minLng) / (bounds.maxLng - bounds.minLng)) * 920,
    y: 40 + ((bounds.maxLat - point.lat) / (bounds.maxLat - bounds.minLat)) * 560,
  };
}
