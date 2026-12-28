import { useEffect, useState } from "react";
import { fetchOverview, type Overview, type QueueRow, type Status } from "./api";
import { duration, STATUS_LABEL } from "./format";
import { Jobs } from "./Jobs";

const REFRESH_MS = 5000;

export function App() {
  const [data, setData] = useState<Overview | null>(null);
  const [error, setError] = useState("");
  const [status, setStatus] = useState<Status | "">("");
  const [queue, setQueue] = useState("");
  const [paused, setPaused] = useState(false);

  useEffect(() => {
    let controller = new AbortController();
    const load = () => {
      controller.abort();
      controller = new AbortController();
      fetchOverview({ status, queue }, controller.signal)
        .then((next) => {
          setData(next);
          setError("");
        })
        .catch((e: Error) => {
          if (e.name !== "AbortError") setError(e.message);
        });
    };
    load();
    if (paused) return () => controller.abort();
    const timer = window.setInterval(() => {
      if (!document.hidden) load();
    }, REFRESH_MS);
    return () => {
      window.clearInterval(timer);
      controller.abort();
    };
  }, [status, queue, paused]);

  return (
    <div className="page">
      <header className="top">
        <div className="brand">
          <span className="logo" aria-hidden="true" />
          <h1>PGQueue</h1>
          <span className="muted">Jobs</span>
        </div>
        <button type="button" className="live" onClick={() => setPaused((p) => !p)}>
          <span className={paused ? "dot paused" : "dot"} aria-hidden="true" />
          {paused ? "Paused · resume" : "Live · pause"}
        </button>
      </header>

      {error && <div className="banner">Couldn't refresh: {error}</div>}

      {data === null ? (
        !error && <p className="muted loading">Loading…</p>
      ) : (
        <>
          <Summary data={data} />
          <Queues queues={data.queues} statuses={data.statuses} />
          <Jobs
            data={data}
            status={status}
            queue={queue}
            onStatus={setStatus}
            onQueue={setQueue}
          />
        </>
      )}
    </div>
  );
}

function Summary({ data }: { data: Overview }) {
  const done = data.per_minute.reduce((a, b) => a + b, 0);
  const peak = Math.max(1, ...data.per_minute);
  return (
    <section className="summary">
      {data.statuses.map((s) => (
        <div key={s} className={`tile ${s === "dead" && data.totals[s] > 0 ? "alert" : ""}`}>
          <span className={`label st-${s}`}>{STATUS_LABEL[s]}</span>
          <strong>{data.totals[s].toLocaleString()}</strong>
        </div>
      ))}
      <div className="tile wide">
        <span className="label">Done in the last hour</span>
        <strong>{done.toLocaleString()}</strong>
        <div className="spark" title="Jobs succeeded per minute, oldest on the left">
          {data.per_minute.map((n, i) => (
            <span key={i} style={{ height: `${Math.max(4, (100 * n) / peak)}%` }} title={`${n}`} />
          ))}
        </div>
      </div>
    </section>
  );
}

function Queues({ queues, statuses }: { queues: QueueRow[]; statuses: Status[] }) {
  return (
    <section className="card">
      <h2>Queues</h2>
      {queues.length === 0 ? (
        <p className="muted empty">No jobs yet.</p>
      ) : (
        <div className="scroll">
          <table>
            <thead>
              <tr>
                <th>Queue</th>
                {statuses.map((s) => (
                  <th key={s} className="num">
                    {STATUS_LABEL[s]}
                  </th>
                ))}
                <th className="num">Oldest waiting</th>
              </tr>
            </thead>
            <tbody>
              {queues.map((q) => (
                <tr key={q.name}>
                  <td className="mono">{q.name}</td>
                  {statuses.map((s) => (
                    <td key={s} className={`num ${q.counts[s] ? "" : "zero"}`}>
                      {q.counts[s].toLocaleString()}
                    </td>
                  ))}
                  <td className="num">
                    {q.oldest_ready_seconds === null ? (
                      <span className="zero">—</span>
                    ) : (
                      duration(q.oldest_ready_seconds * 1000)
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}
