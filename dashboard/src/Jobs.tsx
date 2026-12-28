import { Fragment, useEffect, useState } from "react";
import { fetchJob, type JobDetail, type JobRow, type Overview, type Status } from "./api";
import { ago, dateTime, json, STATUS_LABEL, splitTask, timing } from "./format";

interface Props {
  data: Overview;
  status: Status | "";
  queue: string;
  onStatus: (status: Status | "") => void;
  onQueue: (queue: string) => void;
}

export function Jobs({ data, status, queue, onStatus, onQueue }: Props) {
  const [openId, setOpenId] = useState<number | null>(null);
  const now = Date.parse(data.now);
  const all = data.statuses.reduce((sum, s) => sum + data.totals[s], 0);
  const toggle = (id: number) => setOpenId((open) => (open === id ? null : id));

  return (
    <section className="card">
      <div className="card-head">
        <h2>Recent jobs</h2>
        <div className="filters">
          <div className="tabs" role="tablist" aria-label="Status">
            {(["", ...data.statuses] as const).map((s) => (
              <button
                key={s || "all"}
                type="button"
                role="tab"
                aria-selected={status === s}
                className={status === s ? "tab on" : "tab"}
                onClick={() => onStatus(s)}
              >
                {s ? STATUS_LABEL[s] : "All"}
                <span className="count">{(s ? data.totals[s] : all).toLocaleString()}</span>
              </button>
            ))}
          </div>
          <select value={queue} onChange={(e) => onQueue(e.target.value)} aria-label="Queue">
            <option value="">All queues</option>
            {data.queues.map((q) => (
              <option key={q.name} value={q.name}>
                {q.name}
              </option>
            ))}
          </select>
        </div>
      </div>

      {data.jobs.length === 0 ? (
        <p className="muted empty">No jobs match.</p>
      ) : (
        <div className="scroll">
          <table className="jobs">
            <thead>
              <tr>
                <th className="num">ID</th>
                <th>Task</th>
                <th className="hide-sm">Queue</th>
                <th>Status</th>
                <th className="num">Attempts</th>
                <th className="hide-sm">Created</th>
                <th className="num">Duration</th>
              </tr>
            </thead>
            <tbody>
              {data.jobs.map((job) => (
                <Fragment key={job.id}>
                  <Row job={job} now={now} open={openId === job.id} onToggle={toggle} />
                  {openId === job.id && <Detail job={job} />}
                </Fragment>
              ))}
            </tbody>
          </table>
        </div>
      )}
      <p className="muted foot">Showing the newest {data.jobs.length} matching jobs.</p>
    </section>
  );
}

function Row({
  job,
  now,
  open,
  onToggle,
}: {
  job: JobRow;
  now: number;
  open: boolean;
  onToggle: (id: number) => void;
}) {
  const [module, name] = splitTask(job.task);
  return (
    <tr
      className={open ? "row open" : "row"}
      tabIndex={0}
      aria-expanded={open}
      onClick={() => onToggle(job.id)}
      onKeyDown={(e) => {
        if (e.key === "Enter" || e.key === " ") {
          e.preventDefault();
          onToggle(job.id);
        }
      }}
    >
      <td className="num mono muted">{job.id}</td>
      <td className="task" title={job.task}>
        <span className="muted">{module}</span>
        <span className="mono">{name}</span>
      </td>
      <td className="mono hide-sm">{job.queue}</td>
      <td>
        <span className={`pill st-${job.status}`}>{STATUS_LABEL[job.status]}</span>
      </td>
      <td className="num">
        {job.attempts}
        <span className="muted"> / {job.max_attempts}</span>
      </td>
      <td className="hide-sm muted" title={dateTime(job.created_at)}>
        {ago(job.created_at, now)}
      </td>
      <td className="num">{timing(job, now)}</td>
    </tr>
  );
}

function Detail({ job }: { job: JobRow }) {
  const [detail, setDetail] = useState<JobDetail | null>(null);
  const [error, setError] = useState("");

  // Re-fetch when the job changes state, e.g. a running job finishing.
  useEffect(() => {
    const controller = new AbortController();
    fetchJob(job.id, controller.signal)
      .then(setDetail)
      .catch((e: Error) => {
        if (e.name !== "AbortError") setError(e.message);
      });
    return () => controller.abort();
  }, [job.id, job.status, job.attempts]);

  return (
    <tr className="detail">
      <td colSpan={7}>
        {error ? (
          <p className="banner">{error}</p>
        ) : detail === null ? (
          <p className="muted">Loading…</p>
        ) : (
          <div className="detail-grid">
            <dl>
              <dt>Task</dt>
              <dd className="mono">{job.task}</dd>
              <dt>Queue · priority</dt>
              <dd className="mono">
                {job.queue} · {job.priority}
              </dd>
              <dt>Run at</dt>
              <dd>{dateTime(job.run_at)}</dd>
              <dt>Started</dt>
              <dd>{dateTime(job.started_at)}</dd>
              <dt>Finished</dt>
              <dd>{dateTime(job.finished_at)}</dd>
              <dt>Worker</dt>
              <dd className="mono">{detail.lease_owner ?? "—"}</dd>
              <dt>Lease expires</dt>
              <dd>{dateTime(detail.lease_expires)}</dd>
              {detail.idempotency_key && (
                <>
                  <dt>Idempotency key</dt>
                  <dd className="mono">{detail.idempotency_key}</dd>
                </>
              )}
            </dl>
            <div className="blocks">
              <Block title="Arguments" body={json({ args: detail.args, kwargs: detail.kwargs })} />
              {detail.result !== null && <Block title="Result" body={json(detail.result)} />}
              {detail.last_error && <Block title="Last error" body={detail.last_error} error />}
            </div>
          </div>
        )}
      </td>
    </tr>
  );
}

function Block({ title, body, error = false }: { title: string; body: string; error?: boolean }) {
  return (
    <div>
      <h3>{title}</h3>
      <pre className={error ? "code err" : "code"}>{body}</pre>
    </div>
  );
}
