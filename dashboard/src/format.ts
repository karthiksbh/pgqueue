// Display helpers. Ages are measured against the server's clock (Overview.now),
// so a browser with a wrong clock still shows the right numbers.

import type { JobRow, Status } from "./api";

export const STATUS_LABEL: Record<Status, string> = {
  queued: "Queued",
  running: "Running",
  succeeded: "Succeeded",
  dead: "Dead",
  cancelled: "Cancelled",
};

export function duration(ms: number): string {
  if (ms < 1000) return `${Math.max(0, Math.round(ms))} ms`;
  const s = ms / 1000;
  if (s < 10) return `${s.toFixed(1)} s`;
  if (s < 60) return `${Math.round(s)} s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m} min ${Math.floor(s % 60)} s`;
  const h = Math.floor(m / 60);
  if (h < 24) return `${h} h ${m % 60} min`;
  return `${Math.floor(h / 24)} d ${h % 24} h`;
}

const since = (iso: string, now: number) => now - Date.parse(iso);

export function ago(iso: string, now: number): string {
  const ms = since(iso, now);
  return ms < 1000 ? "just now" : `${duration(ms)} ago`;
}

export function timing(job: JobRow, now: number): string {
  if (job.started_at && job.finished_at) {
    return duration(Date.parse(job.finished_at) - Date.parse(job.started_at));
  }
  if (job.status === "running" && job.started_at) {
    return `running ${duration(since(job.started_at, now))}`;
  }
  if (job.status === "queued") {
    const wait = since(job.run_at, now);
    return wait < 0 ? `starts in ${duration(-wait)}` : `waiting ${duration(wait)}`;
  }
  return "—";
}

export function dateTime(iso: string | null): string {
  return iso ? new Date(iso).toLocaleString() : "—";
}

export function json(value: unknown): string {
  return JSON.stringify(value, null, 2);
}

// "example.shop.tasks.send_invoice" -> ["example.shop.tasks.", "send_invoice"]
export function splitTask(task: string): [string, string] {
  const dot = task.lastIndexOf(".");
  return dot < 0 ? ["", task] : [task.slice(0, dot + 1), task.slice(dot + 1)];
}
