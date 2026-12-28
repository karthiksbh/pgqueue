// Types and fetches for the JSON in pgqueue/views.py.

export type Status = "queued" | "running" | "succeeded" | "dead" | "cancelled";

export interface JobRow {
  id: number;
  task: string;
  queue: string;
  status: Status;
  priority: number;
  attempts: number;
  max_attempts: number;
  run_at: string;
  created_at: string;
  started_at: string | null;
  finished_at: string | null;
}

export interface QueueRow {
  name: string;
  counts: Record<Status, number>;
  oldest_ready_seconds: number | null;
}

export interface Overview {
  now: string;
  statuses: Status[];
  totals: Record<Status, number>;
  per_minute: number[];
  queues: QueueRow[];
  jobs: JobRow[];
}

export interface JobDetail {
  id: number;
  args: unknown[];
  kwargs: Record<string, unknown>;
  result: unknown;
  last_error: string;
  idempotency_key: string | null;
  lease_owner: string | null;
  lease_expires: string | null;
}

const root = document.getElementById("root") as HTMLElement;
const overviewUrl = root.dataset.api as string;
// The template renders the job URL for id 0; swap in the real id.
const jobUrl = (id: number) => (root.dataset.jobApi as string).replace(/0\/$/, `${id}/`);

async function getJson<T>(url: string, signal?: AbortSignal): Promise<T> {
  const response = await fetch(url, { signal, headers: { Accept: "application/json" } });
  if (!response.ok) {
    throw new Error(
      response.status === 403 ? "Your session has ended. Sign in again." : `HTTP ${response.status}`,
    );
  }
  return response.json() as Promise<T>;
}

export function fetchOverview(
  filters: { status: Status | ""; queue: string },
  signal: AbortSignal,
): Promise<Overview> {
  const params = new URLSearchParams();
  if (filters.status) params.set("status", filters.status);
  if (filters.queue) params.set("queue", filters.queue);
  const query = params.toString();
  return getJson<Overview>(query ? `${overviewUrl}?${query}` : overviewUrl, signal);
}

export function fetchJob(id: number, signal: AbortSignal): Promise<JobDetail> {
  return getJson<JobDetail>(jobUrl(id), signal);
}
