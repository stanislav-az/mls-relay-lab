import type { Command, Snapshot, TracePage } from "./types.js";

export class RunMissing extends Error {}

async function request<T>(path: string, body?: Command | { scenario: "demo" }): Promise<T> {
  const response = await fetch(path, {
    signal: AbortSignal.timeout(15000),
    ...(body && {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  });
  if (response.status === 404) throw new RunMissing();
  if (!response.ok) throw new Error("Request failed");
  return response.json();
}

export function createRun() {
  return request<{ runId: number }>("/runs", { scenario: "demo" });
}

export function command(id: number, input: Command) {
  return request<Snapshot>(`/runs/${id}/commands`, input);
}

export function snapshot(id: number) {
  return request<Snapshot>(`/runs/${id}`);
}

export function events(id: number, after: number) {
  return request<TracePage>(`/runs/${id}/events?after=${after}&limit=50`);
}

export function live(id: number) {
  const url = new URL(`/runs/${id}/live`, location.href);
  url.protocol = location.protocol === "https:" ? "wss:" : "ws:";
  return new WebSocket(url);
}
