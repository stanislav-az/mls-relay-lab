import * as api from "./api.js";
import type { Snapshot, TraceEvent } from "./types.js";

export type Connection = "connecting" | "live" | "reconnecting" | "offline" | "missing";

interface Observer {
  connection(state: Connection): void;
  snapshot(value: Snapshot): void;
  append(events: TraceEvent[]): void;
}

// One instance per attached run. Only the HTTP page consumer moves the cursor.
// A notice arriving during a fetch raises the target for the same reader.
export class Session {
  private cursor = 0;
  private target = 0;
  private reading = false;
  private refreshRequested = false;
  private stopped = false;
  private socket?: WebSocket;
  private reconnectTimer?: number;
  private retryTimer?: number;
  private backoff = 500;

  constructor(readonly id: number, private view: Observer) {}

  connect() {
    if (this.stopped) return;
    const socket = api.live(this.id);
    this.socket = socket;
    const deadline = window.setTimeout(() => socket.close(), 8000);
    socket.onopen = () => {
      clearTimeout(deadline);
      this.backoff = 500;
      this.refresh();
    };
    socket.onmessage = ({ data }) => {
      try {
        const hint = JSON.parse(data);
        if (hint.type === "eventsAvailable" && Number.isSafeInteger(hint.latestEventId)
            && hint.latestEventId > this.cursor) {
          this.refresh(hint.latestEventId);
        }
      } catch {
        // A malformed hint cannot be used as a cursor. Recheck durable state.
        this.refresh();
      }
    };
    socket.onclose = () => {
      clearTimeout(deadline);
      if (this.stopped) return;
      this.view.connection("reconnecting");
      this.reconnectTimer = window.setTimeout(() => this.connect(), this.backoff);
      this.backoff = Math.min(this.backoff * 2, 10000);
      // HTTP remains usable if the upgrade fails or the socket disconnects.
      this.refresh();
    };
  }

  close() {
    this.stopped = true;
    clearTimeout(this.reconnectTimer);
    clearTimeout(this.retryTimer);
    this.socket?.close();
  }

  refresh(advertised = 0) {
    if (this.stopped) return;
    this.target = Math.max(this.target, advertised);
    this.refreshRequested = true;
    if (!this.reading) void this.read();
  }

  private async read() {
    this.reading = true;
    clearTimeout(this.retryTimer);
    try {
      while (this.refreshRequested && !this.stopped) {
        this.refreshRequested = false;
        const state = await api.snapshot(this.id);
        if (this.stopped) return;
        // IDs are process-local. Do not mix history with a restarted server.
        if (state.runId !== this.id || state.traceCursor < this.cursor) throw new api.RunMissing();
        this.target = Math.max(this.target, state.traceCursor);
        let more = false;
        while (more || this.cursor < this.target) {
          const page = await api.events(this.id, this.cursor);
          if (this.stopped) return;
          let last = this.cursor;
          for (const event of page.events) {
            if (!Number.isSafeInteger(event.eventId) || event.eventId <= last) {
              throw new Error("Unordered trace");
            }
            last = event.eventId;
          }
          if (last === this.cursor || page.nextAfter !== last) throw new Error("Invalid cursor");
          this.view.append(page.events);
          this.cursor = last;
          more = page.hasMore;
        }
        // A page may include rows committed after the snapshot was captured.
        if (state.traceCursor !== this.cursor) {
          this.refreshRequested = true;
          continue;
        }
        this.view.snapshot(state);
        this.view.connection(this.socket?.readyState === WebSocket.OPEN ? "live" : "reconnecting");
      }
    } catch (error) {
      if (this.stopped) return;
      if (error instanceof api.RunMissing) {
        this.close();
        this.view.connection("missing");
      } else {
        this.view.connection("offline");
        this.retryTimer = window.setTimeout(() => this.refresh(), 2500);
      }
    } finally {
      this.reading = false;
    }
  }
}
