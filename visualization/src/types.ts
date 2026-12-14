export type Device = "alice" | "bob" | "charlie";
export type Fault = "offline" | "delay_head" | "drop_delivery" | "drop_ack";
export type Command = { type: "step" } | { type: "pauseLink" | "resumeLink"; device: Device };

export interface Actor {
  device: Device;
  joined: boolean;
  appliedEpoch: number | null;
  pendingCommitId: string | null;
  appliedThrough: number;
  acknowledgedThrough: number;
  queuedThrough: number;
  outstanding: number;
  link: { online: boolean; paused: boolean; fault: Fault | null };
}

export interface Snapshot {
  runId: number;
  scenario: "demo";
  tick: number;
  phase: string;
  status: "ready" | "waiting" | "completed" | "failed";
  traceCursor: number;
  relay: { epoch: number; members: Device[]; sequence: number };
  actors: Actor[];
  authenticatorAgreement: boolean | null;
}

export interface TraceEvent {
  eventId: number;
  tick: number;
  kind: string;
  relayEpoch: number;
  actor: Device | null;
  fault: Fault | null;
  sender: Device | null;
  submissionId: string | null;
  operation: "add" | "update" | "remove" | "application" | null;
  target: Device | null;
  baseEpoch: number | null;
  sequence: number | null;
  recipient: Device | null;
  position: number | null;
  messageKind: "commit" | "welcome" | "application" | null;
  expectedPosition: number | null;
}

export interface TracePage {
  events: TraceEvent[];
  nextAfter: number;
  hasMore: boolean;
}
