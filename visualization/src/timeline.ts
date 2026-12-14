import { byId, faultNames, title } from "./view.js";
import type { TraceEvent } from "./types.js";

const tones: Record<string, string> = {
  prepared: "violet", admitted: "blue", applied: "green", acknowledged: "green",
  completed: "green", stale: "amber", duplicate: "amber", blocked: "amber",
  dropped: "red", ack_lost: "red", failed: "red", fault: "amber", waiting: "amber",
  relay_restarted: "violet", receipt_recovered: "blue", link_paused: "amber", link_resumed: "green",
};

function eventName(kind: string) {
  return kind === "ack_lost" ? "ACK lost" : title(kind);
}

function route(event: TraceEvent) {
  const { sender, recipient, actor, kind } = event;
  if (kind === "acknowledged" || kind === "ack_lost") {
    return recipient ? `${title(recipient)} → Relay` : "Relay";
  }
  if (sender && recipient) return `${title(sender)} → ${title(recipient)}`;
  if (actor || sender) return title((actor ?? sender)!);
  return kind === "relay_restarted" ? "Relay" : "Run";
}

function message(event: TraceEvent) {
  if (event.fault) return faultNames[event.fault];
  const operation = event.operation === "update" ? "Self-update" : title(event.operation ?? "");
  if (event.messageKind === "application" && event.kind === "applied") return "Application decrypted";
  const target = event.target ? ` ${title(event.target)}` : "";
  const type = event.messageKind && event.messageKind !== "application" ? ` · ${title(event.messageKind)}` : "";
  return operation ? operation + target + type : "—";
}

function rowFor(event: TraceEvent) {
  const row = document.createElement("tr");
  const cell = (value: string | number | null) => {
    const cell = row.insertCell();
    cell.textContent = value === null ? "—" : String(value);
    return cell;
  };
  cell(event.eventId);
  cell(event.tick);
  const tag = document.createElement("span");
  tag.className = "tag";
  tag.dataset.tone = tones[event.kind] ?? "neutral";
  tag.textContent = eventName(event.kind);
  row.insertCell().append(tag);
  cell(route(event));
  cell(message(event));
  cell(event.submissionId);
  cell(event.sequence);
  cell(event.expectedPosition === null ? event.position : `${event.position} · expected ${event.expectedPosition}`);
  const epoch = cell(event.relayEpoch);
  if (event.baseEpoch !== null) epoch.title = `Submission base epoch ${event.baseEpoch}`;
  return row;
}

export function timeline() {
  const history: TraceEvent[] = [];
  const kinds = new Set<string>();
  const device = byId<HTMLSelectElement>("device-filter");
  const kind = byId<HTMLSelectElement>("kind-filter");
  const follow = byId<HTMLInputElement>("follow");
  const scroll = byId("scroll");
  const rows = byId<HTMLTableSectionElement>("events");

  function followLatest() {
    if (follow.checked) scroll.scrollTop = 0;
  }

  function update(events: TraceEvent[]) {
    const fragment = document.createDocumentFragment();
    for (const event of events) {
      if (kind.value && event.kind !== kind.value) continue;
      if (device.value && ![event.actor, event.sender, event.recipient, event.target]
          .some(name => name === device.value)) continue;
      fragment.prepend(rowFor(event));
    }

    // Pages arrive in ascending ID order. Put the reversed page above older rows.
    if (!follow.checked && rows.rows.length && fragment.childElementCount) {
      // Keep the same events in view as new rows push them down.
      const previousTop = scroll.scrollTop;
      const previousHeight = rows.offsetHeight;
      rows.prepend(fragment);
      scroll.scrollTop = previousTop + (rows.offsetHeight - previousHeight);
    } else {
      rows.prepend(fragment);
      followLatest();
    }
    const shown = rows.rows.length;
    byId("count").textContent = shown === history.length ? String(shown) : `${shown} / ${history.length}`;
    byId("empty").hidden = shown > 0;
    if (!shown && history.length) {
      byId("empty-title").textContent = "No matching events";
      byId("empty-help").textContent = "Change the device or event filter to show more of the trace.";
    }
  }

  device.onchange = kind.onchange = () => {
    rows.replaceChildren();
    scroll.scrollTop = 0;
    update(history);
  };
  follow.onchange = followLatest;

  return (events: TraceEvent[]) => {
    history.push(...events);
    for (const { kind: name } of events) {
      if (!kinds.has(name)) {
        kind.add(new Option(eventName(name), name));
        kinds.add(name);
      }
    }
    update(events);
  };
}
