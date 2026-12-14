import type { Actor, Command, Device, Fault, Snapshot } from "./types.js";

export function byId<T extends HTMLElement = HTMLElement>(id: string): T {
  return document.getElementById(id) as T;
}

export function title(value: string) {
  return value.charAt(0).toUpperCase() + value.slice(1).replaceAll("_", " ");
}

export const faultNames: Record<Fault, string> = {
  offline: "Offline",
  delay_head: "Delay first delivery",
  drop_delivery: "Drop delivery",
  drop_ack: "Drop ACK",
};

const phases: Record<string, string> = {
  addBob: "Alice adds Bob",
  sendHello: "Send Bob an encrypted message",
  prepareRace: "Prepare competing Commits",
  resolveRace: "Resolve Alice and Bob’s Commit race",
  retryAck: "Retry Bob’s lost acknowledgment",
  sendUpdateMessage: "Drop the next delivery to Alice",
  retryUpdateMessage: "Retry the delivery to Alice",
  addCharlie: "Retry Charlie’s Add and restart the relay",
  sendGreeting: "Attempt delivery before Charlie’s Welcome",
  deliverWelcome: "Deliver Charlie’s Welcome",
  retryGreeting: "Retry Charlie’s message",
  removeCharlie: "Remove Charlie while offline",
  sendFarewell: "Send an application message after removal",
  catchUp: "Deliver Charlie’s removal",
};

function membership(actor: Actor, projected: boolean) {
  if (actor.joined) return projected ? "Member" : "Removal pending";
  if (projected) return "Awaiting Welcome";
  return actor.appliedThrough > 0 ? "Removed" : "Not joined";
}

function actorCard(device: Device, send: (input: Command) => void) {
  const template = byId<HTMLTemplateElement>("actor");
  const card = template.content.querySelector("article")!.cloneNode(true) as HTMLElement;
  const field = (selector: string) => card.querySelector<HTMLElement>(selector)!;
  const name = title(device);
  field(".avatar").dataset.device = device;
  field(".avatar").textContent = name[0];
  field("h3").textContent = name;
  const button = card.querySelector("button")!;
  button.onclick = () => send({
    type: button.dataset.paused === "true" ? "resumeLink" : "pauseLink",
    device,
  });
  byId("actors").append(card);

  return (actor: Actor, projected: boolean) => {
    const { link, appliedThrough, queuedThrough, acknowledgedThrough } = actor;
    card.dataset.state = !link.online ? "offline" : link.fault ? "fault" : "online";
    field(".link").textContent = link.paused ? "Paused" : link.fault ? faultNames[link.fault] : "Online";
    field(".membership").textContent = membership(actor, projected);
    field(".applied-epoch").textContent = actor.appliedEpoch?.toString() ?? "—";
    field(".applied").textContent = String(appliedThrough);
    field(".ack").textContent = String(acknowledgedThrough);
    field(".queued").textContent = String(queuedThrough);
    field(".applied").dataset.behind = String(appliedThrough < queuedThrough);
    field(".ack").dataset.behind = String(acknowledgedThrough < appliedThrough);
    const notes = [];
    if (actor.pendingCommitId) notes.push(`Pending Commit · ${actor.pendingCommitId}`);
    if (actor.outstanding) notes.push(`${actor.outstanding} unacknowledged`);
    field(".pending").hidden = !notes.length;
    field(".pending").textContent = notes.join(" · ");

    const action = link.paused ? "Resume" : "Pause";
    button.dataset.paused = String(link.paused);
    button.setAttribute("aria-label", `${action} ${name}’s link`);
    field("button span").textContent = action;
    button.querySelector("use")!.setAttribute("href", link.paused ? "#resume" : "#pause");
  };
}

export function network(send: (input: Command) => void) {
  const cards = new Map<Device, ReturnType<typeof actorCard>>();
  return (state: Snapshot) => {
    const { relay, status, authenticatorAgreement: agreement } = state;
    byId("workspace").hidden = false;
    byId("loading").hidden = true;
    byId("tick").textContent = `Tick ${state.tick}`;
    const badge = byId("status");
    badge.textContent = title(status);
    badge.dataset.tone = { ready: "blue", waiting: "amber", completed: "green", failed: "red" }[status];
    const phase = phases[state.phase] ?? state.phase;
    byId("phase").textContent = {
      ready: `Next · ${phase}`,
      waiting: `${phase} · Check paused links or step again`,
      completed: "Demo complete · Inspect the timeline or start a new run",
      failed: `Stopped during “${phase}” · Inspect the last events`,
    }[status];

    byId("epoch").textContent = String(relay.epoch);
    byId("sequence").textContent = String(relay.sequence);
    byId("members").textContent = relay.members.map(title).join(", ");
    const comparison = byId("agreement");
    comparison.textContent = agreement === null ? "Catching up" : agreement ? "✓ In sync" : "Mismatch";
    comparison.dataset.tone = agreement === null ? "neutral" : agreement ? "green" : "red";
    for (const actor of state.actors) {
      if (!cards.has(actor.device)) cards.set(actor.device, actorCard(actor.device, send));
      cards.get(actor.device)!(actor, relay.members.includes(actor.device));
    }
  };
}
