import * as api from "./api.js";
import { Session, type Connection } from "./synchronization.js";
import { timeline } from "./timeline.js";
import type { Command } from "./types.js";
import { byId, network, title } from "./view.js";

const create = byId<HTMLButtonElement>("new-run");
const step = byId<HTMLButtonElement>("step");
const render = network(send);
const append = timeline();
let session: Session | undefined;
let busy = false;
let terminal = false;
let connected = false;
let renderedCursor = -1;
let commandCursor = 0;
let commandError = "";

function canSend() {
  // A command response can arrive before its events and new link state.
  return connected && !busy && !terminal && renderedCursor >= commandCursor;
}

function controls() {
  create.disabled = busy;
  const disabled = !canSend();
  step.disabled = disabled;
  for (const button of document.querySelectorAll<HTMLButtonElement>("#actors button")) {
    button.disabled = disabled;
  }
}

function problem(text: string) {
  byId("problem").hidden = !text;
  byId("problem").textContent = text;
}

function connection(state: Connection) {
  connected = state === "live" || state === "reconnecting";
  const label = byId("connection");
  label.dataset.state = state;
  label.textContent = title(state);
  if (state === "missing" || state === "offline") byId("loading").hidden = true;
  problem({
    missing: "This run is unavailable. Start a new run to continue.",
    offline: "Cannot refresh this run. Retrying the connection…",
    connecting: "",
    reconnecting: commandError,
    live: commandError,
  }[state]);
  controls();
}

async function send(input: Command) {
  if (!session || !canSend()) return;
  busy = true;
  commandError = "";
  problem("");
  controls();
  try {
    const result = await api.command(session.id, input);
    commandCursor = result.traceCursor;
    session.refresh(result.traceCursor);
  } catch {
    // The server may have committed even if the response was lost. Never
    // resubmit a step automatically. Require a fresh read before another one.
    commandError = "Command unconfirmed. Check the refreshed tick and link state before continuing.";
    problem(commandError);
    connected = false;
    session.refresh();
  } finally {
    busy = false;
    controls();
  }
}

async function newRun() {
  busy = true;
  controls();
  try {
    const { runId } = await api.createRun();
    const url = `/?run=${runId}`;
    if (location.search) {
      // Keep the previous run accessible via Back and isolate its in-flight reads.
      location.assign(url);
      return;
    }
    history.replaceState(null, "", url);
    attach(runId);
  } catch {
    byId("loading").hidden = true;
    problem("Could not create the demo. Check the server and try New run again.");
  }
  busy = false;
  controls();
}

function attach(id: number) {
  if (!Number.isSafeInteger(id) || id < 1) {
    connection("missing");
    return;
  }
  document.title = `Run #${id} · MLS Relay Lab`;
  byId("run-id").textContent = `Run #${id}`;
  session = new Session(id, {
    connection,
    append,
    snapshot(state) {
      terminal = state.status === "completed" || state.status === "failed";
      render(state);
      renderedCursor = state.traceCursor;
    },
  });
  session.connect();
}

step.onclick = () => send({ type: "step" });
create.onclick = () => newRun();
window.addEventListener("pagehide", () => session?.close());
window.addEventListener("pageshow", event => {
  if (event.persisted) location.reload();
});

const run = new URLSearchParams(location.search).get("run");
if (run === null) void newRun();
else {
  attach(Number(run));
  controls();
}
