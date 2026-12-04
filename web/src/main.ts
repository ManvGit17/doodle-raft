import { Board } from "./draw";
import { ClusterView } from "./cluster";
import { Net } from "./net";
import type { ClusterStatus, Command, Point } from "./types";

const $ = <T extends HTMLElement>(id: string) => document.getElementById(id) as T;

const COLORS = ["#4cc9f0", "#f72585", "#ffd166", "#06d6a0", "#f8f9fa", "#9b5de5"];
const MAX_SEGMENT = 400; // server accepts 512 points per segment

const board = new Board($("ink"), $("overlay"), $("surface"));
const view = new ClusterView($<HTMLElement>("graph") as unknown as SVGSVGElement, $("nodeRows"));

let lastCluster: ClusterStatus | null = null;
let connText = "connecting…";

// Strokes this browser drew that are not fully committed yet.
const mine = new Map<string, { outstanding: number; done: boolean }>();

const net = new Net(
  {
    onReset(v, stale) {
      board.reset(v);
      $("stale").hidden = !stale;
    },
    onEvent(ev) {
      if (ev.index <= board.index) return;
      if (ev.op === "clear") {
        board.clear(ev.index);
      } else if (ev.stroke) {
        board.addSegment(ev.index, ev.stroke);
      }
    },
    onAck(cmd: Command) {
      if (cmd.op !== "stroke" || !cmd.stroke) return;
      const m = mine.get(cmd.stroke.id);
      if (!m) return;
      m.outstanding--;
      if (m.done && m.outstanding <= 0) {
        mine.delete(cmd.stroke.id);
        board.pendingDrop(cmd.stroke.id);
      }
    },
    onStatus(s) {
      connText = s.connected ? `connected to <b>n${s.node}</b>` : `<span class="bad">reconnecting…</span>`;
      const q = net.queued;
      $("pending").textContent = q > 0 ? `${q} waiting for commit` : "";
      renderConn();
    },
  },
  location.origin,
);

function renderConn(): void {
  let extra = "";
  if (lastCluster) {
    const lead = lastCluster.nodes.find((n) => n.up && n.role === "leader");
    const term = Math.max(...lastCluster.nodes.map((n) => n.term));
    extra = ` · leader ${lead ? "<b>n" + lead.id + "</b>" : '<span class="bad">none</span>'} · term ${term}`;
  }
  $("conn").innerHTML = connText + extra;
}

// --- tools ------------------------------------------------------------------

let color = COLORS[0];
let size = 6;
let erasing = false;

const swatches = $("swatches");
function renderSwatches(): void {
  swatches.replaceChildren(
    ...COLORS.map((c) => {
      const b = document.createElement("button");
      b.className = "swatch";
      b.style.background = c;
      b.title = c;
      b.setAttribute("aria-label", `Colour ${c}`);
      b.setAttribute("aria-pressed", String(c === color && !erasing));
      b.onclick = () => {
        color = c;
        setEraser(false);
        ($("color") as HTMLInputElement).value = c;
        renderSwatches();
      };
      return b;
    }),
  );
}
renderSwatches();

($("color") as HTMLInputElement).oninput = (e) => {
  color = (e.target as HTMLInputElement).value;
  setEraser(false);
  renderSwatches();
};

const sizeInput = $("size") as HTMLInputElement;
function renderSize(): void {
  const d = $("sizeDot");
  const px = Math.max(3, Math.min(22, size / 2.5));
  d.style.width = d.style.height = px + "px";
}
sizeInput.oninput = () => {
  size = Number(sizeInput.value);
  renderSize();
};
renderSize();

function setEraser(on: boolean): void {
  erasing = on;
  $("eraser").setAttribute("aria-pressed", String(on));
  renderSwatches();
}
$("eraser").onclick = () => setEraser(!erasing);
window.addEventListener("keydown", (e) => {
  if (e.key.toLowerCase() === "e" && !(e.target instanceof HTMLInputElement)) setEraser(!erasing);
});

$("clear").onclick = () => {
  if (!confirm("Clear the canvas for everyone?")) return;
  net.enqueue(() => ({ client: "", seq: 0, op: "clear" }));
};

// --- drawing ----------------------------------------------------------------

let strokeNo = 0;
let current: { id: string; last: Point } | null = null;
const ink = $("ink");

function far(a: Point, b: Point): boolean {
  return Math.hypot(a[0] - b[0], a[1] - b[1]) > 0.0015;
}

function addPoints(id: string, pts: Point[]): void {
  const base = { color: erasing ? "#000000" : color, size: erasing ? Math.max(size, 14) : size, erase: erasing || undefined };
  board.pendingAdd(id, { id, ...base }, pts);
  // Fold points into the last queued segment of this stroke if it has not
  // been sent yet; otherwise queue a new segment.
  const tail = net.tail();
  if (tail && tail.op === "stroke" && tail.stroke?.id === id && tail.stroke.points.length + pts.length <= MAX_SEGMENT) {
    tail.stroke.points.push(...pts);
    return;
  }
  const m = mine.get(id) ?? { outstanding: 0, done: false };
  m.outstanding++;
  mine.set(id, m);
  net.enqueue(() => ({ client: "", seq: 0, op: "stroke", stroke: { id, ...base, points: [...pts] } }));
}

ink.addEventListener("pointerdown", (e) => {
  const p = board.toPoint(e);
  if (!p) return;
  ink.setPointerCapture(e.pointerId);
  const id = `${net.clientId.slice(0, 6)}-${++strokeNo}`;
  current = { id, last: p };
  addPoints(id, [p]);
  e.preventDefault();
});

ink.addEventListener("pointermove", (e) => {
  if (!current) return;
  const events = typeof e.getCoalescedEvents === "function" ? e.getCoalescedEvents() : [e];
  const pts: Point[] = [];
  for (const ce of events.length ? events : [e]) {
    const p = board.toPoint(ce);
    if (p && far(p, current.last)) {
      pts.push(p);
      current.last = p;
    }
  }
  if (pts.length) addPoints(current.id, pts);
});

function endStroke(): void {
  if (!current) return;
  const m = mine.get(current.id);
  if (m) {
    m.done = true;
    if (m.outstanding <= 0) {
      mine.delete(current.id);
      board.pendingDrop(current.id);
    }
  }
  current = null;
}
ink.addEventListener("pointerup", endStroke);
ink.addEventListener("pointercancel", endStroke);

// --- cluster view and chaos panel --------------------------------------------

async function poll(): Promise<void> {
  try {
    lastCluster = await net.api<ClusterStatus>("/api/cluster");
    view.update(lastCluster);
    renderNodeChaos(lastCluster);
    renderConn();
  } catch {
    // The node we use is down; the WebSocket failover will move us.
  }
  window.setTimeout(poll, 500);
}

function leaderId(): number | undefined {
  return lastCluster?.nodes.find((n) => n.up && n.role === "leader")?.id;
}

async function chaos(body: object, label: string): Promise<void> {
  const msg = $("chaosMsg");
  try {
    lastCluster = await net.api<ClusterStatus>("/api/chaos", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    view.update(lastCluster);
    msg.textContent = label;
  } catch (e) {
    msg.textContent = `failed: ${(e as Error).message}`;
  }
}

async function allLinks(link: object, label: string): Promise<void> {
  const ids = lastCluster?.nodes.map((n) => n.id) ?? [];
  for (let i = 0; i < ids.length; i++) {
    for (let j = i + 1; j < ids.length; j++) {
      await chaos({ action: "link", from: ids[i], to: ids[j], link }, label);
    }
  }
}

document.querySelectorAll<HTMLButtonElement>("[data-chaos]").forEach((b) => {
  b.onclick = () => {
    const ids = lastCluster?.nodes.map((n) => n.id) ?? [];
    const lead = leaderId();
    switch (b.dataset.chaos) {
      case "isolate-leader":
        if (lead) void chaos({ action: "isolate", node: lead }, `isolated leader n${lead}: watch the others elect a new one`);
        break;
      case "split": {
        // The leader plus one follower on one side, everyone else on the other.
        const first = lead ?? ids[0];
        const buddy = ids.find((id) => id !== first)!;
        const rest = ids.filter((id) => id !== first && id !== buddy);
        void chaos({ action: "partition", groups: [[first, buddy], rest] }, `partition {n${first}, n${buddy}} | {${rest.map((i) => "n" + i).join(", ")}}`);
        break;
      }
      case "slow":
        void allLinks({ delayMs: 120, jitterMs: 120 }, "every link: 120–240 ms delay, reordered");
        break;
      case "lossy":
        void allLinks({ drop: 0.3, dup: 0.1 }, "every link: 30% loss, 10% duplicates");
        break;
      case "heal":
        void chaos({ action: "heal" }, "network healed");
        break;
    }
  };
});

let renderedIds = "";
function renderNodeChaos(cs: ClusterStatus): void {
  const key = cs.nodes.map((n) => n.id).join(",");
  if (key === renderedIds) return;
  renderedIds = key;
  $("nodeChaos").replaceChildren(
    ...cs.nodes.map((n) => {
      const g = document.createElement("div");
      g.className = "group";
      const label = document.createElement("span");
      label.textContent = `n${n.id}`;
      const crash = document.createElement("button");
      crash.textContent = "Crash 3s";
      crash.title = "Kill this node; it restarts from its write-ahead log after 3 seconds";
      crash.onclick = () => void chaos({ action: "crash", node: n.id, downMs: 3000 }, `crashed n${n.id}; it restarts from its WAL in 3 s`);
      const iso = document.createElement("button");
      iso.textContent = "Isolate";
      iso.onclick = () => void chaos({ action: "isolate", node: n.id }, `isolated n${n.id}`);
      g.append(label, crash, iso);
      return g;
    }),
  );
}

net.start();
void poll();
