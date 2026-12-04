// Cluster view: nodes on a circle, coloured by role, with messages between
// them animated from the per-peer message counters each node reports.
// Partitioned links are drawn dashed red, slow or lossy links dashed amber.

import type { ClusterStatus, Link, NodeStatus } from "./types";

const SVG = "http://www.w3.org/2000/svg";

function el<K extends keyof SVGElementTagNameMap>(tag: K, attrs: Record<string, string | number> = {}): SVGElementTagNameMap[K] {
  const e = document.createElementNS(SVG, tag);
  for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, String(v));
  return e;
}

function roleColor(role: string): string {
  const v = { leader: "--leader", candidate: "--candidate", "pre-candidate": "--candidate", follower: "--follower" }[role];
  return `var(${v ?? "--down"})`;
}

function msgColor(type: string): string {
  if (type === "Snap") return "var(--m-snap)";
  if (type.endsWith("Resp")) return "var(--m-resp)";
  if (type.includes("Vote")) return "var(--m-vote)";
  return "var(--m-app)";
}

interface Dot {
  from: [number, number];
  to: [number, number];
  start: number;
  color: string;
  el: SVGCircleElement;
}

export class ClusterView {
  private pos = new Map<number, [number, number]>();
  private prevSent = new Map<string, number>();
  private dots: Dot[] = [];
  private edgeLayer = el("g");
  private dotLayer = el("g");
  private nodeLayer = el("g");

  constructor(svg: SVGSVGElement, private rows: HTMLElement) {
    svg.append(this.edgeLayer, this.dotLayer, this.nodeLayer);
    const tick = (t: number) => {
      this.animate(t);
      requestAnimationFrame(tick);
    };
    requestAnimationFrame(tick);
  }

  update(cs: ClusterStatus): void {
    const n = cs.nodes.length;
    cs.nodes.forEach((s, i) => {
      const a = -Math.PI / 2 + (2 * Math.PI * i) / n;
      this.pos.set(s.id, [150 + 100 * Math.cos(a), 132 + 92 * Math.sin(a)]);
    });
    this.drawEdges(cs.nodes);
    this.drawNodes(cs);
    this.drawRows(cs);
    this.spawnDots(cs.nodes);
  }

  private link(a: NodeStatus, b: NodeStatus): Link {
    return a.links?.[String(b.id)] ?? {};
  }

  private drawEdges(nodes: NodeStatus[]): void {
    this.edgeLayer.replaceChildren();
    for (let i = 0; i < nodes.length; i++) {
      for (let j = i + 1; j < nodes.length; j++) {
        const a = nodes[i];
        const b = nodes[j];
        const ab = this.link(a, b);
        const ba = this.link(b, a);
        let cls = "edge";
        if (ab.blocked || ba.blocked) cls += " cut";
        else if (ab.delayMs || ab.drop || ab.jitterMs || ba.delayMs || ba.drop) cls += " slow";
        const [x1, y1] = this.pos.get(a.id)!;
        const [x2, y2] = this.pos.get(b.id)!;
        this.edgeLayer.append(el("line", { x1, y1, x2, y2, class: cls }));
      }
    }
  }

  private drawNodes(cs: ClusterStatus): void {
    this.nodeLayer.replaceChildren();
    for (const s of cs.nodes) {
      const [x, y] = this.pos.get(s.id)!;
      const g = el("g", { class: "node" + (s.id === cs.self ? " self" : "") });
      const c = el("circle", { cx: x, cy: y, r: 26 });
      c.style.stroke = roleColor(s.up ? s.role : "down");
      if (!s.up) c.style.opacity = "0.5";
      const t = el("text", { x, y: y + 4 });
      t.textContent = `n${s.id}`;
      const sub = el("text", { x, y: y + 42, class: "sub" });
      sub.textContent = s.up ? `${s.role === "pre-candidate" ? "pre-cand" : s.role} · t${s.term}` : s.role;
      const title = el("title");
      title.textContent = `node ${s.id}: ${s.role}, term ${s.term}, log ${s.lastIndex}, commit ${s.commit}`;
      g.append(c, t, sub, title);
      this.nodeLayer.append(g);
    }
  }

  private drawRows(cs: ClusterStatus): void {
    this.rows.replaceChildren(
      ...cs.nodes.map((s) => {
        const tr = document.createElement("tr");
        const cells = [
          `n${s.id}${s.id === cs.self ? " ●" : ""}`,
          s.up ? s.role : s.role === "unreachable" ? "unreachable" : "down",
          s.up ? String(s.term) : "–",
          s.up ? String(s.lastIndex) : "–",
          s.up ? String(s.commit) : "–",
          s.up ? String(s.snapshotIndex) : "–",
        ];
        cells.forEach((text, i) => {
          const td = document.createElement("td");
          td.textContent = text;
          if (i === 1) td.className = "role-" + (s.up ? s.role : "down");
          tr.append(td);
        });
        return tr;
      }),
    );
  }

  // spawnDots compares message counters with the previous poll and sends a
  // few dots along each edge that carried traffic.
  private spawnDots(nodes: NodeStatus[]): void {
    const now = performance.now();
    for (const s of nodes) {
      if (!s.sent) continue;
      for (const [peer, counts] of Object.entries(s.sent)) {
        for (const [type, count] of Object.entries(counts)) {
          const key = `${s.id}>${peer}>${type}`;
          const prev = this.prevSent.get(key);
          this.prevSent.set(key, count);
          if (prev === undefined || count <= prev) continue;
          const from = this.pos.get(s.id);
          const to = this.pos.get(Number(peer));
          if (!from || !to) continue;
          const k = Math.min(3, count - prev);
          for (let i = 0; i < k; i++) {
            const d = el("circle", { r: 3.5 });
            d.style.fill = msgColor(type);
            this.dotLayer.append(d);
            this.dots.push({ from, to, start: now + i * 90, color: msgColor(type), el: d });
          }
        }
      }
    }
    if (this.dots.length > 300) {
      for (const d of this.dots.splice(0, this.dots.length - 300)) d.el.remove();
    }
  }

  private animate(t: number): void {
    const dur = 380;
    this.dots = this.dots.filter((d) => {
      const p = (t - d.start) / dur;
      if (p >= 1) {
        d.el.remove();
        return false;
      }
      const q = Math.max(0, p);
      d.el.setAttribute("cx", String(d.from[0] + (d.to[0] - d.from[0]) * q));
      d.el.setAttribute("cy", String(d.from[1] + (d.to[1] - d.from[1]) * q));
      d.el.style.opacity = p < 0 ? "0" : "1";
      return true;
    });
  }
}
