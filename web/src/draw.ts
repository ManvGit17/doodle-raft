// Rendering. The canvas has a fixed logical aspect ratio; points are stored
// in [0,1] so every screen draws the same picture. Committed strokes go on
// the ink layer; this browser's strokes that are not committed yet go on a
// faded overlay, so you can watch consensus happen.

import type { Point, Stroke, View } from "./types";

export const ASPECT = 16 / 10;
// Brush sizes are in units of 1/1000 of the canvas width.
const SIZE_UNIT = 1 / 1000;

export class Board {
  private strokes = new Map<string, Stroke>();
  private order: string[] = [];
  private pending = new Map<string, Stroke>();
  private ink: CanvasRenderingContext2D;
  private over: CanvasRenderingContext2D;
  private w = 0;
  private h = 0;
  private ox = 0;
  private oy = 0;
  index = 0;

  constructor(private inkEl: HTMLCanvasElement, private overEl: HTMLCanvasElement, private surface: HTMLElement) {
    this.ink = inkEl.getContext("2d")!;
    this.over = overEl.getContext("2d")!;
    new ResizeObserver(() => this.resize()).observe(surface);
    this.resize();
  }

  // The drawable area is the largest 16:10 rectangle centred in the surface.
  private resize(): void {
    const r = this.surface.getBoundingClientRect();
    const dpr = window.devicePixelRatio || 1;
    for (const c of [this.inkEl, this.overEl]) {
      c.width = Math.max(1, Math.round(r.width * dpr));
      c.height = Math.max(1, Math.round(r.height * dpr));
    }
    let w = r.width;
    let h = w / ASPECT;
    if (h > r.height) {
      h = r.height;
      w = h * ASPECT;
    }
    this.w = w * dpr;
    this.h = h * dpr;
    this.ox = ((r.width - w) / 2) * dpr;
    this.oy = ((r.height - h) / 2) * dpr;
    this.redraw();
    this.redrawOverlay();
  }

  // toPoint converts a pointer event to a canvas point, or null if outside.
  toPoint(e: PointerEvent): Point | null {
    const r = this.inkEl.getBoundingClientRect();
    const dpr = window.devicePixelRatio || 1;
    const x = ((e.clientX - r.left) * dpr - this.ox) / this.w;
    const y = ((e.clientY - r.top) * dpr - this.oy) / this.h;
    if (x < 0 || x > 1 || y < 0 || y > 1) return null;
    return [Math.round(x * 10000) / 10000, Math.round(y * 10000) / 10000];
  }

  reset(view: View): void {
    this.strokes.clear();
    this.order = [];
    for (const s of view.strokes ?? []) {
      this.strokes.set(s.id, { ...s, points: [...s.points] });
      this.order.push(s.id);
    }
    this.index = view.index;
    this.redraw();
  }

  clear(index: number): void {
    this.strokes.clear();
    this.order = [];
    this.index = index;
    this.redraw();
  }

  // addSegment applies a committed segment.
  addSegment(index: number, seg: Stroke): void {
    this.index = index;
    const s = this.strokes.get(seg.id);
    if (s) {
      const from = s.points[s.points.length - 1];
      s.points.push(...seg.points);
      this.paint(this.ink, s, [from, ...seg.points]);
    } else {
      const copy = { ...seg, points: [...seg.points] };
      this.strokes.set(seg.id, copy);
      this.order.push(seg.id);
      this.paint(this.ink, copy, copy.points);
    }
  }

  // Pending (local, uncommitted) strokes.
  pendingAdd(id: string, base: Omit<Stroke, "points">, pts: Point[]): void {
    const s = this.pending.get(id);
    if (s) {
      const from = s.points[s.points.length - 1];
      s.points.push(...pts);
      this.paint(this.over, s, [from, ...pts]);
    } else {
      const ns = { ...base, id, points: [...pts] };
      this.pending.set(id, ns);
      this.paint(this.over, ns, ns.points);
    }
  }

  pendingDrop(id: string): void {
    if (this.pending.delete(id)) this.redrawOverlay();
  }

  pendingClear(): void {
    this.pending.clear();
    this.redrawOverlay();
  }

  private redraw(): void {
    this.ink.clearRect(0, 0, this.inkEl.width, this.inkEl.height);
    this.frame();
    for (const id of this.order) {
      const s = this.strokes.get(id)!;
      this.paint(this.ink, s, s.points);
    }
  }

  private redrawOverlay(): void {
    this.over.clearRect(0, 0, this.overEl.width, this.overEl.height);
    for (const s of this.pending.values()) this.paint(this.over, s, s.points);
  }

  private frame(): void {
    const c = this.ink;
    c.save();
    c.strokeStyle = "rgba(255,255,255,0.06)";
    c.lineWidth = 1;
    c.strokeRect(this.ox + 0.5, this.oy + 0.5, this.w - 1, this.h - 1);
    c.restore();
  }

  private paint(c: CanvasRenderingContext2D, s: Stroke, pts: Point[]): void {
    if (pts.length === 0) return;
    c.save();
    c.beginPath();
    c.rect(this.ox, this.oy, this.w, this.h);
    c.clip();
    c.lineCap = "round";
    c.lineJoin = "round";
    c.lineWidth = Math.max(1, s.size * SIZE_UNIT * this.w);
    if (s.erase) {
      if (c === this.over) {
        c.strokeStyle = "rgba(255,255,255,0.35)"; // show where the eraser goes
      } else {
        c.globalCompositeOperation = "destination-out";
        c.strokeStyle = "#000";
      }
    } else {
      c.strokeStyle = s.color;
    }
    c.beginPath();
    const [x0, y0] = pts[0];
    c.moveTo(this.ox + x0 * this.w, this.oy + y0 * this.h);
    if (pts.length === 1) {
      c.lineTo(this.ox + x0 * this.w + 0.01, this.oy + y0 * this.h);
    }
    for (let i = 1; i < pts.length; i++) {
      c.lineTo(this.ox + pts[i][0] * this.w, this.oy + pts[i][1] * this.h);
    }
    c.stroke();
    c.restore();
  }
}
