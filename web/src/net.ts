// Connection to the cluster: one WebSocket to one node, failover to the
// next node when it dies, and a client session that sends one command at a
// time with a sequence number, retrying the same number until it is
// acknowledged. The server applies each sequence number once, so retries
// are safe.

import type { CanvasEvent, Command, ServerMessage, View } from "./types";

export interface NetHandlers {
  onReset(view: View, stale: boolean): void;
  onEvent(ev: CanvasEvent): void;
  onStatus(s: ConnState): void;
  onAck(cmd: Command, ok: boolean, err?: string): void;
}

export interface ConnState {
  connected: boolean;
  node: number;
  url: string;
  queued: number;
}

function randomId(): string {
  const b = new Uint8Array(8);
  crypto.getRandomValues(b);
  return Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");
}

export class Net {
  readonly clientId = randomId();
  private seq = 0;
  private ws: WebSocket | null = null;
  private urls: string[];
  private urlIndex = 0;
  private node = 0;
  private connected = false;
  private queue: Command[] = [];
  private inFlight: Command | null = null;
  private retryTimer = 0;
  private retries = 0;

  constructor(private h: NetHandlers, firstUrl: string) {
    this.urls = [firstUrl];
  }

  get baseUrl(): string {
    return this.urls[this.urlIndex % this.urls.length];
  }

  get allUrls(): string[] {
    return this.urls;
  }

  start(): void {
    this.connect();
  }

  // send queues a command; build is called when it is this command's turn,
  // so stroke points that arrive meanwhile are folded into one segment.
  enqueue(make: (seq: number) => Command): void {
    this.queue.push(make(0));
    this.pump();
  }

  // replaceTail lets the drawing code extend the last queued (unsent)
  // stroke segment instead of queueing a new command per pointer event.
  tail(): Command | undefined {
    return this.queue[this.queue.length - 1];
  }

  get queued(): number {
    return this.queue.length + (this.inFlight ? 1 : 0);
  }

  private status(): void {
    this.h.onStatus({ connected: this.connected, node: this.node, url: this.baseUrl, queued: this.queued });
  }

  private connect(): void {
    const url = this.baseUrl.replace(/^http/, "ws") + "/ws";
    let ws: WebSocket;
    try {
      ws = new WebSocket(url);
    } catch {
      this.failover();
      return;
    }
    this.ws = ws;
    ws.onmessage = (e) => this.onMessage(JSON.parse(e.data as string) as ServerMessage);
    ws.onclose = () => {
      if (this.ws !== ws) return;
      this.ws = null;
      this.connected = false;
      this.status();
      this.failover();
    };
  }

  private failover(): void {
    // Move to the next node; its own canvas is just as good.
    this.urlIndex = (this.urlIndex + 1) % this.urls.length;
    window.setTimeout(() => this.connect(), 300);
  }

  private onMessage(m: ServerMessage): void {
    switch (m.type) {
      case "hello": {
        this.node = m.node ?? 0;
        if (m.urls) {
          const ids = Object.keys(m.urls).sort((a, b) => Number(a) - Number(b));
          const list = ids.map((id) => m.urls![id]);
          const here = this.baseUrl;
          this.urls = list;
          this.urlIndex = Math.max(0, list.indexOf(here));
          if (list.indexOf(here) < 0) {
            // Reached through a proxy or another hostname: keep using it.
            this.urls = [here, ...list];
            this.urlIndex = 0;
          }
        }
        break;
      }
      case "reset":
        this.connected = true;
        this.h.onReset(m.view ?? { index: 0, strokes: [] }, !!m.stale);
        this.status();
        // Resend whatever was in flight on the old connection: same seq,
        // so it is applied at most once.
        if (this.inFlight) this.transmit(this.inFlight);
        else this.pump();
        break;
      case "event":
        if (m.event) this.h.onEvent(m.event);
        break;
      case "ack":
        this.onAck(m);
        break;
    }
  }

  private onAck(m: ServerMessage): void {
    const cmd = this.inFlight;
    if (!cmd || m.seq !== cmd.seq) return;
    if (!m.ok && m.retry) {
      // This node cannot get the command committed (no leader, or it is cut
      // off). After a few tries, move to another node.
      if (++this.retries >= 6) {
        this.retries = 0;
        this.ws?.close();
        return;
      }
      window.clearTimeout(this.retryTimer);
      this.retryTimer = window.setTimeout(() => this.inFlight && this.transmit(this.inFlight), 150);
      return;
    }
    this.retries = 0;
    this.inFlight = null;
    this.h.onAck(cmd, !!m.ok, m.err);
    this.pump();
  }

  private pump(): void {
    if (this.inFlight || !this.connected || this.queue.length === 0) {
      this.status();
      return;
    }
    const cmd = this.queue.shift()!;
    cmd.client = this.clientId;
    cmd.seq = ++this.seq;
    this.inFlight = cmd;
    this.transmit(cmd);
    this.status();
  }

  private transmit(cmd: Command): void {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify({ type: "op", cmd }));
    }
  }

  async api<T>(path: string, init?: RequestInit): Promise<T> {
    // Try the current node first, then the others.
    let lastErr: unknown;
    for (let i = 0; i < this.urls.length; i++) {
      const base = this.urls[(this.urlIndex + i) % this.urls.length];
      try {
        const ctl = new AbortController();
        const t = window.setTimeout(() => ctl.abort(), 1500);
        const r = await fetch(base + path, { ...init, signal: ctl.signal });
        window.clearTimeout(t);
        if (!r.ok) throw new Error(((await r.json().catch(() => ({}))) as { error?: string }).error ?? r.statusText);
        return (await r.json()) as T;
      } catch (e) {
        lastErr = e;
      }
    }
    throw lastErr;
  }
}
