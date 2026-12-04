// Wire types shared with the Go server (node/http.go, canvas/canvas.go).

export type Point = [number, number];

export interface Stroke {
  id: string;
  color: string;
  size: number;
  erase?: boolean;
  points: Point[];
}

export interface Command {
  client: string;
  seq: number;
  op: "stroke" | "clear";
  stroke?: Stroke;
}

export interface CanvasEvent {
  index: number;
  op: "stroke" | "clear";
  stroke?: Stroke;
}

export interface View {
  index: number;
  strokes: Stroke[] | null;
}

export interface ServerMessage {
  type: "hello" | "reset" | "event" | "ack";
  node?: number;
  urls?: Record<string, string>;
  index?: number;
  view?: View;
  stale?: boolean;
  event?: CanvasEvent;
  seq?: number;
  ok?: boolean;
  err?: string;
  retry?: boolean;
}

export interface Link {
  blocked?: boolean;
  drop?: number;
  dup?: number;
  delayMs?: number;
  jitterMs?: number;
}

export interface NodeStatus {
  id: number;
  role: string;
  term: number;
  leader: number;
  commit: number;
  applied: number;
  firstIndex: number;
  lastIndex: number;
  snapshotIndex: number;
  up: boolean;
  crashes: number;
  strokes: number;
  clients: number;
  links: Record<string, Link> | null;
  sent: Record<string, Record<string, number>> | null;
  url?: string;
}

export interface ClusterStatus {
  self: number;
  nodes: NodeStatus[];
}
