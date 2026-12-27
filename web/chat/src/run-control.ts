/** Explicit actions on an existing turn. A regular chat send is always intake. */
export type RunSignal =
  | { kind: "steer"; payload: { content: string } }
  | { kind: "answer"; payload: { request_id: string; content: Record<string, string | boolean | number | string[]> } }
  | { kind: "approval_decision"; payload: { approval_id: string; decision?: "allow" | "deny"; option_id?: string; value?: string } }
  | { kind: "takeover" | "hand_back" | "cancel"; payload?: Record<string, never> };

export interface ControlReceipt {
  id: string;
  run_id: string;
  seq: number;
  actor: string;
  source: string;
  kind: RunSignal["kind"];
  received_at: string;
  idempotency_key_hash: string;
  payload: Record<string, unknown>;
  outcome: string;
  reason: string;
  input_id?: string;
  option_id?: string;
}

export interface InputQuestion {
  request_id: string;
  session_id: string;
  run_id: string;
  attempt: number;
  question: string;
  requested_schema: { properties: Record<string, Record<string, unknown>>; required: string[] };
  expires_at: string;
}

export interface SteerDelivery {
  input_id: string;
  run_id: string;
  outcome: "queued" | "steered" | "refused";
  reason: string;
  next_run_id: string | null;
  delivered_run_id: string | null;
  handoff_id?: string;
}

export interface ControlPage {
  run_id: string;
  status: string;
  next_after: number;
  taken_over: boolean;
  questions: InputQuestion[];
  events: ControlReceipt[];
  deliveries: SteerDelivery[];
}

export type RunControlEvent =
  | { type: "prompt.control"; data: ControlReceipt }
  | { type: "prompt.steer.delivery"; data: SteerDelivery }
  | { type: "prompt.input.requested"; data: InputQuestion }
  | { type: "prompt.input.resolved"; data: { run_id: string; request_id: string; outcome: string } }
  | { type: "prompt.approval.requested"; data: { run_id: string; approval_id: string; title: string; options: { id: string; label: string }[] } }
  | { type: "prompt.approval.resolved"; data: { run_id: string; approval_id: string } };

export interface RunControlState {
  runId?: string;
  question?: InputQuestion;
  approval?: Extract<RunControlEvent, { type: "prompt.approval.requested" }>["data"];
  lastControl?: ControlReceipt;
  lastDelivery?: SteerDelivery;
}

/** Update only this run's local projection. The visible session viewer owns history reads. */
export function applyRunControl<T extends RunControlState>(turn: T, event: RunControlEvent): T {
  if (!turn.runId || turn.runId !== event.data.run_id) return turn;
  switch (event.type) {
    case "prompt.control":
      return event.data.seq > (turn.lastControl?.seq ?? 0)
        ? { ...turn, lastControl: event.data } : turn;
    case "prompt.steer.delivery":
      return { ...turn, lastDelivery: event.data };
    case "prompt.input.requested":
      return { ...turn, question: event.data };
    case "prompt.input.resolved":
      return turn.question?.request_id === event.data.request_id
        ? { ...turn, question: undefined } : turn;
    case "prompt.approval.requested":
      return { ...turn, approval: event.data };
    case "prompt.approval.resolved":
      return turn.approval?.approval_id === event.data.approval_id
        ? { ...turn, approval: undefined } : turn;
  }
}
