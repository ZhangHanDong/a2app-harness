// ── Local extension state ────────────────────────────────────────────────

export type AppStatus = "Pending" | "Launched" | "Error" | "Closed";

export interface AppState {
  app_id: string;
  status: AppStatus;
  splash_body: string;
  /** Last error message from rendering failure, if any */
  last_error?: string;
}

// ── JSON WS protocol types (pi ↔ harness) ───────────────────────────────

export interface WelcomeMessage {
  type: "welcome";
}

export interface StatusMessage {
  type: "status";
  app_id: string;
  status: "Pending" | "Launched";
}

export interface UserResponseMessage {
  type: "user_response";
  app_id: string;
  response: string;
}

export interface ErrorMessage {
  type: "error";
  app_id: string;
  message: string;
}

export interface DebugResponseMessage {
  type: "debug_response";
  app_id: string;
  result: string;
}

export interface DocStateMessage {
  type: "doc_state";
  app_id: string | null;
  user_response: string | null;
  error_message: string | null;
  status: string | null;
  pi_response?: string | null;
}

export interface ClaimedActor {
  kind: string;
  id: string;
}

export interface InteractionProposedMessage {
  type: "interaction.proposed";
  protocol: "cfp-lite/0.1";
  event_id: string;
  request_id: string;
  parent_event_id: null;
  app_id: string;
  claimed_actor: ClaimedActor | null;
  action: string;
  payload: unknown;
  created_at: string;
  producer_id: string;
  producer_sequence: number;
  transport_principal_id: string;
  intent_hash: string;
}

export type HarnessMessage =
  | WelcomeMessage
  | StatusMessage
  | UserResponseMessage
  | ErrorMessage
  | DebugResponseMessage
  | DocStateMessage
  | InteractionProposedMessage;

// ── Pi → Harness message types ─────────────────────────────────────────

export interface GetDocMessage {
  type: "get_doc";
}

export interface SendPiResponseMessage {
  type: "send_pi_response";
  app_id: string;
  data: string;
}

export interface SendStreamingDeltaMessage {
  type: "send_streaming_delta";
  app_id: string;
  delta: string;
}

export interface SendStreamingEndMessage {
  type: "send_streaming_end";
  app_id: string;
  final_text: string;
}
