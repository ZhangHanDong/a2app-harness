export type TypedActionSource = {
  kind: "typed";
  eventId: string;
  transportPrincipalId: string;
};

export type LegacyActionSource = { kind: "legacy"; eventId: string };

export type NormalizedAutoAction =
  | {
      appId: string;
      action: "agent.ask";
      payload: { message: string };
      source: TypedActionSource | LegacyActionSource;
    }
  | {
      appId: string;
      action: "agent.session.init";
      payload: { system_prompt: string };
      source: TypedActionSource | LegacyActionSource;
    };

export type AutoActionRefusal = {
  code:
    | "InvalidMessage"
    | "InvalidField"
    | "UnsupportedProtocolVersion"
    | "UnsupportedMessageType"
    | "UnsupportedAction"
    | "InvalidPayload";
  field: string;
};

export type AutoActionNormalization =
  | { ok: true; value: NormalizedAutoAction }
  | { ok: false; error: AutoActionRefusal };

const typedEnvelopeFields = new Set([
  "type",
  "protocol",
  "event_id",
  "request_id",
  "parent_event_id",
  "app_id",
  "claimed_actor",
  "action",
  "payload",
  "created_at",
  "producer_id",
  "producer_sequence",
  "transport_principal_id",
  "intent_hash",
]);

const legacyEnvelopeFields = ["type", "app_id", "response", "source_event_id"];
const gateStatusFields = [
  "type",
  "source_event_id",
  "execution_id",
  "action",
  "decision",
  "code",
];
const executionStatusFields = [
  "type",
  "source_event_id",
  "execution_id",
  "state",
  "code",
];
const gateDecisions = new Set([
  "query",
  "dispatch",
  "compatibility_dispatch",
  "park",
  "refuse",
]);
const executionStates = new Set([
  "requested",
  "dispatch_started",
  "result_observed",
  "failed",
  "reconcile_required",
]);
const MAX_DELTA_BYTES = 65_536;
const MAX_FINAL_BYTES = 1_048_576;
const MAX_CODE_BYTES = 128;

function refusal(
  code: AutoActionRefusal["code"],
  field: string,
): AutoActionNormalization {
  return { ok: false, error: { code, field } };
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isNonemptyString(value: unknown): value is string {
  return typeof value === "string" && value.length > 0;
}

function hasExactKeys(value: Record<string, unknown>, keys: readonly string[]): boolean {
  const actual = Object.keys(value);
  return actual.length === keys.length && actual.every((key) => keys.includes(key));
}

function exactKeyError(
  value: Record<string, unknown>,
  keys: readonly string[],
): string | null {
  const unexpected = Object.keys(value).find((field) => !keys.includes(field));
  if (unexpected !== undefined) return unexpected;
  return keys.find((field) => !Object.hasOwn(value, field)) ?? null;
}

function isBoundedString(value: unknown, maxBytes: number): value is string {
  return typeof value === "string" && Buffer.byteLength(value, "utf8") <= maxBytes;
}

function normalizeLegacy(value: Record<string, unknown>): AutoActionNormalization {
  const keyError = exactKeyError(value, legacyEnvelopeFields);
  if (keyError !== null) return refusal("InvalidField", keyError);
  if (!isNonemptyString(value.app_id)) {
    return refusal("InvalidField", "app_id");
  }
  if (typeof value.response !== "string") {
    return refusal("InvalidField", "response");
  }
  if (!isNonemptyString(value.source_event_id)) {
    return refusal("InvalidField", "source_event_id");
  }
  const source: LegacyActionSource = {
    kind: "legacy",
    eventId: value.source_event_id,
  };
  if (value.response.startsWith("ai:ask:")) {
    const message = value.response.slice("ai:ask:".length);
    if (message.length === 0) return refusal("InvalidPayload", "payload.message");
    return {
      ok: true,
      value: {
        appId: value.app_id,
        action: "agent.ask",
        payload: { message },
        source,
      },
    };
  }
  if (value.response.startsWith("ai:init:")) {
    return {
      ok: true,
      value: {
        appId: value.app_id,
        action: "agent.session.init",
        payload: { system_prompt: value.response.slice("ai:init:".length) },
        source,
      },
    };
  }
  return refusal("UnsupportedMessageType", "response");
}

function validateClaimedActor(value: unknown): boolean {
  return (
    value === null ||
    (isRecord(value) &&
      hasExactKeys(value, ["kind", "id"]) &&
      isNonemptyString(value.kind) &&
      isNonemptyString(value.id))
  );
}

function normalizeTyped(value: Record<string, unknown>): AutoActionNormalization {
  for (const field of Object.keys(value)) {
    if (!typedEnvelopeFields.has(field)) return refusal("InvalidField", field);
  }

  if (value.protocol !== "cfp-lite/0.1") {
    return refusal("UnsupportedProtocolVersion", "protocol");
  }

  for (const field of [
    "event_id",
    "request_id",
    "app_id",
    "action",
    "created_at",
    "producer_id",
    "transport_principal_id",
    "intent_hash",
  ] as const) {
    if (!isNonemptyString(value[field])) return refusal("InvalidField", field);
  }

  if (value.parent_event_id !== null) {
    return refusal("InvalidField", "parent_event_id");
  }
  if (!Object.hasOwn(value, "claimed_actor") || !validateClaimedActor(value.claimed_actor)) {
    return refusal("InvalidField", "claimed_actor");
  }
  if (
    !Number.isSafeInteger(value.producer_sequence) ||
    (value.producer_sequence as number) < 1
  ) {
    return refusal("InvalidField", "producer_sequence");
  }
  if (!/^[0-9a-f]{64}$/.test(value.intent_hash as string)) {
    return refusal("InvalidField", "intent_hash");
  }

  const source: TypedActionSource = {
    kind: "typed",
    eventId: value.event_id as string,
    transportPrincipalId: value.transport_principal_id as string,
  };
  if (!isRecord(value.payload)) return refusal("InvalidPayload", "payload");

  if (value.action === "agent.ask") {
    if (
      !hasExactKeys(value.payload, ["message"]) ||
      typeof value.payload.message !== "string"
    ) {
      return refusal("InvalidPayload", "payload");
    }
    if (value.payload.message.length === 0) {
      return refusal("InvalidPayload", "payload.message");
    }
    return {
      ok: true,
      value: {
        appId: value.app_id as string,
        action: "agent.ask",
        payload: { message: value.payload.message },
        source,
      },
    };
  }

  if (value.action === "agent.session.init") {
    if (
      !hasExactKeys(value.payload, ["system_prompt"]) ||
      typeof value.payload.system_prompt !== "string"
    ) {
      return refusal("InvalidPayload", "payload");
    }
    return {
      ok: true,
      value: {
        appId: value.app_id as string,
        action: "agent.session.init",
        payload: { system_prompt: value.payload.system_prompt },
        source,
      },
    };
  }

  return refusal("UnsupportedAction", "action");
}

export function normalizeHarnessAutoAction(value: unknown): AutoActionNormalization {
  if (!isRecord(value)) return refusal("InvalidMessage", "message");
  if (value.type === "user_response") return normalizeLegacy(value);
  if (value.type !== "interaction.proposed") {
    return refusal("UnsupportedMessageType", "type");
  }
  return normalizeTyped(value);
}

export function routeHarnessAutoAction(
  value: unknown,
  callback: (action: NormalizedAutoAction) => void,
  refusalCallback?: (response: Record<string, unknown>) => void,
): AutoActionNormalization {
  const normalized = normalizeHarnessAutoAction(value);
  if (normalized.ok) {
    callback(normalized.value);
  } else if (
    refusalCallback !== undefined &&
    isRecord(value) &&
    value.type === "interaction.proposed" &&
    (normalized.error.code === "UnsupportedAction" ||
      normalized.error.code === "InvalidPayload") &&
    isNonemptyString(value.app_id) &&
    isNonemptyString(value.event_id)
  ) {
    refusalCallback({
      type: "send_pi_response",
      app_id: value.app_id,
      source_event_id: value.event_id,
      data: "[Pi action rejected]",
      code: "PiActionRejected",
    });
  }
  return normalized;
}

export type CapabilityStatusRefusal = {
  code: "InvalidMessage" | "InvalidField" | "UnsupportedMessageType";
  field: string;
};

export type CapabilityStatusNormalization =
  | { ok: true; value: Record<string, unknown> }
  | { ok: false; error: CapabilityStatusRefusal };

function statusRefusal(
  code: CapabilityStatusRefusal["code"],
  field: string,
): CapabilityStatusNormalization {
  return { ok: false, error: { code, field } };
}

function validateStatusCommon(
  value: Record<string, unknown>,
  fields: readonly string[],
): CapabilityStatusNormalization | null {
  const keyError = exactKeyError(value, fields);
  if (keyError !== null) return statusRefusal("InvalidField", keyError);
  if (!isNonemptyString(value.source_event_id)) {
    return statusRefusal("InvalidField", "source_event_id");
  }
  if (
    value.code !== null &&
    (!isBoundedString(value.code, MAX_CODE_BYTES) || value.code.length === 0)
  ) {
    return statusRefusal("InvalidField", "code");
  }
  return null;
}

export function normalizeCapabilityStatus(
  value: unknown,
): CapabilityStatusNormalization {
  if (!isRecord(value)) return statusRefusal("InvalidMessage", "message");

  if (value.type === "gate_status") {
    const common = validateStatusCommon(value, gateStatusFields);
    if (common !== null) return common;
    if (!isNonemptyString(value.action)) {
      return statusRefusal("InvalidField", "action");
    }
    if (
      value.execution_id !== null &&
      !isNonemptyString(value.execution_id)
    ) {
      return statusRefusal("InvalidField", "execution_id");
    }
    if (typeof value.decision !== "string" || !gateDecisions.has(value.decision)) {
      return statusRefusal("InvalidField", "decision");
    }
    return { ok: true, value: { ...value } };
  }

  if (value.type === "execution_status") {
    const common = validateStatusCommon(value, executionStatusFields);
    if (common !== null) return common;
    if (!isNonemptyString(value.execution_id)) {
      return statusRefusal("InvalidField", "execution_id");
    }
    if (typeof value.state !== "string" || !executionStates.has(value.state)) {
      return statusRefusal("InvalidField", "state");
    }
    return { ok: true, value: { ...value } };
  }

  return statusRefusal("UnsupportedMessageType", "type");
}

export type AutoResponseRefusal = {
  code: "InvalidMessage" | "InvalidField" | "PayloadTooLarge" | "InvalidState";
  field: string;
};

export type AutoResponseNormalization =
  | { ok: true; value: Record<string, unknown> }
  | { ok: false; error: AutoResponseRefusal };

export type AutoResponseCorrelation = {
  prepare(value: unknown): AutoResponseNormalization;
};

function responseRefusal(
  code: AutoResponseRefusal["code"],
  field: string,
): AutoResponseNormalization {
  return { ok: false, error: { code, field } };
}

export function createAutoResponseCorrelation(
  action: unknown,
): AutoResponseCorrelation {
  if (
    !isRecord(action) ||
    !hasExactKeys(action, ["appId", "action", "payload", "source"]) ||
    !isNonemptyString(action.appId) ||
    (action.action !== "agent.ask" && action.action !== "agent.session.init") ||
    !isRecord(action.source) ||
    !isRecord(action.payload)
  ) {
    throw new TypeError("normalized auto action is required");
  }
  const payloadIsValid =
    (action.action === "agent.ask" &&
      hasExactKeys(action.payload, ["message"]) &&
      isNonemptyString(action.payload.message)) ||
    (action.action === "agent.session.init" &&
      hasExactKeys(action.payload, ["system_prompt"]) &&
      typeof action.payload.system_prompt === "string");
  if (!payloadIsValid) {
    throw new TypeError("normalized auto action payload is required");
  }
  const sourceIsTyped =
    action.source.kind === "typed" &&
    hasExactKeys(action.source, ["kind", "eventId", "transportPrincipalId"]) &&
    isNonemptyString(action.source.eventId) &&
    isNonemptyString(action.source.transportPrincipalId);
  const sourceIsLegacy =
    action.source.kind === "legacy" &&
    hasExactKeys(action.source, ["kind", "eventId"]) &&
    isNonemptyString(action.source.eventId);
  if (!sourceIsTyped && !sourceIsLegacy) {
    throw new TypeError("normalized auto action source is required");
  }
  const appId = action.appId;
  const sourceEventId = action.source.eventId;
  const actionName = action.action;
  let terminal = false;

  return {
    prepare(value: unknown): AutoResponseNormalization {
      if (!isRecord(value)) return responseRefusal("InvalidMessage", "message");
      if (terminal) return responseRefusal("InvalidState", "state");

      let fields: readonly string[];
      if (actionName === "agent.ask" && value.type === "send_streaming_delta") {
        fields = ["type", "app_id", "source_event_id", "delta"];
      } else if (actionName === "agent.ask" && value.type === "send_streaming_end") {
        fields = ["type", "app_id", "source_event_id", "final_text", "code"];
      } else if (
        (actionName === "agent.ask" || actionName === "agent.session.init") &&
        value.type === "send_pi_response"
      ) {
        fields = ["type", "app_id", "source_event_id", "data", "code"];
      } else {
        return responseRefusal("InvalidField", "type");
      }

      const keyError = exactKeyError(value, fields);
      if (keyError !== null) return responseRefusal("InvalidField", keyError);
      if (value.app_id !== appId) return responseRefusal("InvalidField", "app_id");
      if (value.source_event_id !== sourceEventId) {
        return responseRefusal("InvalidField", "source_event_id");
      }

      if (value.type === "send_streaming_delta") {
        if (typeof value.delta !== "string") {
          return responseRefusal("InvalidField", "delta");
        }
        if (!isBoundedString(value.delta, MAX_DELTA_BYTES)) {
          return responseRefusal("PayloadTooLarge", "delta");
        }
        return { ok: true, value: { ...value } };
      }

      const code = value.code;
      if (
        code !== null &&
        code !== "AgentExecutionFailed" &&
        code !== "AgentInitializationFailed"
      ) {
        return responseRefusal("InvalidField", "code");
      }

      if (value.type === "send_streaming_end") {
        if (typeof value.final_text !== "string") {
          return responseRefusal("InvalidField", "final_text");
        }
        if (!isBoundedString(value.final_text, MAX_FINAL_BYTES)) {
          return responseRefusal("PayloadTooLarge", "final_text");
        }
        if (
          code === "AgentExecutionFailed" &&
          value.final_text !== "[Agent execution failed]"
        ) {
          return responseRefusal("InvalidField", "final_text");
        }
        if (code === "AgentInitializationFailed") {
          return responseRefusal("InvalidField", "code");
        }
        terminal = true;
        return { ok: true, value: { ...value } };
      }

      if (typeof value.data !== "string") {
        return responseRefusal("InvalidField", "data");
      }
      if (actionName === "agent.ask" && code !== null) {
        return responseRefusal("InvalidField", "code");
      }
      if (!isBoundedString(value.data, MAX_FINAL_BYTES)) {
        return responseRefusal("PayloadTooLarge", "data");
      }
      if (
        code === "AgentInitializationFailed" &&
        value.data !== "[Agent initialization failed]"
      ) {
        return responseRefusal("InvalidField", "data");
      }
      if (code === "AgentExecutionFailed") {
        return responseRefusal("InvalidField", "code");
      }
      if (actionName === "agent.session.init") terminal = true;
      return { ok: true, value: { ...value } };
    },
  };
}
