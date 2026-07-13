export type TypedActionSource = {
  kind: "typed";
  eventId: string;
  transportPrincipalId: string;
};

export type LegacyActionSource = { kind: "legacy" };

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

function normalizeLegacy(value: Record<string, unknown>): AutoActionNormalization {
  if (!isNonemptyString(value.app_id)) {
    return refusal("InvalidField", "app_id");
  }
  if (typeof value.response !== "string") {
    return refusal("InvalidField", "response");
  }
  if (value.response.startsWith("ai:ask:")) {
    const message = value.response.slice("ai:ask:".length);
    if (message.length === 0) return refusal("InvalidPayload", "payload.message");
    return {
      ok: true,
      value: {
        appId: value.app_id,
        action: "agent.ask",
        payload: { message },
        source: { kind: "legacy" },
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
        source: { kind: "legacy" },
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
): AutoActionNormalization {
  const normalized = normalizeHarnessAutoAction(value);
  if (normalized.ok) callback(normalized.value);
  return normalized;
}
