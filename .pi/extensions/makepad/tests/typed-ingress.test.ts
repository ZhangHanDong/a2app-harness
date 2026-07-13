import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

type TypedSource = {
  kind: "typed";
  eventId: string;
  transportPrincipalId: string;
};

type LegacySource = {
  kind: "legacy";
  eventId: string;
};

type NormalizedAutoAction = {
  appId: string;
  action: "agent.ask" | "agent.session.init";
  payload: { message: string } | { system_prompt: string };
  source: TypedSource | LegacySource;
};

type NormalizationResult =
  | { ok: true; value: NormalizedAutoAction }
  | { ok: false; error: { code: string; field: string } };

const typedIngressModuleUrl = new URL("../typed-ingress.ts", import.meta.url).href;
const typedIngressModule: {
  normalizeHarnessAutoAction(value: unknown): NormalizationResult;
  routeHarnessAutoAction(
    value: unknown,
    callback: (action: NormalizedAutoAction) => void,
  ): NormalizationResult;
} = await import(typedIngressModuleUrl);
const { normalizeHarnessAutoAction, routeHarnessAutoAction } = typedIngressModule;

const typedAsk = {
  type: "interaction.proposed",
  protocol: "cfp-lite/0.1",
  event_id: "makepad-host:fixed:1",
  request_id: "makepad-host:fixed:1",
  parent_event_id: null,
  app_id: "app:chat",
  claimed_actor: null,
  action: "agent.ask",
  payload: { message: "hello" },
  created_at: "1783872000123",
  producer_id: "makepad-host:fixed",
  producer_sequence: 1,
  transport_principal_id: "transport:makepad-host:fixed",
  intent_hash: "a".repeat(64),
} as const;

const typedInit = {
  ...typedAsk,
  event_id: "makepad-host:fixed:2",
  request_id: "makepad-host:fixed:2",
  action: "agent.session.init",
  payload: { system_prompt: "Be concise." },
  producer_sequence: 2,
  intent_hash: "b".repeat(64),
} as const;

function requireNormalized(value: unknown): NormalizedAutoAction {
  const result = normalizeHarnessAutoAction(value);
  assert.equal(result.ok, true, JSON.stringify(result));
  if (!result.ok) throw new Error("normalization unexpectedly failed");
  return result.value;
}

function requireRefusal(value: unknown, field?: string) {
  let callbackCount = 0;
  const normalized = normalizeHarnessAutoAction(value);
  const result = routeHarnessAutoAction(value, () => {
    callbackCount += 1;
  });
  assert.deepEqual(result, normalized, "refusal code/field must be stable across APIs");
  assert.deepEqual(
    normalizeHarnessAutoAction(value),
    normalized,
    "repeated normalization must return the same refusal",
  );
  assert.equal(result.ok, false, "invalid input must fail closed");
  if (result.ok) throw new Error("invalid input unexpectedly normalized");
  assert.equal(typeof result.error.code, "string");
  assert.notEqual(result.error.code, "");
  assert.equal(typeof result.error.field, "string");
  assert.notEqual(result.error.field, "");
  if (field !== undefined) assert.equal(result.error.field, field);
  assert.equal(callbackCount, 0, "refusal must not invoke the business callback");
  return result.error;
}

test("typed_ingress_normalizer_contract", () => {
  for (const [typed, legacy] of [
    [
      typedAsk,
      {
        type: "user_response",
        app_id: "app:chat",
        response: "ai:ask:hello",
        source_event_id: "legacy:app:chat:1",
      },
    ],
    [
      typedInit,
      {
        type: "user_response",
        app_id: "app:chat",
        response: "ai:init:Be concise.",
        source_event_id: "legacy:app:chat:2",
      },
    ],
    [
      { ...typedInit, payload: { system_prompt: "" } },
      {
        type: "user_response",
        app_id: "app:chat",
        response: "ai:init:",
        source_event_id: "legacy:app:chat:3",
      },
    ],
  ] as const) {
    const typedAction = requireNormalized(typed);
    const legacyAction = requireNormalized(legacy);
    const typedBusinessAction = {
        appId: typedAction.appId,
        action: typedAction.action,
        payload: typedAction.payload,
      };
    const legacyBusinessAction = {
        appId: legacyAction.appId,
        action: legacyAction.action,
        payload: legacyAction.payload,
      };
    assert.deepEqual(typedBusinessAction, legacyBusinessAction);
    assert.equal(
      JSON.stringify(typedBusinessAction),
      JSON.stringify(legacyBusinessAction),
      "typed and legacy business actions must be byte-identical JSON",
    );
    assert.deepEqual(typedAction.source, {
      kind: "typed",
      eventId: typed.event_id,
      transportPrincipalId: typed.transport_principal_id,
    });
    assert.deepEqual(legacyAction.source, {
      kind: "legacy",
      eventId: legacy.source_event_id,
    });

    for (const [input, expected] of [
      [typed, typedAction],
      [legacy, legacyAction],
    ] as const) {
      let callbackCount = 0;
      const routed = routeHarnessAutoAction(input, (action) => {
        callbackCount += 1;
        assert.deepEqual(action, expected);
      });
      assert.equal(routed.ok, true);
      assert.equal(callbackCount, 1);
    }
  }

  const forged = requireNormalized({
    ...typedAsk,
    claimed_actor: { kind: "user", id: "forged-admin" },
  });
  assert.equal(forged.source.kind, "typed");
  if (forged.source.kind === "typed") {
    assert.equal(
      forged.source.transportPrincipalId,
      typedAsk.transport_principal_id,
      "claimed_actor must never become the source principal",
    );
  }
});

test("typed_ingress_rejection_contract", () => {
  requireRefusal(null, "message");
  requireRefusal([], "message");
  requireRefusal({ ...typedAsk, protocol: "cfp-lite/9.9" }, "protocol");
  requireRefusal({ ...typedAsk, type: "interaction.accepted" }, "type");
  const missingProtocol = { ...typedAsk } as Record<string, unknown>;
  delete missingProtocol.protocol;
  requireRefusal(missingProtocol, "protocol");
  requireRefusal({ ...typedAsk, protocol: 1 }, "protocol");
  const missingType = { ...typedAsk } as Record<string, unknown>;
  delete missingType.type;
  requireRefusal(missingType, "type");
  requireRefusal({ ...typedAsk, type: 1 }, "type");
  requireRefusal({ ...typedAsk, action: "agent.unknown" }, "action");
  requireRefusal({ ...typedAsk, unexpected: true }, "unexpected");

  for (const emptyAsk of [
    { ...typedAsk, payload: { message: "" } },
    {
      type: "user_response",
      app_id: "app:chat",
      response: "ai:ask:",
      source_event_id: "legacy:empty:1",
    },
  ]) {
    assert.deepEqual(requireRefusal(emptyAsk, "payload.message"), {
      code: "InvalidPayload",
      field: "payload.message",
    });
  }

  for (const invalidLegacy of [
    { type: "user_response", app_id: "app:chat", response: "ai:ask:hello" },
    {
      type: "user_response",
      app_id: "app:chat",
      response: "ai:ask:hello",
      source_event_id: "",
    },
    {
      type: "user_response",
      app_id: "app:chat",
      response: "ai:ask:hello",
      source_event_id: 7,
    },
  ]) {
    requireRefusal(invalidLegacy, "source_event_id");
  }
  requireRefusal(
    {
      type: "user_response",
      app_id: "app:chat",
      response: "ai:ask:hello",
      source_event_id: "legacy:app:chat:4",
      unexpected: true,
    },
    "unexpected",
  );

  const mandatoryStringFields = [
    "event_id",
    "request_id",
    "app_id",
    "action",
    "created_at",
    "producer_id",
    "transport_principal_id",
    "intent_hash",
  ] as const;
  for (const field of mandatoryStringFields) {
    const missing = { ...typedAsk } as Record<string, unknown>;
    delete missing[field];
    requireRefusal(missing, field);
    requireRefusal({ ...typedAsk, [field]: 7 }, field);
    requireRefusal({ ...typedAsk, [field]: "" }, field);
  }
  requireRefusal({ ...typedAsk, intent_hash: "A".repeat(64) }, "intent_hash");
  requireRefusal({ ...typedAsk, intent_hash: "a".repeat(63) }, "intent_hash");

  const missingSequence = { ...typedAsk } as Record<string, unknown>;
  delete missingSequence.producer_sequence;
  requireRefusal(missingSequence, "producer_sequence");
  for (const producer_sequence of ["1", 0, -1, 1.5, Number.MAX_SAFE_INTEGER + 1]) {
    requireRefusal({ ...typedAsk, producer_sequence }, "producer_sequence");
  }

  const missingParent = { ...typedAsk } as Record<string, unknown>;
  delete missingParent.parent_event_id;
  requireRefusal(missingParent, "parent_event_id");
  requireRefusal({ ...typedAsk, parent_event_id: "parent" }, "parent_event_id");
  requireRefusal({ ...typedAsk, parent_event_id: 7 }, "parent_event_id");

  const missingActor = { ...typedAsk } as Record<string, unknown>;
  delete missingActor.claimed_actor;
  requireRefusal(missingActor, "claimed_actor");
  for (const claimed_actor of [
    "admin",
    {},
    { kind: "user" },
    { id: "forged-admin" },
    { kind: "", id: "forged-admin" },
    { kind: "user", id: "" },
    { kind: "user", id: "forged-admin", extra: true },
  ]) {
    requireRefusal({ ...typedAsk, claimed_actor }, "claimed_actor");
  }

  for (const payload of [
    null,
    [],
    {},
    { message: 7 },
    { message: "hello", extra: true },
    { system_prompt: "wrong action" },
  ]) {
    requireRefusal({ ...typedAsk, payload }, "payload");
  }
  const missingAskPayload = { ...typedAsk } as Record<string, unknown>;
  delete missingAskPayload.payload;
  requireRefusal(missingAskPayload, "payload");
  for (const payload of [
    null,
    [],
    {},
    { system_prompt: 7 },
    { system_prompt: "Be concise.", extra: true },
    { message: "wrong action" },
  ]) {
    requireRefusal({ ...typedInit, payload }, "payload");
  }

  for (const claimed_actor of [null, { kind: "user", id: "forged-admin" }]) {
    const normalized = requireNormalized({ ...typedAsk, claimed_actor });
    assert.equal(normalized.source.kind, "typed");
    if (normalized.source.kind === "typed") {
      assert.equal(
        normalized.source.transportPrincipalId,
        typedAsk.transport_principal_id,
      );
    }
  }
});

test("typed_ingress_source_build_contract", () => {
  const emittedNormalizer = readFileSync(
    new URL("../dist/typed-ingress.js", import.meta.url),
    "utf8",
  );
  const emittedBackgroundAgent = readFileSync(
    new URL("../dist/background-agent.js", import.meta.url),
    "utf8",
  );
  assert.match(emittedNormalizer, /normalizeHarnessAutoAction/);
  assert.match(emittedNormalizer, /routeHarnessAutoAction/);
  assert.match(emittedBackgroundAgent, /routeHarnessAutoAction/);
  assert.doesNotMatch(emittedNormalizer, /pi-coding-agent|pi-ai|doc-bridge/);
});
