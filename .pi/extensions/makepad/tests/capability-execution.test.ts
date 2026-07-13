import assert from "node:assert/strict";
import test from "node:test";

import type {
  ExecutionStatusMessage,
  GateStatusMessage,
} from "../types.js";

type ValidationResult =
  | { ok: true; value: Record<string, unknown> }
  | { ok: false; error: { code: string; field: string } };

type AutoResponseCorrelation = {
  prepare(value: unknown): ValidationResult;
};

const docBridgeModule: {
  prepareHarnessMessage(
    msg: Record<string, unknown>,
    idFactory?: () => string,
  ): Record<string, unknown>;
} = await import(new URL("../doc-bridge.ts", import.meta.url).href);

const typedIngressModule: {
  normalizeHarnessAutoAction(value: unknown): ValidationResult;
  normalizeCapabilityStatus(value: unknown): ValidationResult;
  createAutoResponseCorrelation(value: unknown): AutoResponseCorrelation;
  routeHarnessAutoAction(
    value: unknown,
    callback: (value: Record<string, unknown>) => void,
    refusalCallback?: (value: Record<string, unknown>) => void,
  ): ValidationResult;
} = await import(new URL("../typed-ingress.ts", import.meta.url).href);

const { prepareHarnessMessage } = docBridgeModule;
const {
  createAutoResponseCorrelation,
  normalizeCapabilityStatus,
  normalizeHarnessAutoAction,
  routeHarnessAutoAction,
} = typedIngressModule;

const typedAsk = {
  type: "interaction.proposed",
  protocol: "cfp-lite/0.1",
  event_id: "makepad-host:fixed:77",
  request_id: "makepad-host:fixed:77",
  parent_event_id: null,
  app_id: "app:chat",
  claimed_actor: null,
  action: "agent.ask",
  payload: { message: "hello" },
  created_at: "1783872000123",
  producer_id: "makepad-host:fixed",
  producer_sequence: 77,
  transport_principal_id: "transport:makepad-host:fixed",
  intent_hash: "a".repeat(64),
} as const;

const legacyAsk = {
  type: "user_response",
  app_id: "app:chat",
  response: "ai:ask:hello",
  source_event_id: "legacy:app:chat:77",
} as const;

function requireValid(result: ValidationResult): Record<string, unknown> {
  assert.equal(result.ok, true, JSON.stringify(result));
  if (!result.ok) throw new Error("validation unexpectedly failed");
  return result.value;
}

function requireInvalid(result: ValidationResult, field?: string): void {
  assert.equal(result.ok, false, "invalid input must fail closed");
  if (result.ok) throw new Error("validation unexpectedly succeeded");
  assert.notEqual(result.error.code, "");
  assert.notEqual(result.error.field, "");
  if (field !== undefined) assert.equal(result.error.field, field);
}

test("non-delta harness messages reuse identity without mutating callers", () => {
  const msg = {
    type: "launch",
    app_id: "app",
    splash_body: 'Label{text:"ok"}',
  };
  const first = prepareHarnessMessage(msg, () => "cmd-1");
  const repeated = prepareHarnessMessage(msg, () => "cmd-2");
  const distinct = prepareHarnessMessage({ ...msg }, () => "cmd-3");

  assert.equal(first.command_id, "cmd-1");
  assert.equal(repeated.command_id, "cmd-1");
  assert.equal(distinct.command_id, "cmd-3");
  assert.notEqual(first, msg);
  assert.equal(Object.hasOwn(msg, "command_id"), false);
  assert.deepEqual(Object.keys(first).sort(), [
    "app_id",
    "command_id",
    "splash_body",
    "type",
  ]);

  const generated = prepareHarnessMessage({ type: "get_doc" });
  assert.match(String(generated.command_id), /^[0-9a-f]{8}-[0-9a-f-]{27}$/);
  assert.throws(
    () => prepareHarnessMessage({ type: "launch", execution_id: "forged" }),
    /execution_id/,
  );
  assert.throws(
    () =>
      prepareHarnessMessage({
        type: "launch",
        command_id: "execution:" + "c".repeat(64),
      }),
    /command_id/,
  );
  for (const forged of [
    { type: "launch", app_id: "one", command_id: "caller-shared" },
    { type: "launch", app_id: "two", command_id: "caller-shared" },
  ]) {
    assert.throws(
      () => prepareHarnessMessage(forged, () => "factory-owned"),
      /command_id/,
    );
  }
});

test("streaming deltas use only validated source correlation", () => {
  const delta = {
    type: "send_streaming_delta",
    source_event_id: typedAsk.event_id,
    app_id: typedAsk.app_id,
    delta: "x",
  };
  const prepared = prepareHarnessMessage(delta, () => "must-not-run");
  assert.deepEqual(prepared, delta);
  assert.notEqual(prepared, delta);
  assert.equal(Object.hasOwn(prepared, "command_id"), false);
  assert.equal(Object.hasOwn(delta, "command_id"), false);

  for (const malformed of [
    { ...delta, source_event_id: "" },
    { ...delta, source_event_id: 7 },
    { ...delta, app_id: "" },
    { ...delta, delta: 7 },
    { ...delta, unexpected: true },
    { ...delta, command_id: "forged" },
  ]) {
    assert.throws(() => prepareHarnessMessage(malformed), /streaming/i);
  }
});

test("typed and legacy actions retain the harness source event", () => {
  const typed = requireValid(normalizeHarnessAutoAction(typedAsk));
  const legacy = requireValid(normalizeHarnessAutoAction(legacyAsk));
  assert.deepEqual(typed.source, {
    kind: "typed",
    eventId: typedAsk.event_id,
    transportPrincipalId: typedAsk.transport_principal_id,
  });
  assert.deepEqual(legacy.source, {
    kind: "legacy",
    eventId: legacyAsk.source_event_id,
  });

  const typedCorrelation = createAutoResponseCorrelation(typed);
  const legacyCorrelation = createAutoResponseCorrelation(legacy);
  for (const [correlation, sourceEventId] of [
    [typedCorrelation, typedAsk.event_id],
    [legacyCorrelation, legacyAsk.source_event_id],
  ] as const) {
    const response = requireValid(
      correlation.prepare({
        type: "send_streaming_delta",
        app_id: "app:chat",
        source_event_id: sourceEventId,
        delta: "hello",
      }),
    );
    assert.equal(response.source_event_id, sourceEventId);
    assert.deepEqual(Object.keys(response).sort(), [
      "app_id",
      "delta",
      "source_event_id",
      "type",
    ]);
  }
});

test("typed action refusals emit one redacted correlated terminal response", () => {
  const dispatched: Record<string, unknown>[] = [];
  const refused: Record<string, unknown>[] = [];

  for (const action of ["fs.write", "vendor.unknown"]) {
    const message = {
      ...typedAsk,
      event_id: `makepad-host:fixed:${action}`,
      request_id: `makepad-host:fixed:${action}`,
      action,
      payload: {},
      intent_hash: "e".repeat(64),
    };
    const result = routeHarnessAutoAction(
      message,
      (value) => dispatched.push(value),
      (value) => refused.push(value),
    );
    requireInvalid(result, "action");
  }

  routeHarnessAutoAction(
    { ...typedAsk, action: "vendor.unknown", event_id: "", payload: {} },
    (value) => dispatched.push(value),
    (value) => refused.push(value),
  );

  assert.deepEqual(dispatched, []);
  assert.deepEqual(refused, [
    {
      type: "send_pi_response",
      app_id: typedAsk.app_id,
      source_event_id: "makepad-host:fixed:fs.write",
      data: "[Pi action rejected]",
      code: "PiActionRejected",
    },
    {
      type: "send_pi_response",
      app_id: typedAsk.app_id,
      source_event_id: "makepad-host:fixed:vendor.unknown",
      data: "[Pi action rejected]",
      code: "PiActionRejected",
    },
  ]);

  assert.equal(refused.length, 2, "unsafe correlation fields must not emit a terminal");
});

test("auto response correlation enforces exact app source shape byte limits and terminal state", () => {
  const action = requireValid(normalizeHarnessAutoAction(typedAsk));
  const correlation = createAutoResponseCorrelation(action);
  const acceptedBytes = "é".repeat(32_768);
  const rejectedBytes = acceptedBytes + "a";

  assert.equal(Buffer.byteLength(acceptedBytes, "utf8"), 65_536);
  assert.equal(Buffer.byteLength(rejectedBytes, "utf8"), 65_537);
  requireValid(
    correlation.prepare({
      type: "send_streaming_delta",
      app_id: typedAsk.app_id,
      source_event_id: typedAsk.event_id,
      delta: acceptedBytes,
    }),
  );
  requireInvalid(
    correlation.prepare({
      type: "send_streaming_delta",
      app_id: typedAsk.app_id,
      source_event_id: typedAsk.event_id,
      delta: rejectedBytes,
    }),
    "delta",
  );

  for (const [candidate, field] of [
    [
      {
        type: "send_streaming_delta",
        app_id: "app:other",
        source_event_id: typedAsk.event_id,
        delta: "x",
      },
      "app_id",
    ],
    [
      {
        type: "send_streaming_delta",
        app_id: typedAsk.app_id,
        source_event_id: "source:other",
        delta: "x",
      },
      "source_event_id",
    ],
    [
      {
        type: "send_streaming_delta",
        app_id: typedAsk.app_id,
        source_event_id: typedAsk.event_id,
        delta: "x",
        unexpected: true,
      },
      "unexpected",
    ],
    [
      {
        type: "send_streaming_delta",
        app_id: typedAsk.app_id,
        source_event_id: typedAsk.event_id,
      },
      "delta",
    ],
  ] as const) {
    requireInvalid(correlation.prepare(candidate), field);
  }

  const final = requireValid(
    correlation.prepare({
      type: "send_streaming_end",
      app_id: typedAsk.app_id,
      source_event_id: typedAsk.event_id,
      final_text: "done",
      code: null,
    }),
  );
  assert.deepEqual(Object.keys(final).sort(), [
    "app_id",
    "code",
    "final_text",
    "source_event_id",
    "type",
  ]);
  requireInvalid(
    correlation.prepare({
      type: "send_streaming_end",
      app_id: typedAsk.app_id,
      source_event_id: typedAsk.event_id,
      final_text: "late",
      code: null,
    }),
    "state",
  );
  requireInvalid(
    correlation.prepare({
      type: "send_streaming_delta",
      app_id: typedAsk.app_id,
      source_event_id: typedAsk.event_id,
      delta: "late",
    }),
    "state",
  );

  const errorCorrelation = createAutoResponseCorrelation(action);
  const error = requireValid(
    errorCorrelation.prepare({
      type: "send_streaming_end",
      app_id: typedAsk.app_id,
      source_event_id: typedAsk.event_id,
      final_text: "[Agent execution failed]",
      code: "AgentExecutionFailed",
    }),
  );
  assert.deepEqual(Object.keys(error).sort(), [
    "app_id",
    "code",
    "final_text",
    "source_event_id",
    "type",
  ]);
  requireInvalid(
    errorCorrelation.prepare({
      type: "send_streaming_end",
      app_id: typedAsk.app_id,
      source_event_id: typedAsk.event_id,
      final_text: "late",
      code: null,
    }),
    "state",
  );
});

test("session initialization final and error responses are correlated and redacted", () => {
  const init = requireValid(
    normalizeHarnessAutoAction({
      ...typedAsk,
      event_id: "makepad-host:fixed:78",
      request_id: "makepad-host:fixed:78",
      action: "agent.session.init",
      payload: { system_prompt: "Be concise." },
      producer_sequence: 78,
      intent_hash: "d".repeat(64),
    }),
  );
  const sourceEventId = (init.source as { eventId: string }).eventId;
  const success = requireValid(
    createAutoResponseCorrelation(init).prepare({
      type: "send_pi_response",
      app_id: "app:chat",
      source_event_id: sourceEventId,
      data: "[Session initialized with app-provided system prompt]",
      code: null,
    }),
  );
  assert.deepEqual(Object.keys(success).sort(), [
    "app_id",
    "code",
    "data",
    "source_event_id",
    "type",
  ]);

  const failed = requireValid(
    createAutoResponseCorrelation(init).prepare({
      type: "send_pi_response",
      app_id: "app:chat",
      source_event_id: sourceEventId,
      data: "[Agent initialization failed]",
      code: "AgentInitializationFailed",
    }),
  );
  assert.equal(failed.data, "[Agent initialization failed]");
  requireInvalid(
    createAutoResponseCorrelation(init).prepare({
      type: "send_pi_response",
      app_id: "app:chat",
      source_event_id: sourceEventId,
      data: "secret stack trace",
      code: "AgentInitializationFailed",
    }),
    "data",
  );
  requireInvalid(
    createAutoResponseCorrelation(init).prepare({
      type: "send_streaming_delta",
      app_id: "app:chat",
      source_event_id: sourceEventId,
      delta: "wrong response family",
    }),
    "type",
  );

  const ask = requireValid(normalizeHarnessAutoAction(typedAsk));
  const askCorrelation = createAutoResponseCorrelation(ask);
  requireValid(
    askCorrelation.prepare({
      type: "send_pi_response",
      app_id: typedAsk.app_id,
      source_event_id: typedAsk.event_id,
      data: "bg-session-id",
      code: null,
    }),
  );
  requireValid(
    askCorrelation.prepare({
      type: "send_streaming_delta",
      app_id: typedAsk.app_id,
      source_event_id: typedAsk.event_id,
      delta: "still nonterminal",
    }),
  );
  requireInvalid(
    createAutoResponseCorrelation(ask).prepare({
      type: "send_pi_response",
      app_id: typedAsk.app_id,
      source_event_id: typedAsk.event_id,
      data: "[Agent execution failed]",
      code: "AgentExecutionFailed",
    }),
    "code",
  );

  for (const malformedAction of [
    { ...ask, action: "agent.unknown" },
    { ...ask, payload: { message: "" } },
    { ...ask, payload: { message: "hello", unexpected: true } },
    { ...ask, unexpected: true },
    { ...ask, source: { kind: "typed", eventId: typedAsk.event_id } },
    { ...ask, source: { kind: "typed", eventId: typedAsk.event_id, transportPrincipalId: "" } },
    { ...ask, source: { kind: "forged", eventId: typedAsk.event_id } },
    { ...ask, source: { kind: "legacy", eventId: "" } },
  ]) {
    assert.throws(
      () => createAutoResponseCorrelation(malformedAction),
      /normalized auto action/i,
    );
  }
});

test("gate and execution status messages have exact validated shapes", () => {
  const gate: GateStatusMessage = {
    type: "gate_status",
    source_event_id: typedAsk.event_id,
    execution_id: null,
    action: "agent.ask",
    decision: "park",
    code: "ConfirmationRequired",
  };
  const execution: ExecutionStatusMessage = {
    type: "execution_status",
    source_event_id: typedAsk.event_id,
    execution_id: "execution:" + "b".repeat(64),
    state: "reconcile_required",
    code: "AmbiguousExternalEffect",
  };

  for (const message of [gate, execution]) {
    const normalized = requireValid(normalizeCapabilityStatus(message));
    assert.deepEqual(normalized, message);
    assert.deepEqual(Object.keys(normalized), Object.keys(message));
    requireInvalid(
      normalizeCapabilityStatus({ ...message, unexpected: true }),
      "unexpected",
    );
  }

  requireInvalid(normalizeCapabilityStatus({ ...gate, decision: "approved" }), "decision");
  requireInvalid(
    normalizeCapabilityStatus({ ...execution, state: "completed" }),
    "state",
  );
  requireInvalid(
    normalizeCapabilityStatus({ ...execution, execution_id: null }),
    "execution_id",
  );
});
