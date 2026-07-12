import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

type ValidationErrorCode =
  | "UnsupportedProtocolVersion"
  | "InvalidField"
  | "InvalidManifest";

type ValidationError = {
  code: ValidationErrorCode;
  field: string;
};

const protocolVersion = "cfp-lite/0.1";
const permissionLevels = new Set([
  "ReadOnly",
  "RequiresConfirmation",
  "AutoExecutable",
  "Forbidden",
]);

function readFixture(name: string): string {
  const fixture = new URL(
    `../../../../cfp-lite-core/tests/fixtures/cfp_lite/${name}`,
    import.meta.url,
  );
  return readFileSync(fixture, "utf8");
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function validateEnvelope(value: unknown): ValidationError | null {
  if (!isRecord(value)) {
    return { code: "InvalidField", field: "envelope" };
  }

  if (value.protocol !== protocolVersion) {
    return { code: "UnsupportedProtocolVersion", field: "protocol" };
  }

  for (const field of [
    "event_id",
    "request_id",
    "app_id",
    "type",
    "action",
    "created_at",
  ]) {
    if (typeof value[field] !== "string" || value[field].length === 0) {
      return { code: "InvalidField", field };
    }
  }

  if (value.claimed_actor !== null) {
    if (!isRecord(value.claimed_actor)) {
      return { code: "InvalidField", field: "claimed_actor" };
    }
    for (const field of ["kind", "id"]) {
      if (
        typeof value.claimed_actor[field] !== "string" ||
        value.claimed_actor[field].length === 0
      ) {
        return { code: "InvalidField", field: `claimed_actor.${field}` };
      }
    }
  }

  if (!(value.parent_event_id === null || typeof value.parent_event_id === "string")) {
    return { code: "InvalidField", field: "parent_event_id" };
  }
  if (!("payload" in value)) {
    return { code: "InvalidField", field: "payload" };
  }

  return null;
}

function validActionPattern(action: string): boolean {
  if (!action.includes("*")) {
    return action.length > 0;
  }
  return (
    action.endsWith(".*") &&
    action.slice(0, -2).length > 0 &&
    action.indexOf("*") === action.length - 1
  );
}

function validateManifest(value: unknown): ValidationError | null {
  if (
    !isRecord(value) ||
    typeof value.manifest_version !== "string" ||
    value.manifest_version.length === 0 ||
    !isRecord(value.actions)
  ) {
    return { code: "InvalidManifest", field: "manifest" };
  }

  for (const [action, rule] of Object.entries(value.actions)) {
    if (
      !validActionPattern(action) ||
      !isRecord(rule) ||
      typeof rule.permission !== "string" ||
      !permissionLevels.has(rule.permission)
    ) {
      return { code: "InvalidManifest", field: "actions" };
    }
  }

  return null;
}

test("cfp_lite_typescript_fixture_contract", () => {
  const envelope: unknown = JSON.parse(readFixture("envelope-valid.json"));
  assert.equal(validateEnvelope(envelope), null);

  const manifest: unknown = JSON.parse(readFixture("manifest-valid.json"));
  assert.equal(validateManifest(manifest), null);

  const invalid: unknown = JSON.parse(
    readFixture("envelope-invalid-unsupported.json"),
  );
  assert.equal(validateEnvelope(invalid)?.code, "UnsupportedProtocolVersion");
});
