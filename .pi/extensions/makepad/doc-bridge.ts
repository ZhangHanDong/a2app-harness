import WebSocket from "ws";
import { randomUUID } from "node:crypto";
import type { HarnessMessage } from "./types.js";

const HARNESS_WS = "ws://127.0.0.1:2341/";
const CONNECT_TIMEOUT_MS = 15_000;
const CONNECT_RETRY_MS = 500;
const QUICK_TIMEOUT_MS = 1_500;

// ── Connection state ─────────────────────────────────────────────────────

let ws: WebSocket | null = null;
let messageHandlers: Array<(msg: HarnessMessage) => void> = [];
let connectedResolve: (() => void) | null = null;
let connectedPromise: Promise<void> | null = null;
const commandIds = new WeakMap<object, string>();

const MAX_STREAMING_DELTA_BYTES = 65_536;

function isNonemptyString(value: unknown): value is string {
  return typeof value === "string" && value.length > 0;
}

function validateStreamingDelta(msg: Record<string, unknown>): void {
  const fields = ["type", "source_event_id", "app_id", "delta"];
  const unexpected = Object.keys(msg).find((field) => !fields.includes(field));
  if (unexpected !== undefined) {
    throw new TypeError(`invalid streaming delta field: ${unexpected}`);
  }
  const missing = fields.find((field) => !Object.hasOwn(msg, field));
  if (missing !== undefined) {
    throw new TypeError(`missing streaming delta field: ${missing}`);
  }
  if (!isNonemptyString(msg.source_event_id)) {
    throw new TypeError("invalid streaming delta source_event_id");
  }
  if (!isNonemptyString(msg.app_id)) {
    throw new TypeError("invalid streaming delta app_id");
  }
  if (typeof msg.delta !== "string") {
    throw new TypeError("invalid streaming delta payload");
  }
  if (Buffer.byteLength(msg.delta, "utf8") > MAX_STREAMING_DELTA_BYTES) {
    throw new TypeError("streaming delta exceeds UTF-8 byte limit");
  }
}

/**
 * Clone and bind a Pi→Harness message to a stable transport command identity.
 * The identity is deliberately unrelated to AuthorityStore execution IDs.
 */
export function prepareHarnessMessage(
  msg: Record<string, unknown>,
  idFactory: () => string = randomUUID,
): Record<string, unknown> {
  if (typeof msg !== "object" || msg === null || Array.isArray(msg)) {
    throw new TypeError("harness message must be an object");
  }
  if (!isNonemptyString(msg.type)) {
    throw new TypeError("harness message type must be a nonempty string");
  }

  if (msg.type === "send_streaming_delta") {
    validateStreamingDelta(msg);
    return { ...msg };
  }

  if (Object.hasOwn(msg, "execution_id")) {
    throw new TypeError("Pi messages must not supply execution_id");
  }
  if (Object.hasOwn(msg, "command_id")) {
    throw new TypeError("caller-supplied command_id is not accepted");
  }

  let commandId = commandIds.get(msg);
  if (commandId === undefined) {
    commandId = idFactory();
    if (
      !isNonemptyString(commandId) ||
      commandId.length > 128 ||
      commandId.startsWith("execution:")
    ) {
      throw new TypeError("invalid command_id transport identity");
    }
    commandIds.set(msg, commandId);
  }

  return { ...msg, command_id: commandId };
}

// ── Persistent event buffer ──────────────────────────────────────────────
//
// The event buffer accumulates incoming messages from the harness so that
// tools can inspect recent events even if they weren't listening at the
// moment the message arrived. This enables a "service worker" pattern where
// events are delivered asynchronously and can be processed by any tool.
//
// Buffer is keyed by message type, storing the most recent message of each
// type. This is intentionally NOT a queue — we only keep the latest value
// for each event type (user_response, error, status, etc.) because:
//   a) The CRDT doc state is the source of truth; these are just notifications
//   b) The harness sends many status/error updates; only the latest matters
//
// To clear: use clearEventBuffer()

const eventBuffer: Map<string, HarnessMessage> = new Map();

/** Get the latest message of a specific type from the buffer (or undefined) */
export function getBufferedEvent(type: string): HarnessMessage | undefined {
  return eventBuffer.get(type);
}

/** Get a copy of all buffered events */
export function getAllBufferedEvents(): HarnessMessage[] {
  return Array.from(eventBuffer.values());
}

/** Clear the event buffer */
export function clearEventBuffer(): void {
  eventBuffer.clear();
}

// ── Message handlers ────────────────────────────────────────────────────

export function onMessage(handler: (msg: HarnessMessage) => void): () => void {
  messageHandlers.push(handler);
  return () => {
    messageHandlers = messageHandlers.filter((h) => h !== handler);
  };
}

// ── Connection management ────────────────────────────────────────────────

export async function connectToHarness(): Promise<void> {
  if (connectedPromise) return connectedPromise;

  connectedPromise = new Promise<void>((resolve, reject) => {
    const deadline = Date.now() + CONNECT_TIMEOUT_MS;

    const tryConnect = () => {
      if (Date.now() > deadline) {
        connectedPromise = null;
        reject(new Error("Timed out connecting to harness"));
        return;
      }

      const socket = new WebSocket(HARNESS_WS);
      let settled = false;

      const cleanRetry = () => {
        if (settled) return;
        settled = true;
        socket.close();
        setTimeout(tryConnect, CONNECT_RETRY_MS);
      };

      socket.on("open", () => {
        ws = socket;
        connectedResolve = resolve;
      });

      socket.on("message", (data: Buffer) => {
        try {
          const msg = JSON.parse(data.toString()) as HarnessMessage;
          
          // Buffer the event (keyed by type) for later inspection
          eventBuffer.set(msg.type, msg);

          if (msg.type === "welcome") {
            if (connectedResolve) {
              connectedResolve();
              connectedResolve = null;
            }
          }

          // Notify all registered handlers
          for (const handler of messageHandlers) {
            handler(msg);
          }
        } catch (err) {
          // ignore parse errors
        }
      });

      socket.on("close", () => {
        ws = null;
        cleanRetry();
      });

      socket.on("error", () => {
        socket.close();
        cleanRetry();
      });

      const connectTimeout = setTimeout(() => {
        if (ws?.readyState !== WebSocket.OPEN) {
          cleanRetry();
        }
      }, CONNECT_RETRY_MS);

      socket.on("open", () => {
        clearTimeout(connectTimeout);
      });
    };

    tryConnect();
  });

  return connectedPromise;
}

export async function quickConnectCheck(): Promise<boolean> {
  // Quick TCP-level check: does anything answer on the harness port?
  // We try a WebSocket connect with a short deadline.
  return new Promise<boolean>((resolve) => {
    const socket = new WebSocket(HARNESS_WS);
    const timer = setTimeout(() => {
      socket.close();
      resolve(false);
    }, QUICK_TIMEOUT_MS);
    socket.on("open", () => {
      clearTimeout(timer);
      socket.close();
      resolve(true);
    });
    socket.on("error", () => {
      clearTimeout(timer);
      resolve(false);
    });
  });
}

export function sendToHarness(msg: object): void {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(prepareHarnessMessage(msg as Record<string, unknown>)));
  }
}
