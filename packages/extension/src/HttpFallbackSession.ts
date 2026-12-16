import type { Hocuspocus, WebSocketLike } from "@hocuspocus/server";
import { fromBase64, toBase64 } from "lib0/buffer";
import { CLOSE_EVENT, OPEN_EVENT, type OpenPayload } from "./protocol.ts";

// @hocuspocus/server does not export `ClientConnection`; this is the type of
// what `handleConnection` returns.
type ClientConnection = ReturnType<Hocuspocus["handleConnection"]>;

// `WebSocket.readyState` values; the package does not import @hocuspocus/*
// at runtime.
const OPEN = 1;
const CLOSED = 3;

// Written first on every event stream, so proxies that buffer small responses
// flush the headers and the stream starts moving.
const SSE_PADDING = `:${" ".repeat(2048)}\n\n`;

const HEARTBEAT = ":\n\n";

const textEncoder = new TextEncoder();

// `Document.broadcast` hands the same buffer to every connection, so a
// broadcast is encoded once, not once per session.
const encodedMessages = new WeakMap<Uint8Array, string>();

function encodeMessage(data: Parameters<WebSocketLike["send"]>[0]): string {
	if (data instanceof Uint8Array) {
		let encoded = encodedMessages.get(data);
		if (encoded === undefined) {
			encoded = toBase64(data);
			encodedMessages.set(data, encoded);
		}
		return encoded;
	}

	if (ArrayBuffer.isView(data)) {
		return toBase64(
			new Uint8Array(data.buffer, data.byteOffset, data.byteLength),
		);
	}
	if (data instanceof ArrayBuffer) {
		return toBase64(new Uint8Array(data));
	}
	throw new TypeError("HttpFallback only sends binary messages");
}

function event(name: string, payload: unknown): string {
	return `event: ${name}\ndata: ${JSON.stringify(payload)}\n\n`;
}

export interface HttpFallbackSessionOptions {
	/** The secret that authorises the requests of the session. */
	key: string;
	/** Interval of the heartbeats on the event stream, in ms. */
	heartbeat: number;
	/** Largest POST body the server accepts; the client is told on open. */
	maxPayload: number;
	/** Hands the session to Hocuspocus, as the socket of a new connection. */
	connect: (socket: WebSocketLike) => ClientConnection;
	/** Called once when the session is over: remove it from the map. */
	onClose: () => void;
}

/**
 * One client of the HTTP fallback, presented to Hocuspocus as a WebSocket.
 * The session lives exactly as long as its event stream: downstream messages
 * are written to the stream, upstream messages come in through `receive`.
 */
export class HttpFallbackSession implements WebSocketLike {
	readonly key: string;

	readyState: number = OPEN;

	readonly clientConnection: ClientConnection;

	private controller: ReadableStreamDefaultController<Uint8Array> | undefined;

	private heartbeatTimer: ReturnType<typeof setInterval> | undefined;

	private readonly options: HttpFallbackSessionOptions;

	constructor(options: HttpFallbackSessionOptions) {
		this.options = options;
		this.key = options.key;
		this.clientConnection = options.connect(this);
	}

	/** The response that carries the event stream. */
	open(): Response {
		const payload: OpenPayload = {
			key: this.key,
			heartbeatInterval: this.options.heartbeat,
			maxPayload: this.options.maxPayload,
		};

		const stream = new ReadableStream<Uint8Array>({
			start: (controller) => {
				this.controller = controller;
				controller.enqueue(
					textEncoder.encode(SSE_PADDING + event(OPEN_EVENT, payload)),
				);
				// Jittered, so the heartbeats of many sessions do not line up.
				this.heartbeatTimer = setInterval(
					() => this.enqueue(textEncoder.encode(HEARTBEAT)),
					this.options.heartbeat * (0.8 + 0.2 * Math.random()),
				);
				this.heartbeatTimer.unref?.();
			},
			// The client went away.
			cancel: () => this.finish({ code: 1006, reason: "" }),
		});

		return new Response(stream, {
			headers: {
				"Content-Type": "text/event-stream",
				"X-Accel-Buffering": "no",
			},
		});
	}

	send(data: Parameters<WebSocketLike["send"]>[0]): void {
		if (this.readyState !== OPEN) {
			return;
		}
		this.enqueue(textEncoder.encode(`data: ${encodeMessage(data)}\n\n`));
	}

	/** Hand the messages of a POST to Hocuspocus, in order. */
	receive(lines: string[]): void {
		for (const line of lines) {
			// A message may close the connection, and the rest is not for it.
			if (this.readyState !== OPEN) {
				return;
			}
			this.clientConnection.handleMessage(fromBase64(line));
		}
	}

	close(code = 1000, reason = ""): void {
		if (this.readyState !== OPEN || !this.controller) {
			return;
		}
		this.controller.enqueue(
			textEncoder.encode(event(CLOSE_EVENT, { code, reason })),
		);
		this.controller.close();
		this.finish({ code, reason });
	}

	private enqueue(bytes: Uint8Array): void {
		if (this.readyState !== OPEN || !this.controller) {
			return;
		}
		try {
			this.controller.enqueue(bytes);
		} catch {
			// The stream is closed or errored: the client is gone.
			this.finish({ code: 1006, reason: "" });
		}
	}

	private finish(closeEvent: { code: number; reason: string }): void {
		if (this.readyState === CLOSED) {
			return;
		}
		this.readyState = CLOSED;
		clearInterval(this.heartbeatTimer);
		this.options.onClose();
		// Hocuspocus may be the caller, in the middle of its own cleanup.
		queueMicrotask(() => this.clientConnection.handleClose(closeEvent));
	}
}
