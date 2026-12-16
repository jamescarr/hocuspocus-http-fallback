import { fromBase64, toBase64 } from "lib0/buffer";
import {
	CLOSE_EVENT,
	OPEN_EVENT,
	type OpenPayload,
	SESSION_PARAMETER,
} from "./protocol.ts";

// `WebSocket.readyState` values; the package does not import
// @hocuspocus/provider at runtime.
const CONNECTING = 0;
const OPEN = 1;
const CLOSED = 3;

// The slowest upload a POST is given time for, in bytes per second.
const MIN_UPLOAD_RATE = 16 * 1024;

// A longer delay overflows setTimeout, which then fires at once.
export const MAX_TIMEOUT = 2_147_483_647;

type Listener = (event: unknown) => void;

interface StreamEvent {
	event: string | null;
	data: string | null;
}

type StreamItem = { comment: string } | StreamEvent;

/** Replaces the deadline of a request with one `timeout` ms from now. */
type Watchdog = (timeout: number) => void;

/**
 * Receives the response of a request, and the signal that aborts it when the
 * socket closes or the deadline passes.
 */
type Consume<T> = (
	response: Response,
	watchdog: Watchdog,
	signal: AbortSignal,
) => Promise<T>;

/**
 * Parse what `HttpFallback` writes downstream, which is valid
 * `text/event-stream` with `\n` line endings. The text arrives in arbitrary
 * chunks; comments and events are reported in order.
 */
function createEventStreamParser(
	onItem: (item: StreamItem) => void,
): (text: string) => void {
	// The line that has not ended yet, in the pieces it arrived in. They are
	// joined once the line ends: appending each chunk to one string would copy
	// a large message again with every chunk.
	const pieces: string[] = [];
	let event: string | null = null;
	let data: string | null = null;

	const parseLine = (line: string) => {
		// A blank line ends an event.
		if (line === "") {
			if (event !== null || data !== null) {
				onItem({ event, data });
			}
			event = null;
			data = null;
			return;
		}

		if (line.startsWith(":")) {
			onItem({ comment: line.slice(1) });
			return;
		}

		const colon = line.indexOf(":");
		const field = colon === -1 ? line : line.slice(0, colon);
		// A space after the colon belongs to the syntax, not to the value.
		const value =
			colon === -1
				? ""
				: line.slice(line[colon + 1] === " " ? colon + 2 : colon + 1);

		if (field === "event") {
			event = value;
		} else if (field === "data") {
			data = data === null ? value : `${data}\n${value}`;
		}
	};

	return (text) => {
		let start = 0;
		for (
			let end = text.indexOf("\n");
			end !== -1;
			end = text.indexOf("\n", start)
		) {
			pieces.push(text.slice(start, end));
			parseLine(pieces.join(""));
			pieces.length = 0;
			start = end + 1;
		}
		if (start < text.length) {
			pieces.push(text.slice(start));
		}
	};
}

/**
 * Read the body of the event stream to its end and report its items.
 * `onChunk` runs after every chunk of the body. Fails with the reason of
 * `signal` once it aborts.
 *
 * The reader is cancelled here instead of trusting `fetch` to error the body:
 * Node's `fetch` reaches a body it has returned only through its own
 * `Request`, and once that is garbage collected the abort is lost and a
 * stalled stream is read forever (nodejs/undici#6070).
 */
async function readItems(
	response: Response,
	signal: AbortSignal,
	onItem: (item: StreamItem) => void,
	onChunk: () => void,
): Promise<void> {
	if (!response.body) {
		throw new Error("Response without a body");
	}
	if (signal.aborted) {
		throw signal.reason;
	}

	const parse = createEventStreamParser(onItem);
	const reader = response.body.getReader();
	const cancel = () => {
		reader.cancel(signal.reason).catch(() => {});
	};
	signal.addEventListener("abort", cancel, { once: true });
	const decoder = new TextDecoder();
	try {
		while (true) {
			const { done, value } = await reader.read();
			// A cancelled reader reports the end of the body.
			if (signal.aborted) {
				throw signal.reason;
			}
			if (done) {
				return;
			}
			parse(decoder.decode(value, { stream: true }));
			onChunk();
		}
	} finally {
		signal.removeEventListener("abort", cancel);
	}
}

function parseCloseEvent(text: string): { code: number; reason: string } {
	try {
		const { code, reason } = JSON.parse(text);
		if (typeof code === "number") {
			return { code, reason: typeof reason === "string" ? reason : "" };
		}
	} catch {
		// Fall through.
	}
	return { code: 1006, reason: "Invalid close event" };
}

function isPositive(value: unknown): value is number {
	return typeof value === "number" && value > 0 && Number.isFinite(value);
}

/** Why a request failed. `fetch` often keeps the actual reason in `cause`. */
function reasonOf(error: unknown): string {
	if (!(error instanceof Error)) {
		return String(error);
	}
	return error.cause instanceof Error
		? `${error.message}: ${error.cause.message}`
		: error.message;
}

/** 16 random bytes as hex. `crypto.randomUUID` is for secure origins only. */
function newSessionId(): string {
	const bytes = crypto.getRandomValues(new Uint8Array(16));
	return Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join(
		"",
	);
}

/**
 * Client side of the SSE fallback of `@jamescarr/hocuspocus-extension-http-fallback`:
 * server-sent events downstream, POST upstream. Presents the subset of the
 * browser `WebSocket` that `HocuspocusProviderWebsocket` uses.
 *
 * Uses `fetch` with a stream reader instead of `EventSource`, which cannot
 * POST, hides the status code and is not a global in Node.js.
 *
 * The session lives as long as the event stream. When the stream ends, or a
 * POST fails, the socket closes with 1006 and the provider reconnects with a
 * new session.
 */
export class SseSocket {
	binaryType = "arraybuffer";

	identifier = 0;

	readyState: number = CONNECTING;

	private readonly url: string;

	private readonly connectTimeout: number;

	/** Whether requests to another origin carry cookies. */
	private readonly credentials: RequestCredentials;

	private readonly sessionId = newSessionId();

	private readonly listeners = new Map<string, Set<Listener>>();

	/** The requests in flight; aborted when the socket closes. */
	private readonly controllers = new Set<AbortController>();

	/** The secret of the session; empty until the server has told it. */
	private key = "";

	private heartbeatInterval = 0;

	private maxPayload = 0;

	/** The messages that wait for the next POST, base64 encoded. */
	private queue: string[] = [];

	private flushScheduled = false;

	/** A POST is on its way: one at a time. */
	private posting = false;

	constructor(
		url: string,
		options: { connectTimeout: number; withCredentials: boolean },
	) {
		// As a WebSocket does, resolve a relative URL against the page, in a
		// worker against its script. Elsewhere there is neither, and the URL has
		// to be absolute. An absolute URL does not look for them: Deno throws on
		// any read of `location` unless it runs with `--location`.
		let resolved: URL;
		try {
			resolved = new URL(url);
		} catch {
			const page: {
				document?: { baseURI?: string };
				location?: { href?: string };
			} = globalThis;
			resolved = new URL(url, page.document?.baseURI ?? page.location?.href);
		}
		resolved.protocol = resolved.protocol.replace("ws", "http");
		this.url = resolved.href;
		this.connectTimeout = options.connectTimeout;
		this.credentials = options.withCredentials ? "include" : "same-origin";

		void this.stream();
	}

	addEventListener(type: string, listener: Listener): void {
		let listeners = this.listeners.get(type);
		if (!listeners) {
			listeners = new Set();
			this.listeners.set(type, listeners);
		}
		listeners.add(listener);
	}

	removeEventListener(type: string, listener: Listener): void {
		this.listeners.get(type)?.delete(listener);
	}

	send(data: Uint8Array | ArrayBuffer): void {
		if (this.readyState !== OPEN) {
			return;
		}

		this.queue.push(
			toBase64(data instanceof Uint8Array ? data : new Uint8Array(data)),
		);

		// One POST for all the messages of this tick.
		if (!this.flushScheduled) {
			this.flushScheduled = true;
			queueMicrotask(() => {
				this.flushScheduled = false;
				this.pump();
			});
		}
	}

	close(code = 1005, reason = ""): void {
		this.finish(code, reason);
	}

	private get closed(): boolean {
		return this.readyState === CLOSED;
	}

	private dispatch(type: string, event: unknown): void {
		for (const listener of this.listeners.get(type) ?? []) {
			try {
				listener(event);
			} catch (error) {
				// As with a WebSocket, a listener that throws is reported and does
				// not break the socket.
				queueMicrotask(() => {
					throw error;
				});
			}
		}
	}

	/**
	 * Send a request and hand its response to `consume`. The request, with its
	 * response body, is aborted when the socket closes and when its deadline
	 * passes: `timeout` ms from now, unless `consume` moves it.
	 */
	private async request<T>(
		init: RequestInit,
		timeout: number,
		consume: Consume<T>,
	): Promise<T> {
		const controller = new AbortController();
		this.controllers.add(controller);
		let timer: ReturnType<typeof setTimeout> | undefined;
		const watchdog = (delay: number) => {
			clearTimeout(timer);
			timer = setTimeout(
				() => controller.abort(new Error("Request timed out")),
				// `connectTimeout` may be the longest delay there is, and the time
				// for an upload comes on top of it.
				Math.min(delay, MAX_TIMEOUT),
			);
		};
		watchdog(timeout);

		try {
			const url = new URL(this.url);
			url.searchParams.set(SESSION_PARAMETER, this.sessionId);
			const response = await fetch(url, {
				...init,
				credentials: this.credentials,
				// A redirect would hand the key, and the token that travels with
				// it, to another address.
				redirect: "error",
				signal: controller.signal,
			});
			return await consume(response, watchdog, controller.signal);
		} finally {
			clearTimeout(timer);
			// Releases a response body that was not read to its end.
			controller.abort();
			this.controllers.delete(controller);
		}
	}

	/**
	 * Close the socket, once: abort every request, then dispatch `error` (only
	 * for a socket that failed to open) and `close`.
	 */
	private finish(code: number, reason: string): void {
		if (this.closed) {
			return;
		}

		const wasConnecting = this.readyState === CONNECTING;
		this.readyState = CLOSED;

		for (const controller of this.controllers) {
			controller.abort();
		}

		queueMicrotask(() => {
			if (wasConnecting && code === 1006) {
				this.dispatch("error", new Error(reason));
			}
			this.dispatch("close", { type: "close", code, reason });
		});
	}

	private readOpenPayload(data: string | null): void {
		const { key, heartbeatInterval, maxPayload }: Partial<OpenPayload> =
			JSON.parse(data ?? "null") ?? {};
		if (
			typeof key !== "string" ||
			key === "" ||
			!isPositive(heartbeatInterval) ||
			!isPositive(maxPayload)
		) {
			throw new Error("Invalid open event");
		}

		this.key = key;
		this.heartbeatInterval = heartbeatInterval;
		this.maxPayload = maxPayload;
	}

	/**
	 * Handle an item of the event stream. Throws when it breaks the protocol;
	 * the stream then counts as failed.
	 */
	private handleItem(item: StreamItem): void {
		// Nothing is dispatched after the socket closed, be it by a close event.
		if (this.closed) {
			return;
		}

		if ("comment" in item) {
			// A heartbeat; the padding and other comments say nothing.
			if (item.comment === "") {
				this.ping();
			}
			return;
		}

		const { event, data } = item;

		if (event === OPEN_EVENT) {
			if (this.readyState === CONNECTING) {
				this.readOpenPayload(data);
				this.readyState = OPEN;
				this.dispatch("open", { type: "open" });
			}
			return;
		}

		if (event === CLOSE_EVENT) {
			const { code, reason } = parseCloseEvent(data ?? "");
			this.finish(code, reason);
			return;
		}

		// Not a message: an event this version does not know.
		if (event !== null || data === null) {
			return;
		}

		if (this.readyState !== OPEN) {
			throw new Error("Message before the session opened");
		}

		let bytes: Uint8Array;
		try {
			bytes = fromBase64(data);
		} catch {
			this.finish(1006, "Invalid message");
			return;
		}

		// An exact copy: in Node.js a decoded view can sit in a shared pool.
		this.dispatch("message", {
			type: "message",
			data: bytes.buffer.slice(
				bytes.byteOffset,
				bytes.byteOffset + bytes.byteLength,
			),
		});
	}

	/** Keep the event stream open. It opens the session and carries it. */
	private async stream(): Promise<void> {
		try {
			await this.request({}, this.connectTimeout, (response, watchdog, signal) =>
				this.readStream(response, watchdog, signal),
			);
		} catch (error) {
			// A no-op once the socket closed, by a close event or by `close()`.
			this.finish(1006, reasonOf(error));
		}
	}

	/** Process the event stream until it ends or fails; it ends only on failure. */
	private async readStream(
		response: Response,
		watchdog: Watchdog,
		signal: AbortSignal,
	): Promise<void> {
		if (response.status !== 200) {
			throw new Error(`Unexpected status ${response.status}`);
		}
		// A server without the fallback answers with a greeting.
		if (
			!response.headers.get("content-type")?.startsWith("text/event-stream")
		) {
			throw new Error("Not an event stream");
		}

		await readItems(
			response,
			signal,
			(item) => this.handleItem(item),
			() => {
				// The session has `connectTimeout` to open, however its bytes
				// arrive: until then the deadline of the request stands. After that
				// the stream only has to keep arriving, and the server writes a
				// heartbeat every `heartbeatInterval`.
				if (this.readyState === OPEN) {
					watchdog(this.heartbeatInterval + this.connectTimeout);
				}
			},
		);

		throw new Error("Event stream ended");
	}

	/** Start a POST with the queued messages, unless one is on its way. */
	private pump(): void {
		if (this.posting || this.readyState !== OPEN) {
			return;
		}

		// As many of the queued messages as fit into one body.
		let size = this.key.length;
		let count = 0;
		while (
			count < this.queue.length &&
			size + 1 + this.queue[count].length <= this.maxPayload
		) {
			size += 1 + this.queue[count].length;
			count += 1;
		}

		if (count === 0) {
			// The first message does not fit into any body.
			if (this.queue.length > 0) {
				this.finish(1009, "Message Too Big");
			}
			return;
		}

		this.posting = true;
		void this.post(this.queue.splice(0, count));
	}

	/**
	 * POST a batch of messages, or a ping when there are none. A failure
	 * closes the socket: the provider reconnects, and Yjs resyncs what the
	 * batch carried. Afterwards, send what has been queued in the meantime.
	 */
	private async post(lines: string[]): Promise<void> {
		const body = [this.key, ...lines].join("\n");

		try {
			await this.request(
				{ method: "POST", body },
				// A large body takes its time on a slow connection.
				this.connectTimeout + (body.length / MIN_UPLOAD_RATE) * 1000,
				async (response) => {
					if (response.status === 204) {
						return;
					}
					if (response.status === 413) {
						this.finish(1009, "Message Too Big");
						return;
					}
					throw new Error(`Unexpected status ${response.status}`);
				},
			);
		} catch (error) {
			this.finish(1006, reasonOf(error));
			return;
		}

		this.posting = false;
		this.pump();
	}

	/**
	 * Answer a heartbeat: the request tells the server that the client is
	 * alive. A POST that is on its way does so as well.
	 */
	private ping(): void {
		if (this.readyState !== OPEN || this.posting) {
			return;
		}

		this.posting = true;
		void this.post([]);
	}
}
