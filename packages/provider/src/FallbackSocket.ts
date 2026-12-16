import { MAX_TIMEOUT, SseSocket } from "./SseSocket.ts";

export type FallbackTransport = "websocket" | "sse";

export interface FallbackSocketOptions {
	/** The transports to try, in order. */
	transports: FallbackTransport[];
	/** Time each transport gets to open, in ms. */
	connectTimeout: number;
	/** Whether the SSE requests carry credentials (`credentials: "include"`). */
	withCredentials: boolean;
	/** The WebSocket class to use. Defaults to `globalThis.WebSocket`. */
	WebSocket: (new (url: string) => WebSocket) | undefined;
}

/** The subset of `WebSocket` that `HocuspocusProviderWebsocket` uses. */
export interface FallbackSocket {
	binaryType: string;
	identifier: number;
	readonly readyState: number;
	/** The transport in use, or the one being tried. */
	readonly transport: FallbackTransport | null;
	// `any`: the provider's handlers take the payload of the event they listen
	// to, which `unknown` would not let them declare.
	addEventListener(type: string, listener: (event: any) => void): void;
	removeEventListener(type: string, listener: (event: any) => void): void;
	send(data: Uint8Array | ArrayBuffer): void;
	close(code?: number, reason?: string): void;
}

// `WebSocket.readyState` values; the package does not import
// @hocuspocus/provider at runtime.
const CONNECTING = 0;
const OPEN = 1;
const CLOSED = 3;

// How long a transport that failed to open is skipped by the sockets that
// follow, so that a blocked WebSocket costs one `connectTimeout`, not one per
// reconnect.
const FAILED_TRANSPORT_TTL = 300_000;

const TRANSPORTS: readonly FallbackTransport[] = ["websocket", "sse"];

type Listener = (event: unknown) => void;

/** What the two transports have in common. */
interface InnerSocket {
	binaryType: string;
	addEventListener(type: string, listener: Listener): void;
	removeEventListener(type: string, listener: Listener): void;
	send(data: Uint8Array<ArrayBuffer> | ArrayBuffer): void;
	close(code?: number, reason?: string): void;
}

function reasonOf(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
}

/**
 * Returns a class for the `WebSocketPolyfill` option of the Hocuspocus
 * provider. A socket of it tries the transports in order and reports `open`
 * once one of them works: a WebSocket that does not open within
 * `connectTimeout`, or fails to, is followed by the SSE transport.
 *
 * The provider builds a new socket for every reconnect, so the classes share
 * what they learned: a transport that failed to open is skipped for 5 minutes
 * (unless every transport failed). A transport that opened and dropped later
 * is not marked.
 *
 * ```ts
 * new HocuspocusProviderWebsocket({
 *   url,
 *   WebSocketPolyfill: createFallbackSocket(),
 * });
 * ```
 */
export function createFallbackSocket(
	options: Partial<FallbackSocketOptions> = {},
): new (
	url: string,
) => FallbackSocket {
	const {
		transports = ["websocket", "sse"],
		connectTimeout = 10_000,
		withCredentials = false,
		WebSocket: WebSocketClass = globalThis.WebSocket,
	} = options;

	if (
		!Array.isArray(transports) ||
		transports.length === 0 ||
		!transports.every((transport) => TRANSPORTS.includes(transport))
	) {
		throw new Error("transports must list at least one of: websocket, sse");
	}
	if (
		typeof connectTimeout !== "number" ||
		!(connectTimeout >= 1 && connectTimeout <= MAX_TIMEOUT)
	) {
		throw new Error(
			`connectTimeout must be a number between 1 and ${MAX_TIMEOUT}`,
		);
	}

	const configured = [...new Set(transports)];

	// When each transport may be tried again, shared by all sockets of the class.
	const failedUntil = new Map<FallbackTransport, number>();

	const markFailed = (transport: FallbackTransport) => {
		failedUntil.set(transport, Date.now() + FAILED_TRANSPORT_TTL);
	};

	const candidates = (): FallbackTransport[] => {
		const now = Date.now();
		const usable = configured.filter(
			(transport) => (failedUntil.get(transport) ?? 0) <= now,
		);
		return usable.length > 0
			? usable
			: [...configured].sort(
					(a, b) => (failedUntil.get(a) ?? 0) - (failedUntil.get(b) ?? 0),
				);
	};

	return class implements FallbackSocket {
		binaryType = "arraybuffer";

		identifier = 0;

		readyState: number = CONNECTING;

		transport: FallbackTransport | null = null;

		private readonly url: string;

		private readonly listeners = new Map<string, Set<Listener>>();

		/** The transports not tried yet. */
		private readonly pending = candidates();

		/** Why the last transport failed. */
		private failure = "";

		private inner: InnerSocket | undefined;

		/** Gives up on the WebSocket that is being tried, when it does not open. */
		private timer: ReturnType<typeof setTimeout> | undefined;

		private closedByCaller = false;

		private closeDispatched = false;

		constructor(url: string) {
			this.url = url;
			this.tryNext();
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
			if (this.readyState === OPEN) {
				// The provider sends `Uint8Array`s over their own buffers.
				this.inner?.send(data as Uint8Array<ArrayBuffer> | ArrayBuffer);
			}
		}

		close(code?: number, reason?: string): void {
			if (this.closedByCaller || this.readyState === CLOSED) {
				return;
			}

			// The `close` event of the inner socket follows, possibly late, and is
			// forwarded as it is. No other transport is tried, and the one that was
			// being tried is not marked as failed.
			this.closedByCaller = true;
			clearTimeout(this.timer);
			this.inner?.close(code, reason);
		}

		private dispatch(type: string, event: unknown): void {
			if (type === "close") {
				if (this.closeDispatched) {
					return;
				}
				this.closeDispatched = true;
			}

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

		private create(transport: FallbackTransport): InnerSocket {
			if (transport === "sse") {
				return new SseSocket(this.url, { connectTimeout, withCredentials });
			}

			const socket = new WebSocketClass(this.url);
			socket.binaryType = "arraybuffer";
			return socket;
		}

		/** Start the next transport, or give up when there is none. */
		private tryNext(): void {
			const transport = this.pending.shift();
			if (transport === undefined) {
				this.giveUp();
				return;
			}

			this.transport = transport;
			let inner: InnerSocket;
			try {
				inner = this.create(transport);
			} catch (error) {
				this.failure = reasonOf(error);
				markFailed(transport);
				this.tryNext();
				return;
			}
			this.inner = inner;

			let opened = false;

			const detach = () => {
				clearTimeout(this.timer);
				inner.removeEventListener("open", onOpen);
				inner.removeEventListener("message", onMessage);
				inner.removeEventListener("error", onError);
				inner.removeEventListener("close", onClose);
			};

			// The transport failed to open: remember it and try the next one.
			const failed = (reason: string) => {
				detach();
				this.failure = reason;
				markFailed(transport);
				this.tryNext();
			};

			const onOpen = (event: unknown) => {
				clearTimeout(this.timer);
				opened = true;
				failedUntil.delete(transport);
				this.readyState = OPEN;
				this.dispatch("open", event);
			};
			const onMessage = (event: unknown) => {
				if (opened) {
					this.dispatch("message", event);
				}
			};
			const onError = (event: unknown) => {
				if (opened) {
					this.dispatch("error", event);
					return;
				}
				const { message } = event as Partial<Error>;

				if (this.closedByCaller) {
					// Closing a socket that is still connecting is reported with `error`
					// and then `close` (1006). Node.js 22 stops after `error`, and the
					// provider only goes on once the `close` has arrived.
					detach();
					this.readyState = CLOSED;
					this.dispatch("close", {
						type: "close",
						code: 1006,
						reason: message || "",
					});
					return;
				}

				// A connection that failed is reported with `error` and then `close`.
				// Node.js 22 stops after `error` and leaves the socket connecting, so
				// the error is final here.
				detach();
				try {
					inner.close();
				} catch {
					// Nothing to release.
				}
				failed(message || "Connection failed");
			};
			const onClose = (event: unknown) => {
				// A close event of a WebSocket, or the one of `SseSocket`.
				const { code, reason } = event as Partial<CloseEvent>;
				if (!opened && !this.closedByCaller && code === 1006) {
					failed(reason || "Connection failed");
					return;
				}
				detach();
				this.readyState = CLOSED;
				this.dispatch("close", event);
			};

			inner.addEventListener("open", onOpen);
			inner.addEventListener("message", onMessage);
			inner.addEventListener("error", onError);
			inner.addEventListener("close", onClose);

			// A WebSocket that never opens, nor fails, would hold up the next
			// transport. The SSE transport enforces its own deadline, and the last
			// candidate has nothing to make room for.
			if (transport === "websocket" && this.pending.length > 0) {
				this.timer = setTimeout(() => {
					detach();
					try {
						inner.close();
					} catch {
						// Nothing to release.
					}
					failed("Connect timeout");
				}, connectTimeout);
			}
		}

		/** Every transport failed to open. */
		private giveUp(): void {
			this.readyState = CLOSED;
			const reason = this.failure;
			// The socket is being constructed: its listeners come after.
			queueMicrotask(() => {
				this.dispatch("error", new Error(reason));
				this.dispatch("close", { type: "close", code: 1006, reason });
			});
		}
	};
}
