import type { IncomingMessage, ServerResponse } from "node:http";
import type {
	Extension,
	Hocuspocus,
	onConfigurePayload,
	onRequestPayload,
} from "@hocuspocus/server";
import { HttpFallbackSession } from "./HttpFallbackSession.ts";
import { toWebRequest, writeWebResponse } from "./nodeHttp.ts";
import { SESSION_PARAMETER } from "./protocol.ts";

export interface HttpFallbackConfiguration {
	/**
	 * Browser origins allowed to use the fallback. "*" allows any origin
	 * without credentials. With a list, requests from other origins get 403, the
	 * app's own origin included if it is not listed. Set a list when hooks
	 * authenticate with cookies.
	 */
	allowedOrigins: "*" | string[];
	/**
	 * Send Access-Control-Allow-Credentials, which a provider on another origin
	 * needs for its `withCredentials` option. Requires a list in allowedOrigins.
	 */
	allowCredentials: boolean;
	/** Interval of the heartbeat comments on an event stream, in ms. */
	heartbeatInterval: number;
	/**
	 * Largest accepted POST body in bytes: the session key on the first line,
	 * then one base64 encoded message per line. At least 64, so that the key
	 * fits. It applies before authentication, like the `maxPayload` of
	 * `websocketOptions`.
	 */
	maxPayload: number;
	/**
	 * Sessions held in memory, of all clients together. At the limit a new
	 * session is refused with 503.
	 */
	maxSessions: number;
}

export const defaultHttpFallbackConfiguration: HttpFallbackConfiguration = {
	allowedOrigins: "*",
	allowCredentials: false,
	heartbeatInterval: 25_000,
	maxPayload: 10 * 1024 * 1024,
	maxSessions: 10_000,
};

// How long `destroy` waits for the responses on their way to finish, so
// that the close event reaches clients that are still downloading. The
// time the Node.js bridge gives an ended response to flush, too.
const DESTROY_GRACE = 5_000;

const SESSION_ID = /^[A-Za-z0-9_-]{16,64}$/;

// Base64 alphabet followed by at most two padding characters. Combined with a
// length that is a multiple of four this accepts exactly the canonical
// encoding. A pattern with a repeated group would overflow the regex stack on
// multi-megabyte lines.
const BASE64 = /^[A-Za-z0-9+/]*={0,2}$/;

// Session keys are UUIDs; a longer first line is never a key.
const MAX_KEY_LENGTH = 64;

const RESPONSE_HEADERS = {
	"Cache-Control": "no-store, no-transform",
	"X-Content-Type-Options": "nosniff",
};

function isOrigin(entry: unknown): boolean {
	if (typeof entry !== "string" || entry === "null") {
		return false;
	}
	try {
		return new URL(entry).origin === entry;
	} catch {
		return false;
	}
}

function isBase64(line: string): boolean {
	return line !== "" && line.length % 4 === 0 && BASE64.test(line);
}

// Compare without returning early, so the time taken does not reveal how many
// leading characters of a guessed key were right.
function keysEqual(candidate: string, key: string): boolean {
	if (candidate.length !== key.length) {
		return false;
	}
	let difference = 0;
	for (let index = 0; index < key.length; index += 1) {
		difference |= candidate.charCodeAt(index) ^ key.charCodeAt(index);
	}
	return difference === 0;
}

function text(
	status: number,
	body: string,
	headers?: Record<string, string>,
): Response {
	return new Response(body, {
		status,
		headers: { "Content-Type": "text/plain; charset=utf-8", ...headers },
	});
}

function noContent(): Response {
	return new Response(null, { status: 204 });
}

// The answer to an unknown session and to a wrong key, indistinguishable on
// purpose.
function notFound(): Response {
	return text(404, "Session not found");
}

function withHeaders(
	response: Response,
	headers: Record<string, string>,
): Response {
	for (const [name, value] of Object.entries(headers)) {
		response.headers.set(name, value);
	}
	return response;
}

function validate(configuration: HttpFallbackConfiguration): void {
	const { allowedOrigins, allowCredentials } = configuration;
	if (
		allowedOrigins !== "*" &&
		!(
			Array.isArray(allowedOrigins) &&
			allowedOrigins.length > 0 &&
			allowedOrigins.every(isOrigin)
		)
	) {
		throw new Error(
			'HttpFallback: allowedOrigins must be "*" or a non-empty array of origins such as "https://app.example.com"',
		);
	}

	if (allowCredentials && allowedOrigins === "*") {
		throw new Error(
			"HttpFallback: allowCredentials requires an explicit allowedOrigins list",
		);
	}

	for (const [key, minimum] of [
		["heartbeatInterval", 1000],
		["maxPayload", MAX_KEY_LENGTH],
		["maxSessions", 1],
	] as const) {
		const value = configuration[key];
		if (!Number.isInteger(value) || value < minimum) {
			throw new Error(
				`HttpFallback: ${key} must be an integer of at least ${minimum}`,
			);
		}
	}
}

/**
 * Read the body of a POST: the session key on the first line, then one
 * message per line. Returns the message lines, or the response for a body
 * that is refused. The key is checked as soon as its line is complete, so a
 * sender without it cannot make the server buffer `limit` bytes. A body that
 * is refused is left where it is; `fetch` drops the rest.
 */
async function readBody(
	request: Request,
	limit: number,
	isKey: (line: string) => boolean,
): Promise<string[] | Response> {
	const reader = request.body?.getReader();
	const decoder = new TextDecoder();
	let body = "";
	let size = 0;
	let keyAccepted = false;

	// Whether the first line is not the key. It is judged once it is complete
	// (`final`: the body has ended) or too long to be a key.
	const keyRefused = (final: boolean): boolean => {
		const end = body.indexOf("\n");
		const line = end === -1 ? body : body.slice(0, end);
		if (line.length > MAX_KEY_LENGTH) {
			return true;
		}
		if (end === -1 && !final) {
			return false;
		}
		keyAccepted = isKey(line);
		return !keyAccepted;
	};

	try {
		while (reader) {
			const { done, value } = await reader.read();
			if (done) {
				break;
			}

			// The key is judged before the size, so that a sender without it
			// only ever gets the answer an unknown session gets.
			size += value.byteLength;
			body += decoder.decode(value, { stream: true });
			if (!keyAccepted && keyRefused(false)) {
				return notFound();
			}
			if (size > limit) {
				return text(413, "Payload too large");
			}
		}
	} catch {
		// The client went away in the middle of its request.
		return text(400, "Incomplete request");
	} finally {
		// What is left of a refused body is for `discard`.
		reader?.releaseLock();
	}

	body += decoder.decode();
	if (!keyAccepted && keyRefused(true)) {
		return notFound();
	}

	return body.split("\n").slice(1);
}

/**
 * Read what is left of a request body and drop it. A request that is
 * answered while its body waits unread leaves the connection in a state in
 * which Node.js loses the answer, or the next request on it. Nothing is
 * buffered. Node.js closes a connection that stays silent after its answer
 * (`keepAliveTimeout`), which ends the read; other runtimes need not, so a
 * body that stops arriving for `patience` ms is given up.
 */
function discard(
	body: ReadableStream<Uint8Array> | null,
	patience: number,
): void {
	// Locked: the caller reads it itself.
	if (!body || body.locked) {
		return;
	}

	const reader = body.getReader();
	let timer: ReturnType<typeof setTimeout> | undefined;
	const drain = async () => {
		try {
			while (true) {
				clearTimeout(timer);
				timer = setTimeout(() => {
					reader.cancel().catch(() => {});
				}, patience);
				timer.unref?.();
				if ((await reader.read()).done) {
					return;
				}
			}
		} catch {
			// The client went away.
		} finally {
			clearTimeout(timer);
		}
	};
	void drain();
}

/**
 * Serves the SSE fallback of Hocuspocus: the regular Hocuspocus protocol,
 * base64 encoded, server-sent events downstream and POST upstream. Every
 * session is handed to `Hocuspocus.handleConnection`, so hooks, token
 * authentication, multiplexing and close codes work as over WebSocket.
 *
 * Add it to the `extensions` of a `Server`, and it answers the requests that
 * carry `hp_sid` in front of the other `onRequest` hooks. Behind your own HTTP
 * server, route the requests for which `matches` returns true to
 * `handleNodeRequest` (Express, Koa, `node:http`) or, on other runtimes, to
 * `fetch`.
 *
 * - Sessions live in this instance's memory. With several instances, the
 *   load balancer has to route by the `hp_sid` query parameter.
 * - `onUpgrade` hooks run for the request that opens a session, with the
 *   request in `request` and an empty `head`. They do not run for the POSTs of
 *   the session.
 * - Hocuspocus' `timeout` closes a session that stays silent, with 4408. The
 *   client pings on every heartbeat, so a healthy session stays alive.
 * - A POST, i.e. one batch of messages, has to arrive within the HTTP
 *   server's request timeout (Node.js: `requestTimeout` of `http.Server`,
 *   5 minutes by default).
 */
export class HttpFallback<Context = any> implements Extension {
	extensionName = "HttpFallback";

	readonly configuration: HttpFallbackConfiguration;

	private instance: Hocuspocus<Context> | undefined;

	private readonly sessions = new Map<string, HttpFallbackSession>();

	/** The responses on their way through `handleNodeRequest`, and their writes. */
	private readonly writes = new Map<ServerResponse, Promise<void>>();

	private destroyed = false;

	constructor(configuration?: Partial<HttpFallbackConfiguration>) {
		this.configuration = {
			...defaultHttpFallbackConfiguration,
			...configuration,
		};
		validate(this.configuration);
	}

	async onConfigure({ instance }: onConfigurePayload): Promise<void> {
		this.instance = instance;
	}

	/**
	 * Answers the requests of the fallback and ends the chain of `onRequest`
	 * hooks for them. The empty rejection is how a hook tells the `Server` that
	 * the request is taken care of: no later hook runs and the default answer is
	 * not written.
	 */
	async onRequest({ request, response, instance }: onRequestPayload) {
		if (!this.matches(request)) {
			return;
		}

		this.instance = instance;
		// An event stream stays open as long as its session: not awaited.
		void this.handleNodeRequest(request, response);
		return Promise.reject();
	}

	async onDestroy(): Promise<void> {
		await this.destroy();
	}

	/**
	 * True when the request carries `hp_sid`. Accepts a web Request or a Node
	 * IncomingMessage. Never throws.
	 */
	matches(request: { url?: string }): boolean {
		// Not `new URL`: the URL of a Node.js request is a path, and one that
		// contains "://" would be taken for a full URL.
		const url = request.url ?? "";
		const queryStart = url.indexOf("?");

		return (
			queryStart !== -1 &&
			new URLSearchParams(url.slice(queryStart + 1)).has(SESSION_PARAMETER)
		);
	}

	/**
	 * Handle a request of the fallback. Resolves with a response for every
	 * request, errors included.
	 */
	async fetch(request: Request, defaultContext?: Context): Promise<Response> {
		const instance = this.hocuspocus();
		const cors = this.corsHeaders(request);
		const response = cors
			? await this.route(instance, request, defaultContext).catch((error) => {
					console.error(error);
					return text(500, "Internal server error");
				})
			: text(403, "Origin not allowed");

		// A client may stay silent for `timeout`, in the middle of a body too.
		discard(request.body, instance.configuration.timeout);
		return withHeaders(response, { ...RESPONSE_HEADERS, ...cors });
	}

	/**
	 * Handle a request of a Node.js HTTP server. Never rejects once the
	 * extension is configured.
	 */
	async handleNodeRequest(
		request: IncomingMessage,
		response: ServerResponse,
		defaultContext?: Context,
	): Promise<void> {
		const instance = this.hocuspocus();
		const write = this.writeNodeResponse(
			instance,
			request,
			response,
			defaultContext,
		);
		this.writes.set(response, write);
		try {
			await write;
		} finally {
			this.writes.delete(response);
		}
	}

	private async writeNodeResponse(
		instance: Hocuspocus<Context>,
		request: IncomingMessage,
		response: ServerResponse,
		defaultContext?: Context,
	): Promise<void> {
		try {
			// The request that opens a session passes the same gates as a WebSocket
			// upgrade. Its POSTs belong to a session that passed them.
			if (request.method === "GET") {
				try {
					await instance.hooks("onUpgrade", {
						request,
						socket: request.socket,
						head: Buffer.alloc(0),
						instance,
					});
				} catch {
					// A hook that rejects either answered the request itself, or says
					// no. Whatever it threw was logged by `hooks`.
					if (
						request.socket.destroyed ||
						request.socket.writableEnded ||
						response.headersSent
					) {
						return;
					}
					await writeWebResponse(
						response,
						withHeaders(text(403, "Forbidden"), RESPONSE_HEADERS),
					);
					return;
				}
			}

			let webRequest: Request | undefined;
			try {
				webRequest = toWebRequest(request);
			} catch {
				// A malformed Host header, or a method the fetch API refuses.
			}

			await writeWebResponse(
				response,
				webRequest
					? await this.fetch(webRequest, defaultContext)
					: withHeaders(text(400, "Bad request"), RESPONSE_HEADERS),
			);
		} catch (error) {
			console.error(error);
			response.destroy();
		}
	}

	/**
	 * Close every session with 1001 and refuse new ones with 503. Resolves once
	 * the responses on their way through `handleNodeRequest` have been written,
	 * or after a grace period of 5 s, which destroys the ones still on their
	 * way. Responses served through `fetch` by another runtime are not waited
	 * for.
	 */
	async destroy(): Promise<void> {
		this.destroyed = true;

		for (const session of [...this.sessions.values()]) {
			session.close(1001, "Going Away");
		}

		// The close event is the last thing a response on its way carries. A
		// client that reads slowly gets it; one that stopped reading holds
		// neither the shutdown nor, with its connection, the process.
		const grace = Promise.withResolvers<boolean>();
		const timer = setTimeout(() => grace.resolve(true), DESTROY_GRACE);
		const expired = await Promise.race([
			Promise.all(this.writes.values()).then(() => false),
			grace.promise,
		]);
		clearTimeout(timer);
		if (expired) {
			for (const response of this.writes.keys()) {
				response.destroy();
			}
		}
	}

	private hocuspocus(): Hocuspocus<Context> {
		if (!this.instance) {
			throw new Error(
				"HttpFallback: add the extension to Hocuspocus' extensions first",
			);
		}
		return this.instance;
	}

	/**
	 * The CORS headers for a response to the request, or null when the request
	 * comes from an origin that is not allowed.
	 */
	private corsHeaders(request: Request): Record<string, string> | null {
		const { allowedOrigins, allowCredentials } = this.configuration;
		if (allowedOrigins === "*") {
			return { "Access-Control-Allow-Origin": "*" };
		}

		const origin = request.headers.get("origin");
		if (origin === null) {
			// Cross-site navigations and no-cors requests carry cookies but no
			// Origin header.
			const site = request.headers.get("sec-fetch-site");
			return site === null || site === "same-origin" || site === "none"
				? {}
				: null;
		}
		if (!allowedOrigins.includes(origin)) {
			return null;
		}

		return {
			"Access-Control-Allow-Origin": origin,
			Vary: "Origin",
			...(allowCredentials && { "Access-Control-Allow-Credentials": "true" }),
		};
	}

	private async route(
		instance: Hocuspocus<Context>,
		request: Request,
		defaultContext?: Context,
	): Promise<Response> {
		if (this.destroyed || instance.isShuttingDown) {
			return text(503, "Server is shutting down");
		}

		if (request.method !== "GET" && request.method !== "POST") {
			return text(405, "Method not allowed", { Allow: "GET, POST" });
		}

		const parameters = new URL(request.url).searchParams;
		const id = parameters.get(SESSION_PARAMETER);
		if (id === null || !SESSION_ID.test(id)) {
			return text(400, "Invalid session id");
		}

		return request.method === "GET"
			? this.open(instance, id, request, defaultContext)
			: this.post(id, request);
	}

	/** A GET opens a session and is its event stream. */
	private open(
		instance: Hocuspocus<Context>,
		id: string,
		request: Request,
		defaultContext?: Context,
	): Response {
		if (this.sessions.has(id)) {
			return text(409, "Session exists");
		}

		if (this.sessions.size >= this.configuration.maxSessions) {
			return text(503, "Too many sessions");
		}

		return this.createSession(instance, id, request, defaultContext).open();
	}

	/**
	 * A POST is a request of an open session, proven by the key in its body: a
	 * batch of messages, or a ping when it has none.
	 */
	private async post(id: string, request: Request): Promise<Response> {
		const known = this.sessions.get(id);
		if (!known) {
			return notFound();
		}

		const lines = await readBody(
			request,
			this.configuration.maxPayload,
			(line) => keysEqual(line, known.key),
		);
		if (lines instanceof Response) {
			return lines;
		}

		// From here on everything runs synchronously. While the body was read,
		// the session may have closed, and its id may even have been used again.
		const session = this.sessions.get(id);
		if (session !== known || session.readyState !== 1) {
			return notFound();
		}

		// Liveness only counts once the key matched.
		session.clientConnection.touch();

		if (lines.length === 0) {
			return noContent();
		}
		if (!lines.every(isBase64)) {
			return text(400, "Invalid message");
		}
		session.receive(lines);

		return noContent();
	}

	private createSession(
		instance: Hocuspocus<Context>,
		id: string,
		request: Request,
		defaultContext?: Context,
	): HttpFallbackSession {
		// Hooks see the request that opened the session, without `hp_sid`.
		const url = new URL(request.url);
		url.searchParams.delete(SESSION_PARAMETER);
		const hookRequest = new Request(url, { headers: request.headers });

		const { timeout } = instance.configuration;
		const session = new HttpFallbackSession({
			key: crypto.randomUUID(),
			// Clients send a request on every heartbeat, so a heartbeat of at most
			// half the idle timeout keeps a healthy session alive.
			heartbeat: Math.min(
				this.configuration.heartbeatInterval,
				Math.max(1, Math.floor(timeout / 2)),
			),
			maxPayload: this.configuration.maxPayload,
			connect: (socket) =>
				instance.handleConnection(socket, hookRequest, defaultContext),
			onClose: () => this.sessions.delete(id),
		});
		this.sessions.set(id, session);

		return session;
	}
}
