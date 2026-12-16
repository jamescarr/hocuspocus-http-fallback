import net from "node:net";
import type { HocuspocusProvider } from "@hocuspocus/provider";
import type { ServerConfiguration } from "@hocuspocus/server";
import test, { type ExecutionContext } from "ava";
import { HttpFallback } from "../packages/extension/src/index.ts";
import {
	type FallbackSocket,
	createFallbackSocket,
} from "../packages/provider/src/index.ts";
import {
	newHocuspocus,
	newHocuspocusProvider,
	retryableAssertion,
	sleep,
} from "./utils/index.ts";

const DOCUMENT = "hocuspocus-test";

const setup = (
	t: ExecutionContext,
	options: Partial<ServerConfiguration> = {},
) =>
	newHocuspocus(t, {
		...options,
		extensions: [...(options.extensions ?? []), new HttpFallback()],
	});

/** A WebSocket that never opens, nor fails: a path that swallows the upgrade. */
class HangingWebSocket extends EventTarget {
	static constructed = 0;

	/** How long `close()` takes to report the close, like a closing handshake. */
	static closeDelay = 0;

	/** Closing reports `error` and never `close`, as Node.js 22 does. */
	static errorOnly = false;

	binaryType = "blob";

	readyState = 0;

	constructor(_url: string) {
		super();
		HangingWebSocket.constructed += 1;
	}

	send() {}

	close() {
		this.readyState = 3;
		if (HangingWebSocket.errorOnly) {
			this.dispatchEvent(new Event("error"));
			return;
		}
		setTimeout(() => {
			this.dispatchEvent(
				Object.assign(new Event("close"), { code: 1005, reason: "" }),
			);
		}, HangingWebSocket.closeDelay);
	}
}

const hanging = (closeDelay = 0, errorOnly = false) => {
	HangingWebSocket.constructed = 0;
	HangingWebSocket.closeDelay = closeDelay;
	HangingWebSocket.errorOnly = errorOnly;
	return HangingWebSocket as unknown as new (
		url: string,
	) => WebSocket;
};

const transportOf = (provider: HocuspocusProvider) =>
	(
		provider.configuration.websocketProvider.webSocket as unknown as
			| FallbackSocket
			| null
	)?.transport;

const reconnectQuickly = {
	delay: 10,
	minDelay: 10,
	initialDelay: 0,
	jitter: false,
};

test("a WebSocket that works stays the transport", async (t) => {
	const hocuspocus = await setup(t);
	const provider = newHocuspocusProvider(t, hocuspocus, {}, {
		WebSocketPolyfill: createFallbackSocket(),
	});

	await retryableAssertion(t, (tt) => tt.true(provider.isSynced));

	t.is(transportOf(provider), "websocket");
});

test("blocked WebSockets: connects over sse", async (t) => {
	const upgrades: Array<string | undefined> = [];
	const hocuspocus = await setup(t, {
		async onUpgrade({ request, socket }) {
			upgrades.push(request.headers.upgrade);
			if (request.headers.upgrade === "websocket") {
				socket.destroy();
				return Promise.reject();
			}
		},
	});
	// A socket destroyed in the middle of the handshake is reported as an
	// error at once, so SSE starts long before `connectTimeout`.
	const started = Date.now();
	const provider = newHocuspocusProvider(t, hocuspocus, {}, {
		WebSocketPolyfill: createFallbackSocket({ connectTimeout: 5000 }),
		...reconnectQuickly,
	});

	provider.document.getMap("m").set("key", "value");
	await retryableAssertion(t, (tt) => {
		tt.true(provider.isSynced);
		tt.is(hocuspocus.documents.get(DOCUMENT)?.getMap("m").get("key"), "value");
	});

	t.is(transportOf(provider), "sse");
	t.true(Date.now() - started < 3000);
	// The WebSocket was tried first, then the open request of the session.
	t.deepEqual(upgrades, ["websocket", undefined]);
});

test("a WebSocket that never opens falls back to sse after connectTimeout", async (t) => {
	const hocuspocus = await setup(t);
	const started = Date.now();
	const provider = newHocuspocusProvider(t, hocuspocus, {}, {
		WebSocketPolyfill: createFallbackSocket({
			WebSocket: hanging(),
			connectTimeout: 200,
		}),
	});

	await retryableAssertion(t, (tt) => tt.true(provider.isSynced));

	// Timers may fire a millisecond early.
	t.true(Date.now() - started >= 190);
	t.is(transportOf(provider), "sse");
	t.is(HangingWebSocket.constructed, 1);
});

test("a transport that failed is not tried again when the connection drops", async (t) => {
	let connects = 0;
	const hocuspocus = await setup(t, {
		async onConnect() {
			connects += 1;
		},
	});
	const provider = newHocuspocusProvider(t, hocuspocus, {}, {
		WebSocketPolyfill: createFallbackSocket({
			WebSocket: hanging(),
			connectTimeout: 200,
		}),
		...reconnectQuickly,
	});
	await retryableAssertion(t, (tt) => tt.true(provider.isSynced));
	t.is(HangingWebSocket.constructed, 1);

	hocuspocus.server!.httpServer.closeAllConnections();

	await retryableAssertion(t, (tt) => tt.is(connects, 2));
	t.is(transportOf(provider), "sse");
	t.is(HangingWebSocket.constructed, 1);
});

test("when every transport fails the socket reports error, then close with 1006", async (t) => {
	// A port nothing listens on.
	const probe = net.createServer();
	await new Promise<void>((resolve) => probe.listen(0, "127.0.0.1", resolve));
	const { port } = probe.address() as net.AddressInfo;
	await new Promise((resolve) => probe.close(resolve));

	const Socket = createFallbackSocket({ connectTimeout: 500 });
	const socket = new Socket(`ws://127.0.0.1:${port}`);
	const events: Array<{ type: string; code?: number; reason?: string }> = [];
	for (const type of ["open", "error", "close"]) {
		socket.addEventListener(type, (event) => {
			events.push({ type, code: event.code, reason: event.reason });
		});
	}

	await retryableAssertion(t, (tt) => tt.is(events.length, 2));
	await sleep(100);

	t.deepEqual(
		events.map((event) => event.type),
		["error", "close"],
	);
	t.is(events[1].code, 1006);
	t.truthy(events[1].reason);
	t.is(socket.readyState, 3);
});

test("close() while connecting stops the fallback, even when the WebSocket reports its close late", async (t) => {
	let sessionRequests = 0;
	const hocuspocus = await setup(t, {
		extensions: [
			{
				priority: 1000,
				async onRequest({ request }) {
					if (request.url?.includes("hp_sid=")) {
						sessionRequests += 1;
					}
				},
			},
		],
	});
	// The close event comes after the time the WebSocket would have been given
	// up at.
	const Socket = createFallbackSocket({
		WebSocket: hanging(400),
		connectTimeout: 200,
	});
	const socket = new Socket(hocuspocus.server!.webSocketURL);
	const closes: unknown[] = [];
	socket.addEventListener("close", (event) => closes.push(event));

	socket.close();
	await sleep(600);

	t.is(sessionRequests, 0);
	t.is(closes.length, 1);
	t.is(socket.readyState, 3);
	t.is(HangingWebSocket.constructed, 1);

	// The WebSocket was not marked as failed: the next socket tries it again.
	const next = new Socket(hocuspocus.server!.webSocketURL);
	next.close();
	t.is(HangingWebSocket.constructed, 2);
});

test("close() while connecting reports a close when the WebSocket only reports an error", async (t) => {
	const hocuspocus = await setup(t);
	const Socket = createFallbackSocket({
		WebSocket: hanging(0, true),
		connectTimeout: 200,
	});
	const socket = new Socket(hocuspocus.server!.webSocketURL);
	const closes: Array<{ code?: number }> = [];
	socket.addEventListener("close", (event) => closes.push(event));

	socket.close();
	await sleep(400);

	t.is(closes.length, 1);
	t.is(closes[0].code, 1006);
	t.is(socket.readyState, 3);
	t.is(HangingWebSocket.constructed, 1);
});

test("close() while the upgrade is pending reports exactly one close, on every Node.js", async (t) => {
	// Closing a connecting WebSocket ends in `error` and `close` (1006), but
	// not on Node.js 22, which stops after `error`. The provider only goes on
	// when `close` arrives.
	let upgrades = 0;
	let sessionRequests = 0;
	const hocuspocus = await setup(t, {
		async onUpgrade({ request }) {
			if (request.headers.upgrade === "websocket") {
				upgrades += 1;
				// Never answered.
				await new Promise(() => {});
			}
		},
		extensions: [
			{
				priority: 1000,
				async onRequest({ request }) {
					if (request.url?.includes("hp_sid=")) {
						sessionRequests += 1;
					}
				},
			},
		],
	});
	const Socket = createFallbackSocket({ connectTimeout: 5000 });
	const socket = new Socket(hocuspocus.server!.webSocketURL);
	const closes: Array<{ code?: number }> = [];
	socket.addEventListener("close", (event) => closes.push(event));
	await retryableAssertion(t, (tt) => tt.is(upgrades, 1));

	socket.close();

	await retryableAssertion(t, (tt) => tt.is(closes.length, 1));
	await sleep(300);
	t.is(closes.length, 1);
	t.is(closes[0].code, 1006);
	t.is(socket.readyState, 3);
	t.is(sessionRequests, 0);
});

test("invalid options are refused", (t) => {
	const transportsMessage =
		"transports must list at least one of: websocket, sse";
	const timeoutMessage =
		"connectTimeout must be a number between 1 and 2147483647";

	t.throws(() => createFallbackSocket({ transports: [] }), {
		message: transportsMessage,
	});
	t.throws(
		() => createFallbackSocket({ transports: ["polling"] as never }),
		{ message: transportsMessage },
	);
	t.throws(() => createFallbackSocket({ transports: "sse" as never }), {
		message: transportsMessage,
	});
	t.throws(() => createFallbackSocket({ connectTimeout: 0 }), {
		message: timeoutMessage,
	});
	t.throws(() => createFallbackSocket({ connectTimeout: 2 ** 31 }), {
		message: timeoutMessage,
	});
	t.throws(() => createFallbackSocket({ connectTimeout: Number.NaN }), {
		message: timeoutMessage,
	});
	t.notThrows(() => createFallbackSocket({ transports: ["sse"] }));
});
