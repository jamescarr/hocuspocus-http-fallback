import type { onCloseParameters } from "@hocuspocus/provider";
import type { Extension, ServerConfiguration } from "@hocuspocus/server";
import test, { type ExecutionContext } from "ava";
import { HttpFallback } from "../packages/extension/src/index.ts";
import { createFallbackSocket } from "../packages/provider/src/index.ts";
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

/** A provider over the SSE transport only, and quick to reconnect. */
const sseProvider = (
	t: ExecutionContext,
	hocuspocus: Awaited<ReturnType<typeof setup>>,
	options: Parameters<typeof newHocuspocusProvider>[2] = {},
) =>
	newHocuspocusProvider(t, hocuspocus, options, {
		WebSocketPolyfill: createFallbackSocket({ transports: ["sse"] }),
		delay: 10,
		minDelay: 10,
		initialDelay: 0,
		jitter: false,
	});

/**
 * Counts the POSTs the server sees, can delay or break them. It runs before
 * `HttpFallback` (priority 1000 against 100) and lets every request through.
 */
const watchPosts = () => {
	/** The content length of every POST. */
	const posts: number[] = [];
	const behaviour = { delay: 0, fail: false };
	const extension = {
		priority: 1000,
		async onRequest({ request }) {
			if (request.method !== "POST") {
				return;
			}
			posts.push(Number(request.headers["content-length"]));
			if (behaviour.fail) {
				request.socket.destroy();
				return Promise.reject();
			}
			await sleep(behaviour.delay);
		},
	} satisfies Extension;
	return Object.assign(behaviour, { posts, extension });
};

/**
 * Wait until the handshake is over: the provider may still be sending its
 * reply to the server's sync step after it is synced. Messages that reach
 * the server in order have all been posted before the last one.
 */
const settle = async (
	t: ExecutionContext,
	provider: ReturnType<typeof sseProvider>,
	received: string[],
	probe: ReturnType<typeof watchPosts>,
) => {
	await retryableAssertion(t, (tt) => tt.true(provider.isSynced));
	provider.sendStateless("settled");
	await retryableAssertion(t, (tt) => tt.true(received.includes("settled")));
	received.length = 0;
	probe.posts.length = 0;
};

test("sse: syncs changes in both directions", async (t) => {
	const hocuspocus = await setup(t);
	const viaSse = sseProvider(t, hocuspocus);
	const viaWebSocket = newHocuspocusProvider(t, hocuspocus);

	viaSse.document.getMap("m").set("fromSse", 1);
	await retryableAssertion(t, (tt) =>
		tt.is(viaWebSocket.document.getMap("m").get("fromSse"), 1),
	);

	viaWebSocket.document.getMap("m").set("fromWebSocket", 2);
	await retryableAssertion(t, (tt) =>
		tt.is(viaSse.document.getMap("m").get("fromWebSocket"), 2),
	);
});

test("sse: an authentication failure reaches the provider", async (t) => {
	const hocuspocus = await setup(t, {
		async onAuthenticate({ token }) {
			if (token !== "good") {
				throw new Error();
			}
		},
	});

	const reason = await new Promise<string>((resolve) => {
		sseProvider(t, hocuspocus, {
			token: "bad",
			onAuthenticationFailed: (data) => resolve(data.reason),
		});
	});

	t.is(reason, "permission-denied");
});

test("sse: a session without traffic stays open", async (t) => {
	let disconnects = 0;
	const hocuspocus = await setup(t, {
		timeout: 1000,
		async onDisconnect() {
			disconnects += 1;
		},
	});
	const provider = sseProvider(t, hocuspocus, { awareness: null });
	await retryableAssertion(t, (tt) => tt.true(provider.isSynced));

	await sleep(2500);

	t.is(disconnects, 0);
	t.true(provider.isSynced);
});

test("sse: messages arrive in order, batched while a POST is in flight", async (t) => {
	const probe = watchPosts();
	const received: string[] = [];
	const hocuspocus = await setup(t, {
		extensions: [probe.extension],
		async onStateless({ payload }) {
			received.push(payload);
		},
	});
	const provider = sseProvider(t, hocuspocus, { awareness: null });
	await settle(t, provider, received, probe);

	// The first POST takes a while; the messages sent meanwhile share the next.
	probe.delay = 150;
	const expected = Array.from({ length: 100 }, (_, index) => String(index));
	for (const payload of expected.slice(0, 50)) {
		provider.sendStateless(payload);
	}
	await sleep(30);
	for (const payload of expected.slice(50)) {
		provider.sendStateless(payload);
	}
	await retryableAssertion(t, (tt) => tt.is(received.length, 100));

	t.deepEqual(received, expected);
	t.is(probe.posts.length, 2);
});

test("sse: messages are split over POSTs of at most maxPayload, a message over it closes with 1009", async (t) => {
	const probe = watchPosts();
	const received: string[] = [];
	const closes: number[] = [];
	const extension = new HttpFallback({ maxPayload: 1000 });
	const hocuspocus = await newHocuspocus(t, {
		extensions: [probe.extension, extension],
		async onStateless({ payload }) {
			received.push(payload);
		},
	});
	const provider = sseProvider(t, hocuspocus, {
		awareness: null,
		onClose: ({ event }: onCloseParameters) => closes.push(event.code),
	});
	await settle(t, provider, received, probe);

	// A message is about 430 bytes encoded: two fit into a body.
	const messages = ["a", "b", "c", "d", "e", "f"].map((letter) =>
		letter.repeat(300),
	);
	for (const message of messages) {
		provider.sendStateless(message);
	}
	await retryableAssertion(t, (tt) => tt.is(received.length, 6));

	t.deepEqual(received, messages);
	t.is(probe.posts.length, 3);
	t.true(probe.posts.every((size) => size <= 1000));

	provider.sendStateless("x".repeat(2000));
	await retryableAssertion(t, (tt) => tt.true(closes.includes(1009)));
	t.false(received.includes("x".repeat(2000)));
});

test("sse: a POST that fails closes the socket, and the provider reconnects and resyncs", async (t) => {
	const probe = watchPosts();
	const closes: number[] = [];
	const hocuspocus = await setup(t, { extensions: [probe.extension] });
	const provider = sseProvider(t, hocuspocus, {
		onClose: ({ event }: onCloseParameters) => closes.push(event.code),
	});
	const observer = newHocuspocusProvider(t, hocuspocus);
	await retryableAssertion(t, (tt) => tt.true(provider.isSynced));

	// The server drops every POST: the edit cannot leave, nor can a reconnect
	// authenticate.
	probe.fail = true;
	provider.document.getMap("m").set("during", 1);
	await retryableAssertion(t, (tt) => tt.true(closes.length >= 2));
	t.is(observer.document.getMap("m").get("during"), undefined);
	t.true(closes.every((code) => code === 1006));

	probe.fail = false;
	await retryableAssertion(t, (tt) =>
		tt.is(observer.document.getMap("m").get("during"), 1),
	);
});

test("sse: a stream that drops reconnects and resyncs", async (t) => {
	let connects = 0;
	const hocuspocus = await setup(t, {
		async onConnect() {
			connects += 1;
		},
	});
	const closes: number[] = [];
	const provider = sseProvider(t, hocuspocus, {
		onClose: ({ event }: onCloseParameters) => closes.push(event.code),
	});
	await retryableAssertion(t, (tt) => tt.true(provider.isSynced));
	t.is(connects, 1);

	hocuspocus.server!.httpServer.closeAllConnections();
	await retryableAssertion(t, (tt) => tt.true(closes.includes(1006)));

	provider.document.getMap("m").set("after", 1);
	await retryableAssertion(t, (tt) => {
		tt.is(connects, 2);
		tt.is(hocuspocus.documents.get(DOCUMENT)?.getMap("m").get("after"), 1);
	});
});
