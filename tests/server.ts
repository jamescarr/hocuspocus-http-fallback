import type { ServerConfiguration } from "@hocuspocus/server";
import test, { type ExecutionContext } from "ava";
import {
	HttpFallback,
	type HttpFallbackConfiguration,
} from "../packages/extension/src/index.ts";
import { createFallbackSocket } from "../packages/provider/src/index.ts";
import {
	newHocuspocus,
	newHocuspocusProvider,
	retryableAssertion,
	sleep,
} from "./utils/index.ts";
import {
	authFrame,
	base64,
	newSessionId,
	openStream,
	post,
	sessionUrl,
} from "./utils/openStream.ts";

const setup = async (
	t: ExecutionContext,
	fallback: Partial<HttpFallbackConfiguration> = {},
	options: Partial<ServerConfiguration> = {},
) => {
	const extension = new HttpFallback(fallback);
	const hocuspocus = await newHocuspocus(t, {
		...options,
		extensions: [...(options.extensions ?? []), extension],
	});
	return { extension, hocuspocus, httpURL: hocuspocus.server!.httpURL };
};

test("a request without hp_sid is left to the server", async (t) => {
	const { httpURL } = await setup(t);

	const response = await fetch(httpURL);

	t.is(response.status, 200);
	t.is(await response.text(), "Welcome to Hocuspocus!");
});

test("the open request is an event stream that starts with hp-open", async (t) => {
	const { httpURL } = await setup(t, {}, { timeout: 20_000 });

	const stream = await openStream(httpURL);

	t.true(
		stream.response.headers.get("content-type")?.startsWith("text/event-stream"),
	);
	t.is(stream.response.headers.get("x-accel-buffering"), "no");
	t.is(stream.response.headers.get("cache-control"), "no-store, no-transform");
	t.regex(stream.payload.key, /^[0-9a-f-]{36}$/);
	// Half of Hocuspocus' `timeout`, which is below the configured 25 s.
	t.is(stream.payload.heartbeatInterval, 10_000);
	t.is(stream.payload.maxPayload, 10 * 1024 * 1024);
	stream.abort();
});

test("a POST without the session key gets 404 and does not keep the session alive", async (t) => {
	const { httpURL } = await setup(t, {}, { timeout: 500 });
	const stream = await openStream(httpURL);

	// Authenticated, so that the idle timeout applies to the session.
	const authenticated = await post(httpURL, stream.id, [
		stream.key,
		base64(authFrame("idle-document")),
	]);
	t.is(authenticated.status, 204);
	await stream.waitFor(() => stream.messages()[0]);

	const statuses = new Set<number>();
	const closing = stream.close(5000);
	const poke = (async () => {
		while (!stream.ended) {
			const response = await post(httpURL, stream.id, [
				"00000000-0000-0000-0000-000000000000",
			]);
			statuses.add(response.status);
			await response.body?.cancel();
			await sleep(100);
		}
	})();

	t.is((await closing).code, 4408);
	await poke;
	t.deepEqual([...statuses], [404]);
});

test("a second open for a live session id gets 409 and leaves the session working", async (t) => {
	const { httpURL } = await setup(t);
	const stream = await openStream(httpURL);

	const second = await fetch(sessionUrl(httpURL, stream.id));
	t.is(second.status, 409);
	await second.body?.cancel();

	const response = await post(httpURL, stream.id, [
		stream.key,
		base64(authFrame("live-document")),
	]);
	t.is(response.status, 204);
	t.truthy(await stream.waitFor(() => stream.messages()[0]));
	stream.abort();
});

test("at maxSessions a new session gets 503, and the next one is accepted once a session ended", async (t) => {
	const { httpURL } = await setup(t, { maxSessions: 1 });
	const first = await openStream(httpURL);

	const refused = await fetch(sessionUrl(httpURL, newSessionId()));
	t.is(refused.status, 503);
	await refused.body?.cancel();

	first.abort();
	await first.finished;

	await retryableAssertion(t, async (tt) => {
		const accepted = await fetch(sessionUrl(httpURL, newSessionId()));
		tt.is(accepted.status, 200);
		await accepted.body?.cancel();
	});
});

test("origins outside allowedOrigins are refused before a session is created", async (t) => {
	const origin = "https://app.example.com";
	const { httpURL } = await setup(t, {
		allowedOrigins: [origin],
		allowCredentials: true,
		maxSessions: 1,
	});
	const id = newSessionId();

	const refused = await fetch(sessionUrl(httpURL, id), {
		headers: { Origin: "https://evil.example.com" },
	});
	t.is(refused.status, 403);
	t.is(refused.headers.get("access-control-allow-origin"), null);

	// The same id and the only slot are still free.
	const stream = await openStream(httpURL, {
		id,
		headers: { Origin: origin },
	});
	t.is(stream.response.headers.get("access-control-allow-origin"), origin);
	t.is(stream.response.headers.get("access-control-allow-credentials"), "true");
	t.is(stream.response.headers.get("vary"), "Origin");
	stream.abort();
});

test("an invalid configuration is rejected", (t) => {
	t.throws(() => new HttpFallback({ allowedOrigins: [] }), {
		message: /^HttpFallback: allowedOrigins must be/,
	});
	t.throws(
		() => new HttpFallback({ allowedOrigins: ["https://app.example.com/app"] }),
		{ message: /^HttpFallback: allowedOrigins must be/ },
	);
	t.throws(() => new HttpFallback({ allowCredentials: true }), {
		message:
			"HttpFallback: allowCredentials requires an explicit allowedOrigins list",
	});
	t.throws(() => new HttpFallback({ maxPayload: 32 }), {
		message: "HttpFallback: maxPayload must be an integer of at least 64",
	});
	t.throws(() => new HttpFallback({ heartbeatInterval: 999 }), {
		message: "HttpFallback: heartbeatInterval must be an integer of at least 1000",
	});
	t.throws(() => new HttpFallback({ maxSessions: 0 }), {
		message: "HttpFallback: maxSessions must be an integer of at least 1",
	});
	t.notThrows(
		() =>
			new HttpFallback({
				allowedOrigins: ["https://app.example.com"],
				allowCredentials: true,
			}),
	);
});

test("a request before the extension is added to Hocuspocus throws", async (t) => {
	const extension = new HttpFallback();

	await t.throwsAsync(
		extension.fetch(new Request(sessionUrl("http://localhost", "a".repeat(16)))),
		{ message: "HttpFallback: add the extension to Hocuspocus' extensions first" },
	);
});

test("a body over maxPayload gets 413", async (t) => {
	const { httpURL } = await setup(t, { maxPayload: 100 });
	const stream = await openStream(httpURL);

	const response = await post(httpURL, stream.id, [
		stream.key,
		"A".repeat(200),
	]);

	t.is(response.status, 413);
	t.is(stream.payload.maxPayload, 100);
	stream.abort();
});

test("hooks see the open request's parameters and headers, without hp_sid", async (t) => {
	const seen: Array<{
		parameters: Record<string, string>;
		header: string | null;
		host: string | null;
	}> = [];
	const { hocuspocus, httpURL } = await setup(
		t,
		{},
		{
			async onConnect({ requestParameters, requestHeaders }) {
				seen.push({
					parameters: Object.fromEntries(requestParameters),
					header: requestHeaders.get("x-test"),
					host: requestHeaders.get("host"),
				});
			},
		},
	);

	// A provider: the parameters of its URL.
	const provider = newHocuspocusProvider(
		t,
		hocuspocus,
		{},
		{
			url: `${hocuspocus.server!.webSocketURL}/?room=a`,
			WebSocketPolyfill: createFallbackSocket({ transports: ["sse"] }),
		},
	);
	await retryableAssertion(t, (tt) => tt.true(provider.isSynced));

	// A raw client: a header too.
	const stream = await openStream(`${httpURL}/?room=b`, {
		headers: { "X-Test": "yes" },
	});
	await post(httpURL, stream.id, [
		stream.key,
		base64(authFrame("raw-document")),
	]);
	await retryableAssertion(t, (tt) => tt.is(seen.length, 2));
	stream.abort();

	t.deepEqual(seen[0].parameters, { room: "a" });
	t.is(seen[0].host, new URL(httpURL).host);
	t.deepEqual(seen[1].parameters, { room: "b" });
	t.is(seen[1].header, "yes");
});

test("onUpgrade hooks run for the request that opens a session, not for its POSTs", async (t) => {
	const upgrades: Array<{ method: string | undefined; head: number }> = [];
	const { httpURL } = await setup(
		t,
		{},
		{
			async onUpgrade({ request, head }) {
				upgrades.push({ method: request.method, head: head.length });
			},
		},
	);

	const stream = await openStream(httpURL);
	for (let ping = 0; ping < 3; ping += 1) {
		const response = await post(httpURL, stream.id, [stream.key]);
		t.is(response.status, 204);
	}

	t.deepEqual(upgrades, [{ method: "GET", head: 0 }]);
	stream.abort();
});

test("an onUpgrade hook that rejects answers 403 and leaves no session", async (t) => {
	const gate: { mode: "reject" | "destroy" | "open" } = { mode: "reject" };
	const { httpURL } = await setup(
		t,
		{ maxSessions: 1 },
		{
			async onUpgrade({ socket }) {
				if (gate.mode === "destroy") {
					socket.destroy();
				}
				if (gate.mode !== "open") {
					return Promise.reject();
				}
			},
		},
	);
	const id = newSessionId();

	const refused = await fetch(sessionUrl(httpURL, id));
	t.is(refused.status, 403);
	t.is(await refused.text(), "Forbidden");

	// A hook that answers by itself, here by dropping the connection, is left
	// alone.
	gate.mode = "destroy";
	await t.throwsAsync(fetch(sessionUrl(httpURL, id)));

	// Neither left a session behind: the only slot and the id are free.
	gate.mode = "open";
	const stream = await openStream(httpURL, { id });
	t.is(stream.response.status, 200);
	stream.abort();
});

test("a session that never authenticates is closed with 4408", async (t) => {
	const { httpURL } = await setup(t, {}, { timeout: 500 });
	const stream = await openStream(httpURL);

	const close = await stream.close(5000);
	await stream.finished;

	t.is(close.code, 4408);
	t.true(stream.ended);
});

test("a session whose client goes away disconnects", async (t) => {
	const disconnected = Promise.withResolvers<void>();
	const { httpURL } = await setup(
		t,
		{},
		{
			async onDisconnect() {
				disconnected.resolve();
			},
		},
	);
	const stream = await openStream(httpURL);
	await post(httpURL, stream.id, [
		stream.key,
		base64(authFrame("leaving-document")),
	]);
	await stream.waitFor(() => stream.messages()[0]);

	stream.abort();

	await disconnected.promise;
	t.pass();
});

test("destroy() closes sessions with 1001 and refuses new ones", async (t) => {
	const { extension, hocuspocus, httpURL } = await setup(t);
	const stream = await openStream(httpURL);

	await hocuspocus.server!.destroy();

	t.deepEqual(await stream.close(), { code: 1001, reason: "Going Away" });
	await stream.finished;

	const refused = await extension.fetch(
		new Request(sessionUrl(httpURL, newSessionId())),
	);
	t.is(refused.status, 503);
});
