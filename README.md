# hocuspocus-http-fallback

> **Experimental.** Nothing here is published to npm yet, and the wire protocol may still change.

Some networks block WebSockets: corporate proxies, school filters, hotel Wi-Fi. This repository holds two opt-in packages that let a [Hocuspocus](https://github.com/ueberdosis/hocuspocus) provider keep working there, over server-sent events (SSE) down and `POST` up.

| Package | Where | What it does |
| --- | --- | --- |
| [`@jamescarr/hocuspocus-extension-http-fallback`](packages/extension) | Server | An extension that serves SSE sessions next to the WebSocket endpoint. |
| [`@jamescarr/hocuspocus-provider-http-fallback`](packages/provider) | Client | A socket for the provider's `WebSocketPolyfill` option. It tries WebSocket, then SSE. |

Neither package patches Hocuspocus. The extension hands every SSE session to `Hocuspocus.handleConnection`, so hooks, authentication, multiplexing and close codes behave as they do over WebSocket. The provider socket looks like a `WebSocket` to `HocuspocusProviderWebsocket`.

## Install

```sh
pnpm add @jamescarr/hocuspocus-extension-http-fallback   # server
pnpm add @jamescarr/hocuspocus-provider-http-fallback    # client
```

The server package needs `@hocuspocus/server` ^4.10.0, the client package `@hocuspocus/provider` ^4.10.0. Node.js 22 or later on the server.

## Server

Add the extension. It answers the requests that carry `hp_sid` in front of the other `onRequest` hooks.

```ts
import { Server } from "@hocuspocus/server";
import { HttpFallback } from "@jamescarr/hocuspocus-extension-http-fallback";

new Server({
  extensions: [new HttpFallback()],
}).listen();
```

Behind your own HTTP server (Express, Koa, `node:http`), route the requests for which `matches` is true to `handleNodeRequest`. The extension has to be in the `extensions` of the `Hocuspocus` instance, which is how it learns about it.

```ts
import { Hocuspocus } from "@hocuspocus/server";

const fallback = new HttpFallback();
const hocuspocus = new Hocuspocus({ extensions: [fallback] });

app.use((request, response, next) => {
  if (fallback.matches(request)) {
    void fallback.handleNodeRequest(request, response);
  } else {
    next();
  }
});
```

On runtimes without Node.js streams, `fallback.fetch(request: Request): Promise<Response>` does the same for web-standard requests.

### Server options

```ts
new HttpFallback({ maxSessions: 1000 });
```

| Option | Default | |
| --- | --- | --- |
| `allowedOrigins` | `"*"` | Browser origins that may use the fallback: `"*"` or a list such as `["https://app.example.com"]`. Requests from other origins get 403. |
| `allowCredentials` | `false` | Send `Access-Control-Allow-Credentials`, for providers on another origin with `withCredentials`. Needs a list in `allowedOrigins`. |
| `heartbeatInterval` | `25000` | Interval of the heartbeat comments on an event stream, in ms (integer, at least 1000). It is capped at half of Hocuspocus' `timeout`. |
| `maxPayload` | `10485760` | Largest POST body in bytes (integer, at least 64). Larger bodies get 413. The client learns it when the session opens. |
| `maxSessions` | `10000` | Sessions in memory, of all clients together. At the limit a new session gets 503. |

An invalid option throws from the constructor, for example `HttpFallback: allowCredentials requires an explicit allowedOrigins list`.

## Client

Pass the socket as `WebSocketPolyfill`:

```ts
import { HocuspocusProvider, HocuspocusProviderWebsocket } from "@hocuspocus/provider";
import { createFallbackSocket } from "@jamescarr/hocuspocus-provider-http-fallback";

const websocketProvider = new HocuspocusProviderWebsocket({
  url: "wss://example.com/collab",
  WebSocketPolyfill: createFallbackSocket(),
});

const provider = new HocuspocusProvider({ websocketProvider, name: "my-document" });
```

The socket tries the transports in order. It reports `open` once one works and forwards everything from then on. A WebSocket that fails, or that is still not open after `connectTimeout`, is followed by SSE.

The provider builds a new socket for every reconnect. The class that `createFallbackSocket` returns remembers across them which transport failed to open and skips it for 5 minutes, so a blocked WebSocket costs one `connectTimeout`, not one per reconnect.

To see which transport is in use: `provider.configuration.websocketProvider.webSocket.transport` is `"websocket"` or `"sse"`.

`HocuspocusProvider` can also create the socket from a `url`:

```ts
new HocuspocusProvider({ url, name, WebSocketPolyfill: createFallbackSocket() });
```

> `@hocuspocus/provider` 4.10.0 rejects `WebSocketPolyfill` next to `url` in its TypeScript types, although it works at runtime. The fix is [ueberdosis/hocuspocus#1258](https://github.com/ueberdosis/hocuspocus/pull/1258) and comes with the release after 4.10.0. Until then pass a `websocketProvider`, as above.

### Client options

```ts
createFallbackSocket({ transports: ["sse"], connectTimeout: 5000 });
```

| Option | Default | |
| --- | --- | --- |
| `transports` | `["websocket", "sse"]` | The transports to try, in order. `["sse"]` skips the WebSocket. |
| `connectTimeout` | `10000` | Time each transport gets to open, in ms. The SSE transport also gives a POST this long, plus the time to upload its body. |
| `withCredentials` | `false` | Send cookies with the SSE requests (`credentials: "include"`). The server then needs `allowCredentials`. |
| `WebSocket` | `globalThis.WebSocket` | The WebSocket class to use. |

Invalid options throw from `createFallbackSocket`.

## Wire protocol

Version 1 is deliberately small: SSE down, one `POST` at a time up, no acknowledgements, no resume. When the stream drops, the provider reconnects with a new session and Yjs resyncs.

The URL is the WebSocket URL with `http`/`https` for `ws`/`wss`. A request belongs to the fallback when its query has `hp_sid`.

**Open.** `GET <url>?hp_sid=<id>`. The client chooses `<id>`, which matches `/^[A-Za-z0-9_-]{16,64}$/`; it is in the URL so that a load balancer can route by it. The answer is `200` with `Content-Type: text/event-stream` and `X-Accel-Buffering: no`. The body, in order:

1. A padding comment, `:` plus 2048 spaces, which makes proxies that buffer small responses flush.
2. `event: hp-open` with `data: {"key":"<uuid>","heartbeatInterval":<ms>,"maxPayload":<bytes>}`.
3. Messages as `data: <base64>`, the regular Hocuspocus protocol.
4. A heartbeat comment `:` every `heartbeatInterval` (jittered by up to 20% shorter).
5. At a close by the server, `event: hp-close` with `data: {"code":<n>,"reason":"<text>"}`, then the end of the stream.

**Send.** `POST <url>?hp_sid=<id>`. The body is the key on the first line, then one base64 message per line. A body with only the key is a ping. `204` on success. The client keeps one POST in flight; messages sent meanwhile go into the next one.

**Liveness.** The client answers every heartbeat with a ping, unless a POST is in flight. Every POST with a valid key counts as activity for Hocuspocus' own `timeout`, which closes a silent session with 4408.

**End.** A session lives exactly as long as its event stream. A stream that ends without `hp-close` closes the client's socket with 1006, and so does a failed POST. The client's `close()` aborts the stream; there is no close request. In every case the provider reconnects with a new session.

**Errors.**

| Status | |
| --- | --- |
| `400` | Invalid session id, invalid message, or an incomplete request. |
| `403` | Origin not allowed, or an `onUpgrade` hook said no. |
| `404` | Unknown session or wrong key (the same answer for both). |
| `405` | Other methods (`Allow: GET, POST`). |
| `409` | An open for a session id that is live. |
| `413` | A body over `maxPayload`. |
| `503` | `maxSessions` reached, or the server is shutting down. |

## Deployment notes

- Sessions live in the memory of one server instance. With several instances, route by the `hp_sid` query parameter (or any sticky rule that includes the `GET` that opens a session).
- `onUpgrade` hooks run for the `GET` that opens a session, with that request and an empty `head`. They do not run for its POSTs. A hook that rejects answers 403, unless it answered the request itself.
- Hooks that receive the request (`onConnect`, `onAuthenticate`) see the URL and headers of the opening `GET`, without `hp_sid`.
- `onRequest` hooks registered after the extension, including the `onRequest` option of the server, do not see fallback requests.
- Event streams need a proxy that does not buffer responses. The server sends `X-Accel-Buffering: no` for nginx; other proxies need the equivalent setting.
- Every session holds one connection for its event stream. Browsers allow six connections per origin on HTTP/1.1, so the seventh tab of a user waits; terminate HTTP/2 at the edge.
- `maxSessions` is one limit for all clients, and an unauthenticated session holds its slot until Hocuspocus' `authenticationTimeout`. Limit per client at the proxy, or in an `onUpgrade` hook, which runs for every opening `GET` before the limits and the origin check of the extension.
- A POST has to arrive within the HTTP server's request timeout (Node.js: `requestTimeout`, 5 minutes by default).
- On shutdown (`Server.destroy()`, through the `onDestroy` hook) the extension closes every session with 1001, refuses new ones with 503, and waits up to 5 seconds for the close events to be written.

## Limits of version 1

- No long-polling: a proxy that buffers event streams is not handled.
- A WebSocket that opens counts as working, even if a proxy keeps it silent afterwards. It is not marked as failed when it drops, so the next reconnect tries it again.
- A failed WebSocket is skipped for 5 minutes. An SSE session never moves back to WebSocket while it lives; only a reconnect after those 5 minutes tries WebSocket again.
- Any failure to open marks the transport as failed for 5 minutes, also an answer of 503 from a server that is restarting.
- A client that reads slowly is cut off when it takes nothing for 30 seconds; until then its messages queue in server memory.
- Messages are base64 encoded, a third larger than over WebSocket.

## Development

```sh
pnpm install
pnpm lint
pnpm test
pnpm build
```

Tests start real Hocuspocus servers and providers. The packages use the toolchain of the Hocuspocus monorepo (rolldown, ava, biome), so moving them there later is a copy.

## License

MIT
