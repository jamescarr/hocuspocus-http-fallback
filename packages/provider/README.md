# @jamescarr/hocuspocus-provider-http-fallback

> Experimental.

Provider socket: tries WebSocket, then SSE, for the `WebSocketPolyfill` option of the Hocuspocus provider.

```ts
import { HocuspocusProviderWebsocket } from "@hocuspocus/provider";
import { createFallbackSocket } from "@jamescarr/hocuspocus-provider-http-fallback";

new HocuspocusProviderWebsocket({
  url: "wss://example.com/collab",
  WebSocketPolyfill: createFallbackSocket(),
});
```

Options, the wire protocol and deployment notes are in the [README of the repository](https://github.com/jamescarr/hocuspocus-http-fallback#readme).

MIT
