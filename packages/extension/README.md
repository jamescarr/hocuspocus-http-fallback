# @jamescarr/hocuspocus-extension-http-fallback

> Experimental.

Server extension: an SSE fallback for Hocuspocus when WebSockets are blocked.

```ts
import { Server } from "@hocuspocus/server";
import { HttpFallback } from "@jamescarr/hocuspocus-extension-http-fallback";

new Server({ extensions: [new HttpFallback()] }).listen();
```

Options, the wire protocol and deployment notes are in the [README of the repository](https://github.com/jamescarr/hocuspocus-http-fallback#readme).

MIT
