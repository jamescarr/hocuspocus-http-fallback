import { randomBytes } from "node:crypto";
import * as encoding from "lib0/encoding";

export interface StreamEvent {
	event: string | null;
	data: string | null;
}

export interface OpenPayload {
	key: string;
	heartbeatInterval: number;
	maxPayload: number;
}

export const newSessionId = () => randomBytes(16).toString("hex");

export const sessionUrl = (httpURL: string, id: string) => {
	const url = new URL(httpURL);
	url.searchParams.set("hp_sid", id);
	return url;
};

/** One POST of the protocol: the key, then one base64 message per line. */
export const post = (
	httpURL: string,
	id: string,
	lines: string[],
	init: RequestInit = {},
) =>
	fetch(sessionUrl(httpURL, id), {
		method: "POST",
		body: lines.join("\n"),
		...init,
	});

export const base64 = (bytes: Uint8Array) => Buffer.from(bytes).toString("base64");

/** The first message of a client for a document: its token. */
export const authFrame = (documentName: string, token = "token") => {
	const encoder = encoding.createEncoder();
	encoding.writeVarString(encoder, documentName);
	encoding.writeVarUint(encoder, 2); // MessageType.Auth
	encoding.writeVarUint(encoder, 0); // AuthMessageType.Token
	encoding.writeVarString(encoder, token);
	return encoding.toUint8Array(encoder);
};

/**
 * Open an event stream like a client does and collect its events: the
 * messages (`event: null`) and the named ones. Comments are not collected.
 * Resolves once `hp-open` arrived.
 */
export const openStream = async (
	httpURL: string,
	options: { id?: string; headers?: Record<string, string> } = {},
) => {
	const id = options.id ?? newSessionId();
	const controller = new AbortController();
	const response = await fetch(sessionUrl(httpURL, id), {
		headers: options.headers,
		signal: controller.signal,
	});
	if (response.status !== 200 || !response.body) {
		throw new Error(
			`Event stream refused (${response.status}): ${await response.text()}`,
		);
	}

	const events: StreamEvent[] = [];
	const waiters: Array<() => void> = [];
	let ended = false;
	let heartbeats = 0;

	const reader = response.body.getReader();
	const decoder = new TextDecoder();
	let buffer = "";
	const finished = (async () => {
		try {
			while (true) {
				const { done, value } = await reader.read();
				if (done) {
					return;
				}
				buffer += decoder.decode(value, { stream: true });
				let end = buffer.indexOf("\n\n");
				while (end !== -1) {
					const block = buffer.slice(0, end);
					buffer = buffer.slice(end + 2);
					end = buffer.indexOf("\n\n");

					let event: string | null = null;
					let data: string | null = null;
					for (const line of block.split("\n")) {
						if (line.startsWith("event: ")) {
							event = line.slice(7);
						} else if (line.startsWith("data: ")) {
							data = line.slice(6);
						}
					}
					if (event === null && data === null) {
						if (block === ":") {
							heartbeats += 1;
						}
					} else {
						events.push({ event, data });
					}
					for (const wake of waiters.splice(0)) {
						wake();
					}
				}
			}
		} catch {
			// Aborted.
		} finally {
			ended = true;
			for (const wake of waiters.splice(0)) {
				wake();
			}
		}
	})();

	const waitFor = async <T>(find: () => T | undefined, timeout = 5000) => {
		const deadline = Date.now() + timeout;
		while (true) {
			const found = find();
			if (found !== undefined) {
				return found;
			}
			if (ended || Date.now() > deadline) {
				throw new Error(
					`Event not seen (${ended ? "stream ended" : "timeout"}): ${JSON.stringify(events)}`,
				);
			}
			await new Promise<void>((resolve) => {
				waiters.push(resolve);
				setTimeout(resolve, 50);
			});
		}
	};

	const open = await waitFor(() => events.find((e) => e.event === "hp-open"));
	const payload = JSON.parse(open.data ?? "null") as OpenPayload;

	return {
		id,
		key: payload.key,
		payload,
		response,
		events,
		get heartbeats() {
			return heartbeats;
		},
		get ended() {
			return ended;
		},
		/** Resolves with the `hp-close` event, or fails when the stream ends first. */
		close: async (timeout?: number) => {
			const event = await waitFor(
				() => events.find((e) => e.event === "hp-close"),
				timeout,
			);
			return JSON.parse(event.data ?? "null") as {
				code: number;
				reason: string;
			};
		},
		/** The stream is over: `hp-close`, or the end of the body. */
		finished,
		/** The messages received so far, as base64. */
		messages: () => events.filter((e) => e.event === null),
		waitFor,
		abort: () => controller.abort(),
	};
};
