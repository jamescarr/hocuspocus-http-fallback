import test from "ava";
import * as extension from "../packages/extension/src/protocol.ts";
import * as provider from "../packages/provider/src/protocol.ts";

test("the two packages speak the same protocol", (t) => {
	t.deepEqual({ ...extension }, { ...provider });
	// Not an empty comparison.
	t.deepEqual(Object.keys(extension).sort(), [
		"CLOSE_EVENT",
		"OPEN_EVENT",
		"SESSION_PARAMETER",
	]);
});
