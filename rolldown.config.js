import { builtinModules } from "node:module";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { defineConfig } from "rolldown";
import { dts } from "rolldown-plugin-dts";

const nodeBuiltins = new Set(builtinModules);

function nodeProtocolPlugin() {
	return {
		name: "node-protocol",
		resolveId(source) {
			if (nodeBuiltins.has(source)) {
				return { id: `node:${source}`, external: true };
			}
		},
	};
}

const __dirname = path.dirname(fileURLToPath(import.meta.url));

function getWorkspacePackages() {
	return fs
		.globSync("packages/*/package.json", { cwd: __dirname })
		.map((pkgPath) => {
			const fullPath = path.join(__dirname, pkgPath);
			return {
				location: path.dirname(fullPath),
				package: JSON.parse(fs.readFileSync(fullPath, "utf-8")),
			};
		});
}

function getExternalDependencies(pkgJson) {
	return [
		...Object.keys(pkgJson.dependencies || {}),
		...Object.keys(pkgJson.peerDependencies || {}),
		...Object.keys(pkgJson.devDependencies || {}),
	];
}

// Match a package name or any of its sub-paths (e.g. `lib0` and `lib0/buffer`).
function isExternal(id, packages) {
	return packages.some((pkg) => id === pkg || id.startsWith(`${pkg}/`));
}

const configs = getWorkspacePackages().flatMap(({ location, package: pkg }) => {
	const input = path.join(location, "src/index.ts");
	const external = getExternalDependencies(pkg);
	const isExternalId = (id) => id.startsWith("node:") || isExternal(id, external);

	const esmConfig = defineConfig({
		input,
		external: isExternalId,
		plugins: [nodeProtocolPlugin()],
		output: {
			file: path.join(location, "dist/index.esm.js"),
			format: "esm",
			sourcemap: true,
		},
	});

	const cjsConfig = defineConfig({
		input,
		external: isExternalId,
		plugins: [nodeProtocolPlugin()],
		output: {
			file: path.join(location, "dist/index.cjs"),
			format: "cjs",
			sourcemap: true,
			exports: "auto",
		},
	});

	const dtsConfig = defineConfig({
		input,
		external: isExternalId,
		plugins: [nodeProtocolPlugin(), dts({ emitDtsOnly: true })],
		output: {
			dir: path.join(location, "dist"),
			format: "esm",
		},
	});

	return [esmConfig, cjsConfig, dtsConfig];
});

export default configs;
