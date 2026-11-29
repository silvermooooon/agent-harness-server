// Dynamic architectural dependency DAG verifier reading `packages/*/module.json` manifests.
// Works uniformly in the R&D monorepo, in split delivery repos, and in scaffolded user projects.

import { existsSync, readdirSync, readFileSync, statSync } from "node:fs";
import { builtinModules } from "node:module";
import { dirname, join, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const ROOT_DIR = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const PACKAGES_DIR = join(ROOT_DIR, "packages");
const BUILTIN_SET = new Set(builtinModules);

function walkTsFiles(dir, out = []) {
	if (!existsSync(dir)) return out;
	for (const entry of readdirSync(dir)) {
		const full = join(dir, entry);
		const st = statSync(full);
		if (st.isDirectory()) {
			walkTsFiles(full, out);
		} else if (entry.endsWith(".ts")) {
			out.push(full);
		}
	}
	return out;
}

function isNodeBuiltin(spec) {
	if (spec.startsWith("node:")) {
		const withoutPrefix = spec.slice("node:".length);
		return BUILTIN_SET.has(withoutPrefix) || BUILTIN_SET.has(withoutPrefix.split("/")[0]);
	}
	return BUILTIN_SET.has(spec) || BUILTIN_SET.has(spec.split("/")[0]);
}

function isAllowedExternal(spec, manifest) {
	const allowedKeys = [
		...Object.keys(manifest.externalDeps ?? {}),
		...Object.keys(manifest.devDeps ?? {}),
	];
	for (const key of allowedKeys) {
		if (spec === key || spec.startsWith(`${key}/`)) {
			return true;
		}
	}
	for (const scheme of manifest.allowedBuiltinSchemes ?? []) {
		if (spec.startsWith(scheme)) {
			return true;
		}
	}
	return false;
}

const REGEX_PREFIX_KEYWORDS = new Set([
	"return",
	"case",
	"throw",
	"typeof",
	"void",
	"delete",
	"in",
	"instanceof",
	"new",
	"yield",
	"await",
	"else",
	"do",
]);

/**
 * Strip comments and template literal bodies (preserving `${...}` expressions and line breaks)
 * so prompt strings or code-generator templates cannot trigger false import/require matches.
 */
function stripCommentsAndTemplates(source) {
	const out = [];
	const stack = []; // stack of { type: "brace" | "templateExpr", braceDepth?: number }
	let inTemplate = false;
	let canStartRegex = true;
	let i = 0;

	while (i < source.length) {
		if (inTemplate) {
			const ch = source[i];
			if (ch === "\\") {
				i += 2;
				continue;
			}
			if (ch === "`") {
				out.push("`");
				inTemplate = false;
				canStartRegex = false;
				i += 1;
				continue;
			}
			if (ch === "$" && source[i + 1] === "{") {
				out.push("${");
				stack.push({ type: "templateExpr", braceDepth: 1 });
				inTemplate = false;
				canStartRegex = true;
				i += 2;
				continue;
			}
			out.push(ch === "\n" ? "\n" : " ");
			i += 1;
			continue;
		}

		const ch = source[i];
		const next = source[i + 1];

		// Line comment
		if (ch === "/" && next === "/") {
			while (i < source.length && source[i] !== "\n") {
				i += 1;
			}
			continue;
		}

		// Block comment
		if (ch === "/" && next === "*") {
			out.push("  ");
			i += 2;
			while (i < source.length && !(source[i] === "*" && source[i + 1] === "/")) {
				out.push(source[i] === "\n" ? "\n" : " ");
				i += 1;
			}
			if (i < source.length) {
				out.push("  ");
				i += 2;
			}
			continue;
		}

		// Regex literal (only when lexer expects an expression prefix)
		if (ch === "/" && canStartRegex) {
			let j = i + 1;
			let inCharClass = false;
			let closed = false;
			while (j < source.length && source[j] !== "\n") {
				const rc = source[j];
				if (rc === "\\") {
					j += 2;
					continue;
				}
				if (rc === "[") {
					inCharClass = true;
				} else if (rc === "]" && inCharClass) {
					inCharClass = false;
				} else if (rc === "/" && !inCharClass) {
					closed = true;
					j += 1;
					break;
				}
				j += 1;
			}
			if (closed) {
				while (j < source.length && /[a-z]/i.test(source[j])) {
					j += 1;
				}
				out.push(" ");
				i = j;
				canStartRegex = false;
				continue;
			}
		}

		// Single/double quoted string literals (kept intact on single line so import specifiers match)
		if (ch === '"' || ch === "'") {
			const quote = ch;
			out.push(ch);
			i += 1;
			while (i < source.length) {
				const sc = source[i];
				if (sc === "\\") {
					out.push(sc, source[i + 1] ?? "");
					i += 2;
					continue;
				}
				out.push(sc);
				i += 1;
				if (sc === quote || sc === "\n") {
					break;
				}
			}
			canStartRegex = false;
			continue;
		}

		// Template literal start
		if (ch === "`") {
			out.push("`");
			inTemplate = true;
			i += 1;
			continue;
		}

		// Track `{` and `}` inside `${...}` interpolations
		const top = stack[stack.length - 1];
		if (top && top.type === "templateExpr") {
			if (ch === "{") {
				top.braceDepth += 1;
			} else if (ch === "}") {
				top.braceDepth -= 1;
				if (top.braceDepth === 0) {
					stack.pop();
					out.push("}");
					inTemplate = true;
					i += 1;
					continue;
				}
			}
		}

		// Identifiers & numbers update regex-start expectation
		if (/[A-Za-z_$]/.test(ch)) {
			let j = i + 1;
			while (j < source.length && /[A-Za-z0-9_$]/.test(source[j])) {
				j += 1;
			}
			const word = source.slice(i, j);
			out.push(word);
			i = j;
			canStartRegex = REGEX_PREFIX_KEYWORDS.has(word);
			continue;
		}

		if (/[0-9]/.test(ch)) {
			let j = i + 1;
			while (j < source.length && /[0-9A-Za-z_.]/.test(source[j])) {
				j += 1;
			}
			out.push(source.slice(i, j));
			i = j;
			canStartRegex = false;
			continue;
		}

		out.push(ch);
		if (!/\s/.test(ch)) {
			canStartRegex = ch !== ")" && ch !== "]";
		}
		i += 1;
	}

	return out.join("");
}

const IMPORT_RE =
	/^[ \t]*(?:import|export)\s+(?:type\s+)?(?:(?:\*\s+as\s+[A-Za-z0-9_$]+|\{[^}]*\}|[A-Za-z0-9_$]+(?:\s*,\s*(?:\{[^}]*\}|\*\s+as\s+[A-Za-z0-9_$]+))?)\s+from\s+)?["']([^"'\n]+)["']/gm;
const DYNAMIC_IMPORT_RE = /\bimport\s*\(/g;

const manifests = new Map();
const violations = [];

for (const pkgName of readdirSync(PACKAGES_DIR)) {
	const pkgPath = join(PACKAGES_DIR, pkgName);
	if (!statSync(pkgPath).isDirectory()) continue;

	const manifestPath = join(pkgPath, "module.json");
	if (!existsSync(manifestPath)) {
		violations.push(`Missing packages/${pkgName}/module.json manifest.`);
		continue;
	}
	const manifest = JSON.parse(readFileSync(manifestPath, "utf8"));
	manifests.set(pkgName, manifest);
}

for (const [pkgName, manifest] of manifests) {
	const allowedInternal = new Set(manifest.internalDeps ?? []);
	for (const dep of allowedInternal) {
		const target = manifests.get(dep);
		if (!target) {
			violations.push(`packages/${pkgName}/module.json declares missing internalDep "${dep}".`);
			continue;
		}
		if (target.layer > manifest.layer) {
			violations.push(
				`packages/${pkgName} (layer ${String(manifest.layer)}) cannot depend on higher-layer package "${dep}" (layer ${String(target.layer)}).`,
			);
		}
	}

	const srcFiles = walkTsFiles(join(PACKAGES_DIR, pkgName, "src"));
	for (const file of srcFiles) {
		const relFile = relative(ROOT_DIR, file);
		const source = readFileSync(file, "utf8");
		const stripped = stripCommentsAndTemplates(source);

		if (!manifest.allowDynamicImports && DYNAMIC_IMPORT_RE.test(stripped)) {
			violations.push(`${relFile}: inline/dynamic import() is forbidden by module.json (allowDynamicImports=false).`);
		}

		for (const match of stripped.matchAll(IMPORT_RE)) {
			const spec = match[1];
			if (spec.startsWith(".")) {
				const targetAbs = resolve(dirname(file), spec);
				const relToPackages = relative(PACKAGES_DIR, targetAbs);
				const targetPkg = relToPackages.split("/")[0];
				if (targetPkg && targetPkg !== pkgName && manifests.has(targetPkg) && !allowedInternal.has(targetPkg)) {
					violations.push(
						`${relFile}: undeclared cross-package import from "${pkgName}" -> "${targetPkg}" (${spec})`,
					);
				}
			} else if (isNodeBuiltin(spec)) {
				if (!manifest.allowNodeBuiltins) {
					violations.push(`${relFile}: Node built-in "${spec}" is forbidden in package "${pkgName}"`);
				}
			} else if (!isAllowedExternal(spec, manifest)) {
				violations.push(
					`${relFile}: unauthorized external dependency "${spec}" in package "${pkgName}" (not in module.json)`,
				);
			}
		}
	}
}

if (violations.length > 0) {
	console.error("Module Layering Violations Detected:");
	for (const v of violations) {
		console.error(`  - ${v}`);
	}
	process.exit(1);
}

console.log(`Layering check passed across ${String(manifests.size)} packages (0 violations).`);
