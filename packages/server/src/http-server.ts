// Node native `node:http` REST + SSE gateway server bridging tenant/user requests to `session`, `postgres`, and `cluster`.

import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import {
	type DurableApprovalService,
	type LiveEventBus,
	MemoryLiveEventBus,
	type WorkerHost,
} from "../../cluster/src/index.ts";
import type { JsonObject, Message } from "../../ai/src/index.ts";
import {
	CommandPayloadConflictError,
	type CommandPayload,
	type PostgresCoordinationStore,
	QuotaExceededError,
} from "../../postgres/src/index.ts";
import {
	type BlobStore,
	newCommandId,
	newSessionId,
	type SessionIdentity,
	SessionNotFoundError,
	type SessionStorage,
} from "../../session/src/index.ts";

export interface AuthPrincipal {
	readonly tenantId: string;
	readonly userId: string;
	readonly actorId?: string;
}

export interface AgentHttpServerOptions {
	readonly sessionStorage: SessionStorage;
	readonly coordinationStore?: PostgresCoordinationStore;
	readonly approvalService?: DurableApprovalService;
	readonly workerHost?: WorkerHost;
	readonly eventBus?: LiveEventBus;
	readonly blobStore?: BlobStore;
	/** Extract verified `(tenantId, userId)` from incoming request headers or JWT. Defaults to `x-tenant-id` + `x-user-id`. */
	readonly authenticate?: (req: IncomingMessage) => AuthPrincipal | Promise<AuthPrincipal>;
	/** Optional fallback request handler (e.g., `packages/web` UI console) for non-API routes. */
	readonly webHandler?: (req: IncomingMessage, res: ServerResponse) => boolean | Promise<boolean>;
	readonly heartbeatIntervalMs?: number;
}

export interface RunningAgentHttpServer {
	readonly server: Server;
	listen(port: number, host?: string): Promise<{ readonly port: number; readonly host: string }>;
	close(): Promise<void>;
}

const MAX_JSON_BODY_BYTES = 2 * 1024 * 1024;

export class UnauthorizedError extends Error {
	constructor(message = "Missing or invalid tenant/user credentials") {
		super(message);
		this.name = "UnauthorizedError";
	}
}

function defaultAuthenticate(req: IncomingMessage): AuthPrincipal {
	const tenantHeader = req.headers["x-tenant-id"];
	const userHeader = req.headers["x-user-id"];
	const tenantId = typeof tenantHeader === "string" ? tenantHeader.trim() : "";
	const userId = typeof userHeader === "string" ? userHeader.trim() : "";
	if (!tenantId || !userId) {
		throw new UnauthorizedError("Headers x-tenant-id and x-user-id are required");
	}
	return { tenantId, userId, actorId: userId };
}

async function readJsonBody(req: IncomingMessage): Promise<Record<string, unknown>> {
	const chunks: Buffer[] = [];
	let totalBytes = 0;
	for await (const chunk of req) {
		const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
		totalBytes += buf.byteLength;
		if (totalBytes > MAX_JSON_BODY_BYTES) {
			throw new HttpStatusError(413, "Request body exceeds 2 MiB limit");
		}
		chunks.push(buf);
	}
	const raw = Buffer.concat(chunks).toString("utf8").trim();
	if (raw.length === 0) {
		return {};
	}
	try {
		const parsed: unknown = JSON.parse(raw);
		if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
			throw new HttpStatusError(400, "JSON request body must be an object");
		}
		return parsed as Record<string, unknown>;
	} catch (err) {
		if (err instanceof HttpStatusError) throw err;
		throw new HttpStatusError(400, "Invalid JSON request body");
	}
}

class HttpStatusError extends Error {
	readonly statusCode: number;
	constructor(statusCode: number, message: string) {
		super(message);
		this.statusCode = statusCode;
	}
}

function sendJson(res: ServerResponse, statusCode: number, body: unknown): void {
	const payload = JSON.stringify(body);
	res.writeHead(statusCode, {
		"Content-Type": "application/json; charset=utf-8",
		"Content-Length": String(Buffer.byteLength(payload, "utf8")),
		"Cache-Control": "no-store",
	});
	res.end(payload);
}

function sendError(res: ServerResponse, statusCode: number, error: string, code?: string): void {
	sendJson(res, statusCode, { error, ...(code ? { code } : {}) });
}

function buildUserMessages(body: Record<string, unknown>): readonly Message[] {
	if (Array.isArray(body.messages)) {
		return body.messages as readonly Message[];
	}
	if (typeof body.content === "string" && body.content.trim().length > 0) {
		return [{ role: "user", content: body.content, timestamp: Date.now() }];
	}
	throw new HttpStatusError(400, "Provide non-empty 'content' string or 'messages' array");
}

function requireCoordination(store: PostgresCoordinationStore | undefined): PostgresCoordinationStore {
	if (!store) {
		throw new HttpStatusError(501, "Command queueing requires coordinationStore to be configured");
	}
	return store;
}

/**
 * Create a dependency-free `node:http` REST + SSE API gateway over `SessionStorage`,
 * `PostgresCoordinationStore`, `DurableApprovalService`, and `WorkerHost`.
 */
export function createAgentHttpServer(options: AgentHttpServerOptions): RunningAgentHttpServer {
	const authenticate = options.authenticate ?? defaultAuthenticate;
	const eventBus = options.eventBus ?? new MemoryLiveEventBus();
	const ownsDefaultEventBus = !options.eventBus;
	const heartbeatIntervalMs = options.heartbeatIntervalMs ?? 15_000;

	const server = createServer(async (req, res) => {
		try {
			const method = (req.method ?? "GET").toUpperCase();
			const url = new URL(req.url ?? "/", `http://${req.headers.host ?? "localhost"}`);
			const path = url.pathname;

			if (method === "GET" && path === "/healthz") {
				sendJson(res, 200, {
					status: "ok",
					worker: options.workerHost?.stats ?? null,
				});
				return;
			}

			if (!path.startsWith("/v1/")) {
				if (options.webHandler) {
					const handled = await options.webHandler(req, res);
					if (handled) return;
				}
				sendError(res, 404, "Not found");
				return;
			}

			const principal = await authenticate(req);

			if (method === "POST" && path === "/v1/sessions") {
				const body = await readJsonBody(req);
				const sessionId =
					typeof body.sessionId === "string" && body.sessionId.trim().length > 0
						? body.sessionId.trim()
						: newSessionId();
				const identity: SessionIdentity = {
					tenantId: principal.tenantId,
					userId: principal.userId,
					sessionId,
				};
				const created = await options.sessionStorage.createSession({
					identity,
					systemPrompt: typeof body.systemPrompt === "string" ? body.systemPrompt : "You are a helpful assistant.",
					metadata:
						typeof body.metadata === "object" && body.metadata !== null && !Array.isArray(body.metadata)
							? (body.metadata as JsonObject)
							: undefined,
				});
				sendJson(res, 201, { session: created });
				return;
			}

			if (method === "GET" && path === "/v1/sessions") {
				const rawLimit = Number(url.searchParams.get("limit") ?? "50");
				const limit = Number.isFinite(rawLimit) && rawLimit > 0 ? Math.min(200, Math.floor(rawLimit)) : 50;
				const includeArchived = url.searchParams.get("includeArchived") === "true";
				const sessions = await options.sessionStorage.listSessions({
					tenantId: principal.tenantId,
					userId: principal.userId,
					limit,
					includeArchived,
				});
				sendJson(res, 200, { sessions });
				return;
			}

			const eventsMatch = /^\/v1\/sessions\/([^/]+)\/events$/.exec(path);
			if (method === "GET" && eventsMatch) {
				const sessionId = decodeURIComponent(eventsMatch[1]);
				const identity: SessionIdentity = { tenantId: principal.tenantId, userId: principal.userId, sessionId };
				const fromSeqParam = url.searchParams.get("fromSeq");
				const toSeqParam = url.searchParams.get("toSeq");
				const limitParam = url.searchParams.get("limit");
				const entries = await options.sessionStorage.readEvents(identity, {
					fromSeq: fromSeqParam !== null ? Number(fromSeqParam) : undefined,
					toSeq: toSeqParam !== null ? Number(toSeqParam) : undefined,
					limit: limitParam !== null ? Number(limitParam) : undefined,
				});
				sendJson(res, 200, { events: entries });
				return;
			}

			const commandsMatch = /^\/v1\/sessions\/([^/]+)\/commands$/.exec(path);
			if (method === "POST" && commandsMatch) {
				const store = requireCoordination(options.coordinationStore);
				const sessionId = decodeURIComponent(commandsMatch[1]);
				const identity: SessionIdentity = { tenantId: principal.tenantId, userId: principal.userId, sessionId };
				const body = await readJsonBody(req);
				const commandId =
					typeof body.commandId === "string" && body.commandId.trim().length > 0
						? body.commandId.trim()
						: newCommandId();
				const kind = typeof body.kind === "string" ? body.kind : "prompt";
				const messages = buildUserMessages(body);

				let payload: CommandPayload;
				if (kind === "prompt") {
					payload = {
						kind: "prompt",
						source: "user",
						messages,
					};
				} else if (kind === "steer") {
					payload = { kind: "steer", messages };
				} else if (kind === "follow_up") {
					payload = { kind: "follow_up", messages };
				} else {
					throw new HttpStatusError(400, `Unsupported command kind: ${kind}`);
				}

				const submitted = await store.submitCommand({
					identity,
					commandId,
					payload,
				});
				options.workerHost?.notifyWorkAvailable();
				sendJson(res, 202, submitted);
				return;
			}

			const streamMatch = /^\/v1\/sessions\/([^/]+)\/stream$/.exec(path);
			if (method === "GET" && streamMatch) {
				const sessionId = decodeURIComponent(streamMatch[1]);
				const identity: SessionIdentity = { tenantId: principal.tenantId, userId: principal.userId, sessionId };
				const session = await options.sessionStorage.getSession(identity);
				if (!session) {
					sendError(res, 404, "Session not found", "session_not_found");
					return;
				}

				res.writeHead(200, {
					"Content-Type": "text/event-stream; charset=utf-8",
					"Cache-Control": "no-cache, no-transform",
					Connection: "keep-alive",
					"X-Accel-Buffering": "no",
				});
				res.write(`: connected ${sessionId}\n\n`);

				const unsubscribe = eventBus.subscribe(identity, (liveEvent) => {
					res.write(`event: agent_event\ndata: ${JSON.stringify(liveEvent)}\n\n`);
				});

				const heartbeat = setInterval(() => {
					res.write(`: ping ${String(Date.now())}\n\n`);
				}, heartbeatIntervalMs);

				req.on("close", () => {
					clearInterval(heartbeat);
					unsubscribe();
				});
				return;
			}

			const cancelMatch = /^\/v1\/commands\/([^/]+)\/cancel$/.exec(path);
			if (method === "POST" && cancelMatch) {
				const store = requireCoordination(options.coordinationStore);
				const commandId = decodeURIComponent(cancelMatch[1]);
				const body = await readJsonBody(req);
				const reason = typeof body.reason === "string" ? body.reason : undefined;
				const cancelled = await store.requestCancelCommand(principal.tenantId, commandId, reason);
				sendJson(res, 200, { commandId, cancelled });
				return;
			}

			if (method === "GET" && path === "/v1/approvals") {
				if (!options.approvalService) {
					throw new HttpStatusError(501, "approvalService is not configured");
				}
				const approverId = url.searchParams.get("approverId")?.trim() || principal.userId;
				const approvals = await options.approvalService.listPending(principal.tenantId, approverId);
				sendJson(res, 200, { approvals });
				return;
			}

			const decideMatch = /^\/v1\/approvals\/([^/]+)\/decide$/.exec(path);
			if (method === "POST" && decideMatch) {
				if (!options.approvalService) {
					throw new HttpStatusError(501, "approvalService is not configured");
				}
				const approvalId = decodeURIComponent(decideMatch[1]);
				const body = await readJsonBody(req);
				const decision = body.decision;
				const reason = typeof body.reason === "string" ? body.reason : undefined;
				const decidedBy = principal.actorId ?? principal.userId;
				if (decision === "approved") {
					const out = await options.approvalService.approve({
						tenantId: principal.tenantId,
						approvalId,
						decidedBy,
						reason,
					});
					sendJson(res, 200, out);
					return;
				}
				if (decision === "rejected") {
					const out = await options.approvalService.reject({
						tenantId: principal.tenantId,
						approvalId,
						decidedBy,
						reason,
					});
					sendJson(res, 200, out);
					return;
				}
				throw new HttpStatusError(400, "decision must be 'approved' or 'rejected'");
			}

			sendError(res, 404, "Not found");
		} catch (err) {
			if (res.headersSent) {
				res.end();
				return;
			}
			if (err instanceof UnauthorizedError) {
				sendError(res, 401, err.message, "unauthorized");
			} else if (err instanceof HttpStatusError) {
				sendError(res, err.statusCode, err.message);
			} else if (err instanceof SessionNotFoundError) {
				sendError(res, 404, err.message, "session_not_found");
			} else if (err instanceof CommandPayloadConflictError) {
				sendError(res, 409, err.message, "command_payload_conflict");
			} else if (err instanceof QuotaExceededError) {
				sendError(res, 429, err.message, "quota_exceeded");
			} else {
				sendError(res, 500, err instanceof Error ? err.message : String(err), "internal_error");
			}
		}
	});

	return {
		server,
		listen(port: number, host = "127.0.0.1"): Promise<{ readonly port: number; readonly host: string }> {
			return new Promise((resolve, reject) => {
				server.once("error", reject);
				server.listen(port, host, () => {
					server.off("error", reject);
					const addr = server.address();
					const resolvedPort = typeof addr === "object" && addr !== null ? addr.port : port;
					resolve({ port: resolvedPort, host });
				});
			});
		},
		async close(): Promise<void> {
			if (ownsDefaultEventBus) {
				await eventBus.close();
			}
			await new Promise<void>((resolve, reject) => {
				server.close((err) => (err ? reject(err) : resolve()));
			});
		},
	};
}
