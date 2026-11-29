// Live streaming event bus contracts and Memory / PostgreSQL LISTEN-NOTIFY implementations.

import type { AgentEvent } from "../../agent/src/index.ts";
import type { PgPoolLike } from "../../postgres/src/index.ts";
import type { SessionIdentity } from "../../session/src/index.ts";

export interface LiveSessionEvent {
	readonly tenantId: string;
	readonly userId: string;
	readonly sessionId: string;
	readonly runId: string;
	readonly event: AgentEvent;
	readonly timestamp: number;
}

export type LiveEventListener = (event: LiveSessionEvent) => void;

/** Cross-worker live event pub/sub contract used to bridge `DurableExecutor` to HTTP SSE / WebSocket streams. */
export interface LiveEventBus {
	publish(event: LiveSessionEvent): Promise<void>;
	subscribe(identity: SessionIdentity, listener: LiveEventListener): () => void;
	close(): Promise<void>;
}

function subscriptionKey(identity: SessionIdentity): string {
	return `${identity.tenantId}\0${identity.userId}\0${identity.sessionId}`;
}

/** Zero-dependency single-process in-memory `LiveEventBus`. */
export class MemoryLiveEventBus implements LiveEventBus {
	private readonly listeners = new Map<string, Set<LiveEventListener>>();

	async publish(event: LiveSessionEvent): Promise<void> {
		const key = subscriptionKey(event);
		const set = this.listeners.get(key);
		if (!set) return;
		for (const listener of set) {
			try {
				listener(event);
			} catch {
				// Listener failures never interrupt execution.
			}
		}
	}

	subscribe(identity: SessionIdentity, listener: LiveEventListener): () => void {
		const key = subscriptionKey(identity);
		let set = this.listeners.get(key);
		if (!set) {
			set = new Set();
			this.listeners.set(key, set);
		}
		set.add(listener);
		return () => {
			set?.delete(listener);
			if (set && set.size === 0) {
				this.listeners.delete(key);
			}
		};
	}

	async close(): Promise<void> {
		this.listeners.clear();
	}
}

export interface PostgresListenClient {
	query(sql: string, values?: unknown[]): Promise<unknown>;
	on(event: "notification", listener: (msg: { readonly channel: string; readonly payload?: string }) => void): void;
	end(): Promise<void>;
}

const LIVE_CHANNEL = "agent_live_events";
const WAKE_CHANNEL = "agent_work_wakeup";
const MAX_PG_NOTIFY_BYTES = 7_500;

/**
 * Multi-Pod live event bus powered by PostgreSQL `LISTEN / NOTIFY` (zero external Redis required).
 * Also carries cluster work wakeup notifications so API pods wake `WorkerHost` immediately.
 */
export class PostgresListenNotifyEventBus implements LiveEventBus {
	private readonly pool: PgPoolLike;
	private readonly listenerClient: PostgresListenClient;
	private readonly onWorkWakeup?: () => void;
	private readonly localBus = new MemoryLiveEventBus();
	private started = false;

	constructor(options: {
		readonly pool: PgPoolLike;
		readonly listenerClient: PostgresListenClient;
		readonly onWorkWakeup?: () => void;
	}) {
		this.pool = options.pool;
		this.listenerClient = options.listenerClient;
		this.onWorkWakeup = options.onWorkWakeup;
	}

	/** Start listening on PostgreSQL notification channels. */
	async start(): Promise<void> {
		if (this.started) return;
		this.started = true;
		this.listenerClient.on("notification", (msg) => {
			if (msg.channel === WAKE_CHANNEL) {
				this.onWorkWakeup?.();
				return;
			}
			if (msg.channel === LIVE_CHANNEL && msg.payload) {
				try {
					const parsed = JSON.parse(msg.payload) as LiveSessionEvent;
					void this.localBus.publish(parsed);
				} catch {
					// Ignore malformed notifications.
				}
			}
		});
		await this.listenerClient.query(`LISTEN ${LIVE_CHANNEL}`);
		await this.listenerClient.query(`LISTEN ${WAKE_CHANNEL}`);
	}

	/** Notify workers across all pods that queued work is available. */
	async notifyWorkWakeup(): Promise<void> {
		await this.pool.query(`SELECT pg_notify($1, '1')`, [WAKE_CHANNEL]);
	}

	async publish(event: LiveSessionEvent): Promise<void> {
		let serialized = JSON.stringify(event);
		if (Buffer.byteLength(serialized, "utf8") > MAX_PG_NOTIFY_BYTES) {
			// Fall back to lightweight summary notification to stay well below PG's 8000-byte NOTIFY limit.
			const slimEvent: LiveSessionEvent = {
				tenantId: event.tenantId,
				userId: event.userId,
				sessionId: event.sessionId,
				runId: event.runId,
				timestamp: event.timestamp,
				event:
					event.event.type === "message_update"
						? {
								type: "message_update",
								message: { role: "assistant" } as never,
								assistantMessageEvent: { type: "text_delta", contentIndex: 0, delta: "", partial: {} as never },
							}
						: ({ type: event.event.type } as AgentEvent),
			};
			serialized = JSON.stringify(slimEvent);
		}
		await this.pool.query(`SELECT pg_notify($1, $2)`, [LIVE_CHANNEL, serialized]);
	}

	subscribe(identity: SessionIdentity, listener: LiveEventListener): () => void {
		return this.localBus.subscribe(identity, listener);
	}

	async close(): Promise<void> {
		await this.localBus.close();
		if (this.started) {
			this.started = false;
			await this.listenerClient.end();
		}
	}
}
