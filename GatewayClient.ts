// Bittensor Subnet Discord Gateway client (https://www.bittensor.com/docs/guides/subnet-discord-gateway).
// Reads the official Bittensor Discord server without a Discord account: a read-only token (sgwr_..., 30 days)
// from an off-chain sr25519 signature by a key with at least 0.1 TAO (or a registered hotkey), then one
// Server-Sent Events stream per public channel. Emits messageCreate / messageUpdate with Discord-shaped
// messages (ISO timestamps), like DiscordClient. The gateway has no typing events.
import fs from "node:fs";
import path from "node:path";
import { Keyring } from "@polkadot/keyring";
import { u8aToHex } from "@polkadot/util";
import { cryptoWaitReady } from "@polkadot/util-crypto";

const BASE = (process.env.GATEWAY_URL ?? "https://discord-gateway.bittensor.com").replace(/\/+$/, "");
/** Token cache next to .env (mode 600): a fresh read token revokes the previous one, so restarts reuse it. */
const TOKEN_FILE = path.join(process.cwd(), ".gateway-token.json");
/** Renew this long before the token expires. */
const RENEW_BEFORE_S = 2 * 86_400;
/** Read endpoints allow 60 requests a minute per token, and stream connects count: one request every 1.3 s at most. */
const REQUEST_GAP_MS = 1_300;
/** A stream with no data (the gateway sends a heartbeat every 25 s) for this long is reconnected. */
const IDLE_MS = 90_000;

type DiscordEvent = "messageCreate" | "messageUpdate" | "typingStart";
type Listener = (data: any) => void | Promise<void>;
type Channel = { channel_id: string; name: string; type?: number; visibility?: string; netuid?: number | null };

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** Unix seconds, milliseconds or an ISO string to ISO (null stays null). */
function iso(value: unknown): string | null {
	if (value == null || value === "") return null;
	if (typeof value === "number") return new Date(value < 1e12 ? value * 1000 : value).toISOString();
	const n = Number(value);
	if (Number.isFinite(n) && String(value).trim() !== "") return iso(n);
	const t = Date.parse(String(value));
	return Number.isFinite(t) ? new Date(t).toISOString() : null;
}

export function startGateway(options: { token?: string; seed?: string }) {
	const listeners = new Map<DiscordEvent, Listener[]>();
	const channels = new Map<string, Channel>();
	let token = options.token ?? "";
	let tokenExpires = options.token ? Infinity : 0;
	let tokenWork: Promise<string> | null = null;
	let lastRequest = 0;
	let gate: Promise<void> = Promise.resolve();

	function emit(event: DiscordEvent, data: any) {
		for (const listener of listeners.get(event) ?? []) {
			Promise.resolve(listener(data)).catch((error) => console.error(`gateway: ${event} handler failed:`, error));
		}
	}

	function on(event: DiscordEvent, listener: Listener) {
		listeners.set(event, [...(listeners.get(event) ?? []), listener]);
	}

	/** Spaces every authenticated request (stream connects included) REQUEST_GAP_MS apart. */
	function paced(): Promise<void> {
		gate = gate.then(async () => {
			const wait = lastRequest + REQUEST_GAP_MS - Date.now();
			if (wait > 0) await sleep(wait);
			lastRequest = Date.now();
		});
		return gate;
	}

	function loadCachedToken() {
		try {
			const saved = JSON.parse(fs.readFileSync(TOKEN_FILE, "utf8")) as { token?: string; expires_at?: number; address?: string };
			if (saved.token && saved.expires_at && saved.expires_at - RENEW_BEFORE_S > Date.now() / 1000) {
				token = saved.token;
				tokenExpires = saved.expires_at;
				console.error(`gateway: using saved read token (expires ${new Date(saved.expires_at * 1000).toISOString().slice(0, 10)})`);
			}
		} catch { /* none saved */ }
	}

	/** A new read token: challenge, sr25519 signature over the message, exchange. Saved to TOKEN_FILE. */
	async function issueToken(): Promise<string> {
		if (!options.seed) throw new Error("the gateway token was refused and there is no GATEWAY_SEED to get a new one");
		await cryptoWaitReady();
		const pair = new Keyring({ type: "sr25519", ss58Format: 42 }).addFromUri(options.seed.trim());
		const post = async (route: string, body: unknown) => {
			const response = await fetch(`${BASE}${route}`, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
			const data = (await response.json().catch(() => ({}))) as any;
			if (!response.ok) throw new Error(`${route} ${response.status} ${data.error ?? ""} ${data.detail ?? ""}`.trim());
			return data;
		};
		const challenge = await post("/v1/auth/read-challenge", { ss58_address: pair.address });
		const signature = u8aToHex(pair.sign(new TextEncoder().encode(String(challenge.message))));
		const issued = await post("/v1/auth/read-token", { challenge_id: challenge.challenge_id, signature });
		token = String(issued.token);
		tokenExpires = Number(issued.expires_at) || Date.now() / 1000 + 30 * 86_400;
		fs.writeFileSync(TOKEN_FILE, JSON.stringify({ token, expires_at: tokenExpires, address: pair.address }), { mode: 0o600 });
		console.error(`gateway: new read token for ${pair.address} (${issued.eligibility}), expires ${new Date(tokenExpires * 1000).toISOString().slice(0, 10)}`);
		return token;
	}

	/** The current token, renewed when it is near expiry or when `refused` is still the current one (a stream
	 *  refused an older token after a renewal just reconnects with the new one). One renewal at a time. */
	async function currentToken(refused?: string): Promise<string> {
		if (tokenWork) return tokenWork;
		if (refused !== undefined && refused !== token) return token;
		if (refused === undefined && token && tokenExpires - RENEW_BEFORE_S > Date.now() / 1000) return token;
		if (refused !== undefined && options.token && !options.seed) throw new Error("GATEWAY_TOKEN was refused (expired or revoked): put a new one in .env");
		tokenWork ??= issueToken().finally(() => { tokenWork = null; });
		return tokenWork;
	}

	/** GET a JSON endpoint, renewing the token once on 401 and waiting out 429s. */
	async function getJson(route: string): Promise<any> {
		for (let attempt = 0; ; attempt++) {
			await paced();
			const used = await currentToken();
			const response = await fetch(`${BASE}${route}`, { headers: { Authorization: `Bearer ${used}` } });
			if (response.status === 401 && attempt === 0) { await currentToken(used); continue; }
			if (response.status === 429 && attempt < 5) { await sleep(retryAfter(response) * 1000); continue; }
			const data = (await response.json().catch(() => ({}))) as any;
			if (!response.ok) throw new Error(`${route} ${response.status} ${data.error ?? ""} ${data.detail ?? ""}`.trim());
			return data;
		}
	}

	function retryAfter(response: Response): number {
		return Math.min(120, Math.max(1, Number(response.headers.get("retry-after")) || 60));
	}

	async function channelName(channelId: string | undefined): Promise<string> {
		if (!channelId) return "unknown-channel";
		const known = channels.get(channelId);
		if (known) return known.name;
		try {
			const data = await getJson(`/v1/channels/${encodeURIComponent(channelId)}`);
			const channel = (data.channel ?? data) as Channel;
			if (channel?.name) { channels.set(channelId, channel); return channel.name; }
		} catch { /* unknown: show the id */ }
		return channelId;
	}

	/** The gateway's message to the Discord shape index.ts reads. Threads keep their parent channel's id. */
	function toDiscord(m: any) {
		return {
			id: String(m.id),
			channel_id: String(m.channel_id ?? ""),
			thread_id: m.thread_id ?? null,
			author: m.author ? { id: String(m.author.id ?? ""), username: m.author.username, bot: !!m.author.bot } : undefined,
			content: m.content,
			timestamp: iso(m.timestamp),
			edited_timestamp: iso(m.edited_timestamp),
		};
	}

	function dispatch(event: string, raw: string) {
		let data: any;
		try { data = JSON.parse(raw); } catch { return; }
		const type = event || data.type || data.event || data.event_type;
		const message = data.message ?? data.data ?? data;
		if (type === "message_create") emit("messageCreate", toDiscord(message));
		else if (type === "message_update") emit("messageUpdate", toDiscord(message));
	}

	/** One channel's live stream, forever: reconnects with Last-Event-ID (the gateway replays up to 200 missed events). */
	async function stream(channel: Channel) {
		let lastEventId = "";
		let backoff = 5_000;
		for (;;) {
			const abort = new AbortController();
			let idle: NodeJS.Timeout | undefined;
			const touch = () => { clearTimeout(idle); idle = setTimeout(() => abort.abort(), IDLE_MS); };
			try {
				await paced();
				const used = await currentToken();
				const headers: Record<string, string> = { Authorization: `Bearer ${used}`, Accept: "text/event-stream" };
				if (lastEventId) headers["Last-Event-ID"] = lastEventId;
				touch();
				const response = await fetch(`${BASE}/v1/channels/${encodeURIComponent(channel.channel_id)}/events?mentions_only=0`, { headers, signal: abort.signal });
				if (response.status === 401) { await currentToken(used); await sleep(backoff); continue; }
				if (response.status === 403 || response.status === 404) { console.error(`gateway: #${channel.name}: ${response.status}, not streamed`); return; }
				if (response.status === 429) { await sleep(retryAfter(response) * 1000); continue; }
				if (!response.ok || !response.body) throw new Error(`HTTP ${response.status}`);
				backoff = 5_000;
				const decoder = new TextDecoder();
				let buffer = "";
				let event = "";
				let data: string[] = [];
				for await (const chunk of response.body as unknown as AsyncIterable<Uint8Array>) {
					touch();
					buffer += decoder.decode(chunk, { stream: true });
					let newline: number;
					while ((newline = buffer.indexOf("\n")) >= 0) {
						const line = buffer.slice(0, newline).replace(/\r$/, "");
						buffer = buffer.slice(newline + 1);
						if (line === "") {
							if (data.length) dispatch(event, data.join("\n"));
							event = "";
							data = [];
						} else if (line.startsWith(":")) {
							// heartbeat
						} else {
							const colon = line.indexOf(":");
							const field = colon < 0 ? line : line.slice(0, colon);
							const value = colon < 0 ? "" : line.slice(colon + 1).replace(/^ /, "");
							if (field === "event") event = value;
							else if (field === "data") data.push(value);
							else if (field === "id") lastEventId = value;
						}
					}
				}
				throw new Error("stream ended");
			} catch (error) {
				if (!abort.signal.aborted) console.error(`gateway: #${channel.name}: ${error instanceof Error ? error.message : String(error)}; reconnecting in ${backoff / 1000}s`);
				await sleep(backoff);
				backoff = Math.min(backoff * 2, 300_000);
			} finally {
				clearTimeout(idle);
				abort.abort();
			}
		}
	}

	async function connect() {
		setInterval(() => {}, 3_600_000); // stay up (pm2 would restart a process that runs out of work)
		await cryptoWaitReady();
		if (!options.token) loadCachedToken();
		for (;;) {
			try {
				const health = (await (await fetch(`${BASE}/health`)).json()) as any;
				console.error(`gateway: ${health.status}, discord ${health.discord_connected ? "connected" : "DISCONNECTED"}, ${health.resolved_channels} channels resolved`);
				const data = await getJson("/v1/channels");
				const list = ((Array.isArray(data) ? data : data.channels) ?? []) as Channel[];
				// The list holds what this token may read (visibility "pleb" / "everyone"); a channel that still refuses (403) is dropped by its stream.
				const readable = list.filter((c) => c?.channel_id && c.visibility !== "private" && (c.type == null || c.type === 0 || c.type === 5));
				for (const c of list) if (c?.channel_id) channels.set(c.channel_id, c);
				if (!readable.length) throw new Error(`no readable channels in a list of ${list.length}`);
				console.error(`gateway: streaming ${readable.length} channels (connects spaced ${REQUEST_GAP_MS / 1000}s apart)`);
				for (const c of readable) void stream(c);
				return;
			} catch (error) {
				console.error(`gateway: start failed: ${error instanceof Error ? error.message : String(error)}; retrying in 60s`);
				await sleep(60_000);
			}
		}
	}

	return { on, channelName, connect };
}
