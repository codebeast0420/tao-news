import { WebSocket } from "ws";

const GATEWAY = "wss://gateway.discord.gg/?v=10&encoding=json";

type DiscordEvent = "messageCreate" | "messageUpdate" | "typingStart";
type Listener = (data: any) => void;

export function startDiscord(token: string) {
	const listeners: Record<DiscordEvent, Listener[]> = {
		messageCreate: [],
		messageUpdate: [],
		typingStart: [],
	};
	const guildChannels = new Map<string, Set<string>>();
	const channelNames = new Map<string, string>();
	const channelNameRequests = new Map<string, Promise<string>>();

	let socket: WebSocket | undefined;
	let heartbeatTimer: ReturnType<typeof setInterval> | undefined;
	let generation = 0;
	let seq: number | null = null;
	let sessionId: string | null = null;
	let ack = false;

	function emit(event: DiscordEvent, data: any) {
		for (const listener of listeners[event]) listener(data);
	}

	function on(event: DiscordEvent, listener: Listener) {
		listeners[event].push(listener);
	}

	let lastSent = "";
	function send(payload: unknown) {
		if (socket?.readyState === WebSocket.OPEN) {
			const text = JSON.stringify(payload);
			lastSent = `op ${(payload as { op?: number }).op} · ${text.length} bytes`;
			socket.send(text);
		}
	}

	function identify() {
		send({
			op: 2,
			d: {
				token,
				properties: {
					os: "linux",
					browser: "chrome",
					device: "chrome",
				},
			},
		});
	}

	function resume() {
		send({
			op: 6,
			d: {
				token,
				session_id: sessionId,
				seq,
			},
		});
	}

	// Discord rejects a gateway message over 4096 bytes (close 4002) and allows 120 sends a minute, so the
	// channel subscriptions go out in pieces of at most MAX_SUBSCRIBE_BYTES, at most one every SEND_GAP_MS.
	const MAX_SUBSCRIBE_BYTES = 3500;
	const SEND_GAP_MS = 600;
	const queue: unknown[] = [];
	let queueTimer: ReturnType<typeof setTimeout> | undefined;
	const pendingGuilds = new Set<string>();
	let subscribeTimer: ReturnType<typeof setTimeout> | undefined;

	function drain() {
		queueTimer = undefined;
		if (socket?.readyState !== WebSocket.OPEN) { queue.length = 0; return; }
		const next = queue.shift();
		if (next === undefined) return;
		send(next);
		queueTimer = setTimeout(drain, SEND_GAP_MS);
	}

	function enqueue(payload: unknown) {
		queue.push(payload);
		if (!queueTimer) drain();
	}

	// Typing events need an op 14 subscription with typing: true, and one per guild turns typing on for the whole
	// guild for the session (a resume keeps it). The first, small one for a guild is accepted; the later ones that
	// listed more and more channels were rejected with close 4002. So each guild gets one, with one channel, once
	// per session (typingGuilds). A guild whose subscription is rejected is not retried; after 2 rejections in a
	// session subscriptions stop until the next session.
	// Off since 2026-12-20: from Dec 19 Discord revoked every user token seconds after this op 14 subscription
	// (4003 then 4004, four tokens from two accounts), so no op 14 is sent and typing alerts stop; messages still arrive.
	const TYPING_SUBSCRIPTIONS = false;
	let subscriptionsOff = false;
	const typingGuilds = new Set<string>();
	let rejected = 0;

	function subscribeGuild(guildId: string | undefined, channelId: string | undefined) {
		if (!TYPING_SUBSCRIPTIONS || !guildId || subscriptionsOff || typingGuilds.has(guildId)) return;
		typingGuilds.add(guildId);
		enqueue(subscribePayload(guildId, channelId ? [channelId] : []));
		console.error(`discord: typing subscription sent for guild ${guildId}`);
	}
	function subscribePayload(guildId: string, channelIds: string[]) {
		const channels: Record<string, number[][]> = {};
		for (const channelId of channelIds) channels[channelId] = [[0, 99]];
		return { op: 14, d: { guild_id: guildId, typing: true, activities: false, threads: true, channels } };
	}

	function sendSubscriptions(guildId: string) {
		if (!TYPING_SUBSCRIPTIONS || subscriptionsOff) return;
		const channels = [...(guildChannels.get(guildId) ?? [])];
		if (channels.length === 0) return;
		let piece: string[] = [];
		let pieces = 0;
		for (const channelId of channels) {
			if (piece.length && JSON.stringify(subscribePayload(guildId, [...piece, channelId])).length > MAX_SUBSCRIBE_BYTES) {
				enqueue(subscribePayload(guildId, piece));
				pieces++;
				piece = [];
			}
			piece.push(channelId);
		}
		enqueue(subscribePayload(guildId, piece));
		pieces++;
		console.error(`discord: guild ${guildId}: ${channels.length} channels subscribed in ${pieces} piece(s)`);
	}

	/** Collects guilds for a second (GUILD_CREATE comes in bursts), then subscribes each. */
	function subscribeTyping(guildId: string) {
		pendingGuilds.add(guildId);
		if (subscribeTimer) return;
		subscribeTimer = setTimeout(() => {
			subscribeTimer = undefined;
			const guilds = [...pendingGuilds];
			pendingGuilds.clear();
			for (const id of guilds) sendSubscriptions(id);
		}, 1000);
	}

	/** After a resume or a new session, subscriptions may be gone: send them all again. */
	function resubscribeAll() {
		for (const guildId of guildChannels.keys()) subscribeTyping(guildId);
	}

	function trackChannels(guildId: string | undefined, channelIds: string[], subscribe = true) {
		if (!guildId) return;
		let channels = guildChannels.get(guildId);
		if (!channels) {
			channels = new Set();
			guildChannels.set(guildId, channels);
		}

		let changed = false;
		for (const channelId of channelIds) {
			if (!channelId || channels.has(channelId)) continue;
			channels.add(channelId);
			changed = true;
		}
		if (changed && subscribe) subscribeTyping(guildId);
	}

	function textChannelIds(guild: any): string[] {
		const channels = Array.isArray(guild?.channels) ? guild.channels : [];
		return channels
			.filter((channel: any) => channel && (channel.type === 0 || channel.type === 5))
			.map((channel: any) => channel.id);
	}

	function rememberChannel(channel: any) {
		if (channel?.id && typeof channel.name === "string" && channel.name) {
			channelNames.set(channel.id, channel.name);
		}
	}

	function rememberChannels(channels: any) {
		if (!Array.isArray(channels)) return;
		for (const channel of channels) rememberChannel(channel);
	}

	async function fetchChannelName(channelId: string): Promise<string> {
		try {
			const response = await fetch(`https://discord.com/api/v10/channels/${channelId}`, {
				headers: { Authorization: token },
			});
			if (!response.ok) return channelId;
			const channel = await response.json();
			rememberChannel(channel);
			return channelNames.get(channelId) ?? channelId;
		} catch {
			return channelId;
		}
	}

	async function channelName(channelId: string | undefined): Promise<string> {
		if (!channelId) return "unknown-channel";
		const known = channelNames.get(channelId);
		if (known) return known;

		const pending = channelNameRequests.get(channelId);
		if (pending) return pending;

		const request = fetchChannelName(channelId);
		channelNameRequests.set(channelId, request);
		try {
			return await request;
		} finally {
			channelNameRequests.delete(channelId);
		}
	}

	function heartbeat(current: number) {
		const active = socket;
		if (!active || active.readyState !== WebSocket.OPEN) return;

		send({ op: 1, d: seq });
		ack = false;

		setTimeout(() => {
			if (current !== generation || ack) return;
			console.error("discord: no heartbeat ack, reconnecting");
			reconnect(current, 1000);
		}, 5000);
	}

	function handleDispatch(eventName: string | null, data: any) {
		switch (eventName) {
			case "READY":
				sessionId = data.session_id;
				// A new session has no subscriptions: subscribe each guild again, with its first text channel.
				typingGuilds.clear();
				rejected = 0;
				subscriptionsOff = false;
				for (const guild of Array.isArray(data.guilds) ? data.guilds : []) {
					rememberChannels(guild?.channels);
					subscribeGuild(guild?.id, textChannelIds(guild)[0]);
				}
				break;
			case "GUILD_CREATE":
				rememberChannels(data.channels);
				rememberChannels(data.threads);
				trackChannels(data.id, textChannelIds(data), false);
				subscribeGuild(data.id, textChannelIds(data)[0]);
				break;
			case "CHANNEL_CREATE":
			case "CHANNEL_UPDATE":
			case "THREAD_CREATE":
			case "THREAD_UPDATE":
				rememberChannel(data);
				break;
			case "THREAD_LIST_SYNC":
				rememberChannels(data.threads);
				break;
			case "MESSAGE_CREATE":
				trackChannels(data.guild_id, [data.channel_id], false);
				subscribeGuild(data.guild_id, data.channel_id);
				emit("messageCreate", data);
				break;
			case "MESSAGE_UPDATE":
				emit("messageUpdate", data);
				break;
			case "TYPING_START":
				emit("typingStart", data);
				break;
		}
	}

	/** Drops the current connection (once per generation) and connects again after `delay` ms. */
	function reconnect(current: number, delay: number) {
		if (current !== generation) return;
		generation++; // later events of the old socket are ignored
		if (heartbeatTimer) clearInterval(heartbeatTimer);
		try { socket?.terminate(); } catch {}
		setTimeout(connect, delay);
	}

	function connect() {
		const current = ++generation;
		if (heartbeatTimer) clearInterval(heartbeatTimer);
		queue.length = 0;
		if (queueTimer) { clearTimeout(queueTimer); queueTimer = undefined; }

		socket = new WebSocket(GATEWAY);
		// Discord closes gateway connections from time to time; without this the relay goes silent while looking "online".
		socket.on("close", (code, reason) => {
			if (current !== generation) return;
			console.error(`discord: connection closed (${code}${String(reason) ? ` ${String(reason)}` : ""}), last sent: ${lastSent}, reconnecting`);
			// 4007 invalid seq, 4009 session timed out: a resume would fail, start a new session.
			if (code === 4007 || code === 4009) { sessionId = null; seq = null; }
			if (code === 4002 && lastSent.startsWith("op 14")) {
				rejected++;
				if (rejected >= 2) subscriptionsOff = true;
				console.error(`discord: typing subscription rejected (${rejected} this session)${subscriptionsOff ? "; subscriptions stopped until the next session" : ""}`);
			}
			// 4004 bad token: retry slowly instead of hammering the gateway.
			reconnect(current, code === 4004 ? 60_000 : 5_000);
		});
		socket.on("error", (error) => {
			console.error(`discord: socket error: ${error.message}`);
			// a "close" event follows and reconnects
		});
		socket.on("message", (data) => {
			if (current !== generation) return;

			const payload = JSON.parse(String(data));
			const { op, d, s, t } = payload;
			if (s) seq = s;

			if (op === 1) {
				heartbeat(current);
			} else if (op === 7) {
				console.error("discord: gateway asked to reconnect");
				reconnect(current, 1000);
				return;
			} else if (op === 9) {
				if (d !== true) {
					sessionId = null;
					seq = null;
				}
				setTimeout(() => {
					if (current !== generation) return;
					if (sessionId && seq) resume();
					else identify();
				}, 3000);
			} else if (op === 10) {
				heartbeatTimer = setInterval(() => heartbeat(current), d.heartbeat_interval);
				if (sessionId && seq) resume();
				else identify();
			} else if (op === 11) {
				ack = true;
			}

			if (op === 0) handleDispatch(t, d);
		});
	}

	return { on, channelName, connect };
}
