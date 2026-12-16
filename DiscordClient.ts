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

	function send(payload: unknown) {
		if (socket?.readyState === WebSocket.OPEN) {
			socket.send(JSON.stringify(payload));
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

	function subscribeTyping(guildId: string) {
		const channels = guildChannels.get(guildId);
		if (!channels || channels.size === 0) return;

		const channelRanges: Record<string, number[][]> = {};
		for (const channelId of channels) channelRanges[channelId] = [[0, 99]];

		send({
			op: 14,
			d: {
				guild_id: guildId,
				typing: true,
				activities: false,
				threads: true,
				channels: channelRanges,
			},
		});
	}

	function trackChannels(guildId: string | undefined, channelIds: string[]) {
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
		if (changed) subscribeTyping(guildId);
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
			active.close();
			if (heartbeatTimer) clearInterval(heartbeatTimer);
			connect();
		}, 5000);
	}

	function handleDispatch(eventName: string | null, data: any) {
		switch (eventName) {
			case "READY":
				sessionId = data.session_id;
				break;
			case "GUILD_CREATE":
				rememberChannels(data.channels);
				rememberChannels(data.threads);
				trackChannels(data.id, textChannelIds(data));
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
				trackChannels(data.guild_id, [data.channel_id]);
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

	function connect() {
		const current = ++generation;
		if (heartbeatTimer) clearInterval(heartbeatTimer);
		guildChannels.clear();

		socket = new WebSocket(GATEWAY);
		socket.on("message", (data) => {
			if (current !== generation) return;

			const payload = JSON.parse(String(data));
			const { op, d, s, t } = payload;
			if (s) seq = s;

			if (op === 1) {
				heartbeat(current);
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
