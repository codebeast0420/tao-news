import { WebSocket } from 'ws';
import { EventEmitter } from 'events';

export declare interface DiscordClient {
	on(event: 'messageCreate', listener: (message: any) => void): this;
	on(event: 'messageUpdate', listener: (message: any) => void): this;
	on(event: 'typingStart', listener: (data: any) => void): this;
}

export class DiscordClient extends EventEmitter {
	private discordToken: string;
	private seq: number | null;
	private session_id: string | null;
	private ack: boolean;
	private heartbeatTimer: NodeJS.Timer | undefined;
	private ws: WebSocket;
	private guildChannels = new Map<string, Set<string>>();
	private channelNames = new Map<string, string>();
	private channelNameRequests = new Map<string, Promise<string>>();

	constructor(discordToken: string) {
		super();
		this.discordToken = discordToken;
		this.seq = null;
		this.session_id = null;
		this.ack = false;
		this.ws = new WebSocket('wss://gateway.discord.gg/?v=6&encoding=json');
	}

	public async channelName(channelId: string | undefined): Promise<string> {
		if (!channelId) return "unknown-channel";
		const known = this.channelNames.get(channelId);
		if (known) return known;

		const pending = this.channelNameRequests.get(channelId);
		if (pending) return pending;

		const request = this.fetchChannelName(channelId);
		this.channelNameRequests.set(channelId, request);
		try {
			return await request;
		} finally {
			this.channelNameRequests.delete(channelId);
		}
	}

	public connect() {
		this.guildChannels.clear();
		this.channelNames.clear();
		this.ws = new WebSocket('wss://gateway.discord.gg/?v=6&encoding=json');

		this.ws.on('message', (data: string) => {
			const payload = JSON.parse(data);
			const { op, d, s, t } = payload;

			this.seq = s ? s : this.seq;

			if (op == 1) {
				this.heartbeat();
			} else if (op == 9) {
				setTimeout(() => {
					this.identify();
				}, 3000);
			} else if (op == 10) {
				this.heartbeatTimer = setInterval(() => {
					this.heartbeat();
				}, d.heartbeat_interval);

				if (this.session_id && this.seq) {
					this.ws.send(JSON.stringify({
						'op': 6,
						'd': {
							'token': this.discordToken,
							'session_id': this.session_id,
							'seq': this.seq
						}
					}));
				} else {
					this.identify();
				}
			} else if (op == 11) {
				this.ack = true;
			}

			switch (t) {
				case 'READY':
					this.session_id = d.session_id;
					break;
				case 'GUILD_CREATE':
					this.rememberChannels(d.channels);
					this.rememberChannels(d.threads);
					this.trackChannels(d.id, this.textChannelIds(d));
					break;
				case 'CHANNEL_CREATE':
				case 'CHANNEL_UPDATE':
				case 'THREAD_CREATE':
				case 'THREAD_UPDATE':
					this.rememberChannel(d);
					break;
				case 'THREAD_LIST_SYNC':
					this.rememberChannels(d.threads);
					break;
				case 'MESSAGE_CREATE':
					this.trackChannels(d.guild_id, [d.channel_id]);
					this.emit('messageCreate', d);
					break;
				case 'MESSAGE_UPDATE':
					this.emit('messageUpdate', d);
					break;
				case 'TYPING_START':
					this.emit('typingStart', d);
					break;
			}
		})
	}

	private heartbeat() {
		this.ws.send(JSON.stringify({
			'op': 1,
			'd': this.seq
		}));
		this.ack = false;

		setTimeout(() => {
			if (!this.ack) {
				this.ws.close();
				this.ack = false;
				if (this.heartbeatTimer) {
					clearInterval(this.heartbeatTimer);
				}
				this.connect();
			}
		}, 5000);
	}

	private identify() {
		this.ws.send(JSON.stringify({
			'op': 2,
			'd': {
				'token': this.discordToken,
				'guild_subscriptions': true,
				'properties': {
					'$os': 'linux',
					'$browser': 'chrome',
					'$device': 'chrome'
				}
			}
		}));
	}

	private async fetchChannelName(channelId: string): Promise<string> {
		try {
			const response = await fetch(`https://discord.com/api/v10/channels/${channelId}`, {
				headers: { Authorization: this.discordToken }
			});
			if (!response.ok) return channelId;
			const channel = await response.json();
			this.rememberChannel(channel);
			return this.channelNames.get(channelId) ?? channelId;
		} catch {
			return channelId;
		}
	}

	private rememberChannel(channel: any) {
		if (channel?.id && typeof channel.name === 'string' && channel.name) {
			this.channelNames.set(channel.id, channel.name);
		}
	}

	private rememberChannels(channels: any) {
		if (!Array.isArray(channels)) return;
		for (const channel of channels) this.rememberChannel(channel);
	}

	private textChannelIds(guild: any): string[] {
		const channels = Array.isArray(guild?.channels) ? guild.channels : [];
		return channels
			.filter((channel: any) => channel && (channel.type === 0 || channel.type === 5))
			.map((channel: any) => channel.id);
	}

	private trackChannels(guildId: string | undefined, channelIds: string[]) {
		if (!guildId) return;
		let channels = this.guildChannels.get(guildId);
		if (!channels) {
			channels = new Set();
			this.guildChannels.set(guildId, channels);
		}

		let changed = false;
		for (const channelId of channelIds) {
			if (!channelId || channels.has(channelId)) continue;
			channels.add(channelId);
			changed = true;
		}
		if (changed) this.subscribeTyping(guildId);
	}

	private subscribeTyping(guildId: string) {
		if (this.ws.readyState !== WebSocket.OPEN) return;
		const channels = this.guildChannels.get(guildId);
		if (!channels || channels.size === 0) return;

		const channelRanges: Record<string, number[][]> = {};
		for (const channelId of channels) channelRanges[channelId] = [[0, 99]];

		this.ws.send(JSON.stringify({
			'op': 14,
			'd': {
				'guild_id': guildId,
				'typing': true,
				'activities': false,
				'threads': true,
				'channels': channelRanges
			}
		}));
	}
}