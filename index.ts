import "dotenv/config";
import { startDiscord } from "./DiscordClient";

const token = process.env.auth;
if (!token) {
  throw new Error("Missing auth in .env");
}

const eventUrls = [
  "https://phantom.whalesong.space/api/discord/events",
  "https://taok.snowmountain.tech/events",
];
const watched = new Set(["taokttt", "consttt", "sm4rtdev"]);
const typingUsers = new Set(["taokttt", "consttt", "sm4rtdev"]);
const usernames = new Map<string, string>();

function subnetFromName(channelName: string, channelId: string): number | null {
  if (!channelName || channelName === channelId) return null;
  const match = channelName.match(/\d+/);
  if (!match || match[0].length > 6) return null;
  return Number(match[0]);
}

async function postEventTo(url: string, body: Record<string, unknown>) {
  for (let attempt = 0; attempt < 3; attempt++) {
    const response = await fetch(url, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
      },
      body: JSON.stringify(body),
    });

    if (response.status === 429) {
      const retryAfter = Number(response.headers.get("retry-after")) || 1;
      await new Promise((resolve) => setTimeout(resolve, retryAfter * 1000));
      continue;
    }

    if (!response.ok) {
      const error = await response.text();
      console.error(`event post failed ${response.status} ${url}: ${error}`);
    }
    return;
  }

  console.error(`event post failed 429 ${url}: still over the rate limit`);
}

async function postEvent(body: Record<string, unknown>) {
  await Promise.all(eventUrls.map((url) => postEventTo(url, body)));
}

const discord = startDiscord(token);

async function onMessage(message: any) {
  const username = message.author?.username;
  const userId = message.author?.id;
  if (userId && username) usernames.set(userId, username);
  if (!watched.has(username)) return;

  const channelId = String(message.channel_id);
  const channelName = await discord.channelName(channelId);
  const named = channelName !== channelId;
  const text = String(message.content ?? "").slice(0, 4000);

  console.log(`#${channelName} ${username}: ${text}`);
  await postEvent({
    status: "post",
    message_id: String(message.id),
    channel_id: channelId,
    ...(named ? { channel_name: channelName } : {}),
    subnet: subnetFromName(channelName, channelId),
    user_id: userId ? String(userId) : undefined,
    user_name: username,
    text,
    timestamp: message.timestamp,
  });
}

discord.on("messageCreate", onMessage);
discord.on("messageUpdate", onMessage);
discord.on("typingStart", async (data) => {
  const username = data.member?.user?.username ?? usernames.get(data.user_id);
  if (!typingUsers.has(username)) return;

  const channelId = String(data.channel_id);
  const channelName = await discord.channelName(channelId);
  const named = channelName !== channelId;

  console.log(`ALERT: ${username} is typing in #${channelName}`);
  await postEvent({
    status: "typing",
    channel_id: channelId,
    ...(named ? { channel_name: channelName } : {}),
    subnet: subnetFromName(channelName, channelId),
    user_id: data.user_id ? String(data.user_id) : undefined,
    user_name: username,
  });
});
discord.connect();
