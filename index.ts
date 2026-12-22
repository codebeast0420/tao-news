import "dotenv/config";
import { startDiscord } from "./DiscordClient";
import { startGateway } from "./GatewayClient";

// Source: the Bittensor Subnet Discord Gateway when GATEWAY_SEED (an sr25519 key with >= 0.1 TAO; the relay gets and
// renews its own 30-day read token) or GATEWAY_TOKEN (an sgwr_... read token) is set; otherwise a Discord user token (auth).
const gatewaySeed = process.env.GATEWAY_SEED?.trim();
const gatewayToken = process.env.GATEWAY_TOKEN?.trim();
const useGateway = !!(gatewaySeed || gatewayToken);
const token = process.env.auth;
if (!useGateway && !token) {
  throw new Error("Set GATEWAY_SEED or GATEWAY_TOKEN (Bittensor Discord gateway), or auth (Discord user token), in .env");
}

const watched = new Set(["taokttt", "consttt", "sm4rtdev"]);
const typingUsers = new Set(["taokttt", "consttt", "sm4rtdev"]);
const usernames = new Map<string, string>();

function subnetFromName(channelName: string, channelId: string): number | null {
  if (!channelName || channelName === channelId) return null;
  const match = channelName.match(/\d+/);
  if (!match || match[0].length > 6) return null;
  return Number(match[0]);
}


// --- Telegram: Discord alerts in a group (TG_BOT_TOKEN and TG_CHAT_ID in .env; off when either is missing) ---
const tgToken = process.env.TG_BOT_TOKEN;
const tgChat = process.env.TG_CHAT_ID;
if (!tgToken || !tgChat) console.error("telegram: off (set TG_BOT_TOKEN and TG_CHAT_ID in .env)");
/** A typing alert per user and channel at most once a minute (Discord repeats typing every few seconds). */
const TG_TYPING_REPEAT_MS = 60_000;
const tgTypingAt = new Map<string, number>();
/** Last text per message id, so an edit that changes nothing (a link preview) is not sent again. */
const tgTexts = new Map<string, string>();
const tgQueue: string[] = [];
let tgBusy = false;
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const html = (text: string) => text.replace(/[&<>]/g, (c) => (c === "&" ? "&amp;" : c === "<" ? "&lt;" : "&gt;"));

// Telegram allows about 20 messages a minute in a group: one at a time, 1.5 s apart, waiting out a 429.
async function tgDrain() {
  if (tgBusy) return;
  tgBusy = true;
  try {
    while (tgQueue.length) {
      const response = await fetch(`https://api.telegram.org/bot${tgToken}/sendMessage`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ chat_id: tgChat, text: tgQueue[0], parse_mode: "HTML", disable_web_page_preview: true }),
      }).catch(() => null);
      if (response?.status === 429) {
        const body = (await response.json().catch(() => ({}))) as { parameters?: { retry_after?: number } };
        await sleep((body.parameters?.retry_after ?? 3) * 1000);
        continue;
      }
      if (!response) console.error("telegram send failed: network error");
      else if (!response.ok) console.error(`telegram send failed ${response.status}: ${(await response.text()).slice(0, 200)}`);
      tgQueue.shift();
      await sleep(1500);
    }
  } finally {
    tgBusy = false;
  }
}

function tg(text: string) {
  if (!tgToken || !tgChat) return;
  if (tgQueue.length >= 50) tgQueue.shift(); // a backlog: drop the oldest
  tgQueue.push(text);
  void tgDrain();
}

const where = (channelName: string, channelId: string) => {
  const subnet = subnetFromName(channelName, channelId);
  return `#${html(channelName)}${subnet != null ? ` (SN${subnet})` : ""}`;
};

const discord = useGateway ? startGateway({ seed: gatewaySeed, token: gatewayToken }) : startDiscord(token!);
console.error(`source: ${useGateway ? "Bittensor Discord gateway (no typing events)" : "Discord user token"}`);

async function onMessage(message: any, update = false) {
  // An update without text (link preview / embed refresh), or whose edit time is missing or over 10 minutes old
  // (a refresh of a message edited long ago), is not a new edit: skip it.
  if (update && (message.content === undefined || !(Date.now() - Date.parse(message.edited_timestamp ?? "") < 600_000))) return;
  const username = message.author?.username;
  const userId = message.author?.id;
  if (userId && username) usernames.set(userId, username);
  if (!watched.has(username)) return;

  const channelId = String(message.channel_id);
  const channelName = await discord.channelName(channelId);
  const text = String(message.content ?? "").slice(0, 4000);

  console.log(`#${channelName} ${username}${update ? " (edit)" : ""}: ${text}`);
  const id = String(message.id);
  if (tgTexts.get(id) !== text) {
    const edited = update || tgTexts.has(id);
    // Edited, but posted before the relay saw it: say when it was first posted, so it is not taken for a new message.
    const posted = Date.parse(message.timestamp ?? "");
    const old = update && !tgTexts.has(id) && Number.isFinite(posted) ? ` an old message (posted ${new Date(posted).toISOString().slice(0, 16).replace("T", " ")} UTC)` : "";
    tgTexts.set(id, text);
    if (tgTexts.size > 500) tgTexts.delete(tgTexts.keys().next().value as string);
    tgTypingAt.delete(`${username}:${channelId}`); // the next typing in this channel alerts again
    tg(`${edited ? "✏️" : "💬"} <b>${html(username)}</b> ${edited ? `edited${old} in` : "in"} ${where(channelName, channelId)}\n${html(text.slice(0, 3500)) || "<i>(no text)</i>"}`);
  }
}

discord.on("messageCreate", (m) => onMessage(m));
discord.on("messageUpdate", (m) => onMessage(m, true));
discord.on("typingStart", async (data) => {
  const username = data.member?.user?.username ?? usernames.get(data.user_id);
  if (!typingUsers.has(username)) return;

  const channelId = String(data.channel_id);
  const channelName = await discord.channelName(channelId);

  console.log(`ALERT: ${username} is typing in #${channelName}`);
  const key = `${username}:${channelId}`;
  if (Date.now() - (tgTypingAt.get(key) ?? 0) >= TG_TYPING_REPEAT_MS) {
    tgTypingAt.set(key, Date.now());
    tg(`✍️ <b>${html(username)}</b> is typing in ${where(channelName, channelId)}`);
  }
});
discord.connect();
