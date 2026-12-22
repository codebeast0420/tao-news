// Makes a new sr25519 key for the Discord gateway read token and stores it as GATEWAY_SEED in .env (mode 600).
// Prints only the address: send it at least 0.1 TAO (the gateway's read-tier requirement), then restart the relay.
import fs from "node:fs";
import { Keyring } from "@polkadot/keyring";
import { cryptoWaitReady, mnemonicGenerate } from "@polkadot/util-crypto";

async function main() {
await cryptoWaitReady();
const env = fs.existsSync(".env") ? fs.readFileSync(".env", "utf8") : "";
const existing = /^GATEWAY_SEED=(.+)$/m.exec(env)?.[1]?.trim();
const seed = existing || mnemonicGenerate(12);
if (!existing) {
  fs.writeFileSync(".env", `${env}${env && !env.endsWith("\n") ? "\n" : ""}GATEWAY_SEED=${seed}\n`, { mode: 0o600 });
  fs.chmodSync(".env", 0o600);
}
const pair = new Keyring({ type: "sr25519", ss58Format: 42 }).addFromUri(seed);
console.log(`${existing ? "GATEWAY_SEED already set" : "New GATEWAY_SEED written to .env"}. Gateway key address: ${pair.address}`);
}

void main();
