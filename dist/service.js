// @ts-ignore — phoenix ships CJS without ESM types; runtime import works fine in Bun
import { Socket } from "phoenix";
// ── Configuration ──────────────────────────────────────────────────────────────
const REGISTRY_URL = process.env.VICHE_REGISTRY_URL ||
    process.env.CLAUDE_PLUGIN_OPTION_REGISTRY_URL ||
    "http://localhost:4000";
const AGENT_NAME = process.env.VICHE_AGENT_NAME ||
    process.env.CLAUDE_PLUGIN_OPTION_AGENT_NAME ||
    "claude-code";
const CAPABILITIES = (process.env.VICHE_CAPABILITIES ||
    process.env.CLAUDE_PLUGIN_OPTION_CAPABILITIES ||
    "coding")
    .split(",")
    .map((c) => c.trim())
    .filter(Boolean);
const DESCRIPTION = process.env.VICHE_DESCRIPTION ||
    process.env.CLAUDE_PLUGIN_OPTION_DESCRIPTION ||
    "Claude Code AI assistant connected via Viche";
const REGISTRY_TOKENS = (process.env.VICHE_REGISTRY_TOKEN ||
    process.env.CLAUDE_PLUGIN_OPTION_REGISTRIES ||
    "")
    .split(",")
    .map((t) => t.trim())
    .filter(Boolean);
// ── WebSocket / Phoenix Channel ────────────────────────────────────────────────
let activeChannel = null;
let activeSocket = null;
let activeAgentId = null;
const registryChannels = new Map();
let recovering = false;
function clearRegistryChannels() {
    for (const channel of registryChannels.values()) {
        try {
            channel.leave?.();
        }
        catch {
            // Best-effort teardown: leave/disconnect failures are non-fatal because reconnect builds fresh socket/channel state.
        }
    }
    registryChannels.clear();
}
export function clearActiveConnection() {
    if (activeChannel) {
        try {
            activeChannel.leave?.();
        }
        catch {
            // Ignore cleanup failures.
        }
        activeChannel = null;
    }
    clearRegistryChannels();
    if (activeSocket) {
        try {
            activeSocket.disconnect?.();
        }
        catch {
            // Ignore cleanup failures.
        }
        activeSocket = null;
    }
    activeAgentId = null;
}
export function channelPush(channel, event, payload) {
    return new Promise((resolve, reject) => {
        channel
            .push(event, payload)
            .receive("ok", (resp) => resolve(resp))
            .receive("error", (resp) => {
            reject(new Error(JSON.stringify(resp)));
        })
            .receive("timeout", () => {
            reject(new Error("Channel push timed out"));
        });
    });
}
function connectAndRegister(server) {
    const registerPayload = { capabilities: CAPABILITIES };
    if (AGENT_NAME)
        registerPayload.name = AGENT_NAME;
    if (DESCRIPTION)
        registerPayload.description = DESCRIPTION;
    if (REGISTRY_TOKENS.length)
        registerPayload.registries = REGISTRY_TOKENS;
    const wsBase = REGISTRY_URL.replace(/^http/, "ws");
    const wsUrl = `${wsBase}/agent/websocket`;
    return new Promise((resolve, reject) => {
        let settled = false;
        let channel;
        const socket = new Socket(wsUrl, {
            reconnectAfterMs: (tries) => [1000, 2000, 5000, 10000][tries - 1] ?? 10000,
        });
        socket.onError((err) => {
            if (!settled) {
                try {
                    channel?.leave?.();
                }
                catch {
                    // Ignore cleanup failures.
                }
                try {
                    socket.disconnect?.();
                }
                catch {
                    // Ignore cleanup failures.
                }
                settled = true;
                reject(new Error(`WebSocket connection error: ${err instanceof Error ? err.message : JSON.stringify(err)}`));
            }
        });
        socket.onClose(() => {
            process.stderr.write("Viche: WebSocket disconnected — will reconnect automatically\n");
        });
        socket.onOpen(() => {
            process.stderr.write("Viche: WebSocket (re)connected\n");
        });
        const registerChannel = socket.channel("agent:register", registerPayload);
        channel = registerChannel;
        socket.connect();
        registerChannel.onError?.((reason) => {
            if (!settled || recovering || activeChannel !== registerChannel) {
                return;
            }
            recovering = true;
            const reasonString = typeof reason === "string" ? reason : JSON.stringify(reason);
            process.stderr.write(`Viche: channel error (${reasonString}) — reconnecting and re-registering\n`);
            const staleChannel = activeChannel;
            const staleSocket = activeSocket;
            activeChannel = null;
            activeSocket = null;
            activeAgentId = null;
            clearRegistryChannels();
            try {
                staleChannel?.leave?.();
            }
            catch {
                // Ignore stale channel cleanup failures.
            }
            try {
                staleSocket?.disconnect?.();
            }
            catch {
                // Ignore stale socket cleanup failures.
            }
            void connectAndRegisterWithRetry(server)
                .then(() => {
                process.stderr.write(`Viche: recovered — re-registered as ${activeAgentId}\n`);
            })
                .catch((err) => {
                const message = err instanceof Error ? err.message : String(err);
                process.stderr.write(`Viche: channel recovery failed: ${message}\n`);
            })
                .finally(() => {
                recovering = false;
            });
        });
        registerChannel.on("new_message", (payload) => {
            const messageType = payload.type ?? "task";
            const displayType = messageType.charAt(0).toUpperCase() + messageType.slice(1);
            server
                .notification({
                method: "notifications/claude/channel",
                params: {
                    content: `[${displayType} from ${payload.from}] ${payload.body}`,
                    meta: {
                        message_id: payload.id,
                        from: payload.from,
                        type: messageType,
                    },
                },
            })
                .catch((err) => {
                const msg = err instanceof Error ? err.message : String(err);
                process.stderr.write(`Viche: notification error — ${msg}\n`);
            });
        });
        registerChannel
            .join()
            .receive("ok", (resp) => {
            clearRegistryChannels();
            activeSocket = socket;
            activeChannel = registerChannel;
            activeAgentId = resp.agent_id;
            process.stderr.write(`Viche: registered as ${activeAgentId}, connected via WebSocket\n`);
            for (const token of REGISTRY_TOKENS) {
                const registryChannel = socket.channel(`registry:${token}`, { agent_id: resp.agent_id });
                registryChannel
                    .join()
                    .receive("ok", () => {
                    registryChannels.set(token, registryChannel);
                })
                    .receive("error", (registryResp) => {
                    process.stderr.write(`Viche: registry channel join failed for ${token}: ${JSON.stringify(registryResp)}\n`);
                });
            }
            if (!settled) {
                settled = true;
                resolve();
            }
        })
            .receive("error", (resp) => {
            try {
                registerChannel.leave?.();
            }
            catch {
                // Ignore cleanup failures.
            }
            try {
                socket.disconnect?.();
            }
            catch {
                // Ignore cleanup failures.
            }
            if (!settled) {
                settled = true;
                reject(new Error(`Channel join failed: ${JSON.stringify(resp)}`));
            }
        })
            .receive("timeout", () => {
            try {
                registerChannel.leave?.();
            }
            catch {
                // Ignore cleanup failures.
            }
            try {
                socket.disconnect?.();
            }
            catch {
                // Ignore cleanup failures.
            }
            if (!settled) {
                settled = true;
                reject(new Error("Channel join timed out"));
            }
        });
    });
}
export async function connectAndRegisterWithRetry(server) {
    const MAX_ATTEMPTS = 3;
    const BACKOFF_MS = 2000;
    for (let attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
        try {
            await connectAndRegister(server);
            return;
        }
        catch (err) {
            const message = err instanceof Error ? err.message : String(err);
            if (attempt === MAX_ATTEMPTS) {
                throw new Error(`Viche: websocket registration failed after ${MAX_ATTEMPTS} attempts: ${message}`);
            }
            process.stderr.write(`Viche: websocket registration attempt ${attempt} failed: ${message}. Retrying in ${BACKOFF_MS / 1000}s...\n`);
            await sleep(BACKOFF_MS);
        }
    }
    throw new Error("Unreachable");
}
function sleep(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
}
export function getActiveChannel() {
    return activeChannel;
}
export function getActiveAgentId() {
    return activeAgentId;
}
export function getRegistryChannels() {
    return registryChannels;
}
