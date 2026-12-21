import { promises as fs, constants as fsConstants } from "node:fs";
import { createHash } from "node:crypto";
import path from "node:path";
import { homedir } from "node:os";
import { execFile as execFileCallback } from "node:child_process";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

declare const process: any;
import {
    type ChannelPlugin,
    type OpenClawConfig,
} from "openclaw/plugin-sdk/channel-core";
import { type ChannelAccountSnapshot } from "openclaw/plugin-sdk/channel-contract";
import { type ChannelSetupInput } from "openclaw/plugin-sdk/channel-setup";
import { type ReplyPayload } from "openclaw/plugin-sdk/reply-payload";
import { buildChannelConfigSchema } from "openclaw/plugin-sdk/channel-config-schema";
import { applyAccountNameToChannelSection, migrateBaseNameToDefaultAccount } from "openclaw/plugin-sdk/setup";
import { DEFAULT_ACCOUNT_ID, normalizeAccountId } from "openclaw/plugin-sdk/account-id";
import {
    buildChannelInboundEventContext,
    resolveInboundSessionEnvelopeContext,
    runPreparedInboundReply,
    type ChannelInboundMediaInput,
} from "openclaw/plugin-sdk/channel-inbound";
import { OneBotClient } from "./client.js";
import { QQConfigSchema, type QQConfig } from "./config.js";
import { getQQRuntime, pushSteerText, drainSteerTexts } from "./runtime.js";
import * as adaptive from "./adaptive.js";
import type { OneBotEvent, OneBotMessage, OneBotMessageSegment } from "./types.js";
import { recoverStaleSessionLocks, hasStaleSessionLock } from "./session-lock-recovery.js";

export type ResolvedQQAccount = ChannelAccountSnapshot & {
    config: QQConfig;
    client?: OneBotClient;
};

interface PendingQQMsg {
    ctxPayload: any;
    runEpoch: number;
    storePath: string;
    executeDispatch: (mergedCtx: any, runState: { isStale: () => boolean }) => Promise<void>;
}

interface SessionQueue {
    pendingPayloads: PendingQQMsg[];
    timer: ReturnType<typeof setTimeout> | null;
    isProcessing: boolean;
    latestEpoch: number;
    activeEpoch: number;
    currentAbort?: AbortController;
    steerFallbackTimer?: ReturnType<typeof setTimeout>;
}

type OneBotImageHint = {
    url: string;
    fileName?: string;
    mimeType?: string;
};

type InboundMediaEntry = {
    url?: string;
    path?: string;
    type?: string;
};

type InboundMediaPayload = Record<string, unknown> & {
    media?: ChannelInboundMediaInput[];
};

type QQInboundAttachmentHint = {
    kind: "file" | "audio" | "video";
    name: string;
    url?: string;
    localPath?: string;
    fileId?: string;
    busid?: string;
    size?: number;
    mimeType?: string;
};

type QQOutboundMediaItem = {
    url: string;
    name?: string;
};

type QQOutboundMediaAccess = {
    workspaceDir?: string;
    readFile?: (filePath: string) => Promise<Buffer>;
};

type QQOutboundMediaOptions = {
    mediaAccess?: QQOutboundMediaAccess;
    mediaReadFile?: (filePath: string) => Promise<Buffer>;
    mediaLocalRoots?: readonly string[] | "any";
    fileNameHint?: string;
    forceDocument?: boolean;
    audioAsVoice?: boolean;
};

type QQSetupInput = ChannelSetupInput & {
    wsUrl?: string;
};

const sessionQueues = new Map<string, SessionQueue>();

type InterruptMode = "off" | "abort" | "steer";
const resolveInterruptMode = (value: unknown): InterruptMode => {
    if (value === "abort" || value === "steer" || value === "off") return value;
    if (value === true) return "abort";
    return "off";
};

// per-message identity/clock for merged group messages
const formatQQClock = (ts?: number): string => {
    if (!ts || !Number.isFinite(ts)) return "--:--:--";
    const d = new Date(ts);
    const pad = (n: number) => String(n).padStart(2, "0");
    return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
};
const formatQQSender = (p: PendingQQMsg, index: number): string => {
    const c = p.ctxPayload ?? {};
    const name = typeof c.SenderName === "string" && c.SenderName.trim() ? c.SenderName : `用户${index + 1}`;
    const id = c.SenderId !== undefined && c.SenderId !== "" ? `(${c.SenderId})` : "";
    return `${formatQQClock(c.Timestamp)} ${name}${id}`;
};
const formatSteerMessage = (p: PendingQQMsg, index: number): string => {
    const c = p.ctxPayload ?? {};
    const text = typeof c.Body === "string" && c.Body.trim() ? c.Body : String(c.RawBody ?? "");
    return `[${formatQQSender(p, index)}]: ${text}`;
};

async function drainSessionQueue(sessionKey: string, config: QQConfig, sendMessageFn: (msg: string) => void) {
    const q = sessionQueues.get(sessionKey);
    if (!q || q.isProcessing || q.pendingPayloads.length === 0) return;
    const interruptMode = resolveInterruptMode(config.interruptOnNewMessage);
    const abortOnNewMessage = interruptMode === "abort";

    q.isProcessing = true;
    const payloads = q.pendingPayloads;
    q.pendingPayloads = [];
    const runEpoch = payloads[payloads.length - 1]?.runEpoch ?? q.latestEpoch;
    q.activeEpoch = runEpoch;
    try {
        const mergedCtx = { ...payloads[0].ctxPayload };
        if (payloads.length > 1) {
            const mergeText = (key: string) => {
                if (payloads.some(p => typeof p.ctxPayload[key] === "string")) {
                    mergedCtx[key] = payloads.map((p, i) => {
                        const val = p.ctxPayload[key] || p.ctxPayload.Body || p.ctxPayload.RawBody || "";
                        return `[${formatQQSender(p, i)}]: ${val}`;
                    }).join("\n\n");
                }
            };

            mergeText("Body");
            mergeText("RawBody");
            mergeText("BodyForAgent");
            mergeText("BodyForCommands");
            mergeText("CommandBody");

            const mergedMediaPayload = buildInboundMediaPayloadFromEntries(
                payloads.flatMap((p) => collectInboundMediaEntriesFromCtx(p.ctxPayload))
            );
            Object.assign(mergedCtx, mergedMediaPayload);

            if (config.enableQueueNotify !== false) {
                sendMessageFn(`[OpenClawQQ] 已合并 ${payloads.length} 条连续消息并开始处理。`);
            }
        }

        const qqRuntime = getQQRuntime();
        const channelSurface = qqRuntime.channel;
        await runPreparedInboundReply({
            channel: "qq",
            accountId: mergedCtx.AccountId,
            routeSessionKey: mergedCtx.SessionKey ?? sessionKey,
            storePath: payloads[0].storePath,
            ctxPayload: mergedCtx,
            recordInboundSession: channelSurface.session.recordInboundSession,
            record: { createIfMissing: true },
            onPreDispatchFailure: (err) => console.error("[QQ] inbound session record failed:", err),
            runDispatch: () => payloads[0].executeDispatch(mergedCtx, {
                isStale: () => {
                    const state = sessionQueues.get(sessionKey);
                    if (!state) return true;
                    if (state.activeEpoch !== runEpoch) return true;
                    return abortOnNewMessage && state.latestEpoch !== runEpoch;
                },
            }),
            log: (ev: any) => {
                if (config.debugLayerTrace) {
                    console.log(`[QQLayerTrace] turn stage=${ev?.stage} event=${ev?.event} admission=${ev?.admission ?? "-"} reason=${ev?.reason ?? "-"}`);
                }
            },
        });

    } finally {
        q.isProcessing = false;
        q.activeEpoch = 0;
        if (q.pendingPayloads.length > 0 && !q.timer) {
            setTimeout(() => { void drainSessionQueue(sessionKey, config, sendMessageFn); }, 0);
        } else if (q.pendingPayloads.length === 0) {
            if (q.steerFallbackTimer) clearTimeout(q.steerFallbackTimer);
            sessionQueues.delete(sessionKey);
        }
    }
}

async function enqueueQQMessageForDispatch(sessionKey: string, msg: PendingQQMsg, config: QQConfig, sendMessageFn: (msg: string) => void) {
    let q = sessionQueues.get(sessionKey);
    if (!q) {
        q = { pendingPayloads: [], timer: null, isProcessing: false, latestEpoch: 0, activeEpoch: 0 };
        sessionQueues.set(sessionKey, q);
    }

    const interruptMode = resolveInterruptMode(config.interruptOnNewMessage);

    // steer: while a run is in flight, queue the message in the in-memory
    // steer queue (opencode-style). The before_prompt_build hook fires at
    // EVERY prompt build — including mid-run tool rounds — so the running
    // turn picks the steer up at its very next model round and continues the
    // SAME task with the new instruction. No abort (epoch untouched) and no
    // pendingPayloads (the hook delivers it; no double-processing).
    if (interruptMode === "steer" && q.isProcessing && q.activeEpoch > 0) {
        const body = typeof msg.ctxPayload?.Body === "string" ? msg.ctxPayload.Body : String(msg.ctxPayload?.RawBody ?? "");
        if (!body.trim()) {
            // empty message body (image-only / notice remnants): keep normal queue
            console.log(`[QQ] steer skipped empty text, falling back to queue`);
            if (config.enableQueueNotify !== false) {
                sendMessageFn("[OpenClawQQ] 新消息已进入排队，将在当前这轮结束后处理。");
            }
        } else {
            const text = formatSteerMessage(msg, 0);
            pushSteerText(sessionKey, text);
            if (config.enableQueueNotify !== false) {
                sendMessageFn("[OpenClawQQ] 收到新消息，已排队，将在当前这轮的工具调用完成后并入处理。");
            }
            console.log(`[QQ] steer queued sess=${sessionKey} text="${text.slice(0, 60)}"`);
            // safety net: if the prompt-injection hook never picks the steer
            // up (gateway builds whose channel dispatches skip those hooks),
            // convert it into a normal queued turn so the message is NEVER lost.
            if (q.steerFallbackTimer) clearTimeout(q.steerFallbackTimer);
            q.steerFallbackTimer = setTimeout(() => {
                q!.steerFallbackTimer = null;
                const pending = drainSteerTexts(sessionKey);
                if (pending.length === 0) return;
                q!.latestEpoch += 1;
                msg.runEpoch = q!.latestEpoch;
                q!.pendingPayloads.push(msg);
                if (q!.timer) clearTimeout(q!.timer);
                q!.timer = setTimeout(() => { q!.timer = null; void drainSessionQueue(sessionKey, config, sendMessageFn); }, 0);
                console.log(`[QQ] steer fallback: hook never drained, queued as normal turn (${pending.length} msgs)`);
            }, 20 * 1000);
            return;
        }
    }

    q.latestEpoch += 1;
    msg.runEpoch = q.latestEpoch;
    q.pendingPayloads.push(msg);

    if (interruptMode === "abort" && q.isProcessing && q.activeEpoch > 0) {
        // abort the in-flight model call RIGHT NOW (not at the next stale()
        // check, which only happens after the model call returns)
        q.currentAbort?.abort();
        if (config.enableQueueNotify !== false) {
            sendMessageFn("[OpenClawQQ] 检测到新消息，正在中断上一轮回复并切换到新请求。");
        }
    }

    if (q.timer) clearTimeout(q.timer);

    const debounceMs = config.queueDebounceMs ?? 3000;

    q.timer = setTimeout(() => {
        q!.timer = null;
        void drainSessionQueue(sessionKey, config, sendMessageFn);
    }, debounceMs);
}

const memberCache = new Map<string, { name: string, time: number }>();
const groupInfoCache = new Map<string, { name: string, time: number }>();
const execFile = promisify(execFileCallback);
const QQ_INBOUND_MEDIA_DIR = path.join(process.env.HOME || homedir(), ".openclaw", "media", "inbound", "qq");
const QQ_INBOUND_MEDIA_MAX_BYTES = 10 * 1024 * 1024;
const QQ_INBOUND_ATTACHMENT_MAX_BYTES = 25 * 1024 * 1024;
const QQ_INBOUND_VIDEO_MAX_BYTES = 200 * 1024 * 1024;
const QQ_INBOUND_MEDIA_FETCH_TIMEOUT_MS = 15000;
const DEFAULT_QQ_IMAGE_MIME = "image/jpeg";
const DEFAULT_QQ_BINARY_MIME = "application/octet-stream";
const IMAGE_EXT_TO_MIME = new Map<string, string>([
    [".png", "image/png"],
    [".jpg", "image/jpeg"],
    [".jpeg", "image/jpeg"],
    [".gif", "image/gif"],
    [".webp", "image/webp"],
    [".bmp", "image/bmp"],
    [".tif", "image/tiff"],
    [".tiff", "image/tiff"],
    [".heic", "image/heic"],
    [".heif", "image/heif"],
]);
const IMAGE_MIME_TO_EXT = new Map<string, string>([
    ["image/png", ".png"],
    ["image/jpeg", ".jpg"],
    ["image/gif", ".gif"],
    ["image/webp", ".webp"],
    ["image/bmp", ".bmp"],
    ["image/tiff", ".tiff"],
    ["image/heic", ".heic"],
    ["image/heif", ".heif"],
]);
const GENERIC_EXT_TO_MIME = new Map<string, string>([
    ...IMAGE_EXT_TO_MIME.entries(),
    [".amr", "audio/amr"],
    [".silk", "audio/silk"],
    [".wav", "audio/wav"],
    [".mp3", "audio/mpeg"],
    [".m4a", "audio/mp4"],
    [".ogg", "audio/ogg"],
    [".oga", "audio/ogg"],
    [".flac", "audio/flac"],
    [".aac", "audio/aac"],
    [".mp4", "video/mp4"],
    [".m4v", "video/mp4"],
    [".mov", "video/quicktime"],
    [".mkv", "video/x-matroska"],
    [".webm", "video/webm"],
    [".avi", "video/x-msvideo"],
    [".flv", "video/x-flv"],
    [".3gp", "video/3gpp"],
    [".pdf", "application/pdf"],
    [".txt", "text/plain"],
    [".md", "text/markdown"],
    [".csv", "text/csv"],
    [".json", "application/json"],
    [".zip", "application/zip"],
    [".doc", "application/msword"],
    [".docx", "application/vnd.openxmlformats-officedocument.wordprocessingml.document"],
    [".xls", "application/vnd.ms-excel"],
    [".xlsx", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"],
    [".ppt", "application/vnd.ms-powerpoint"],
    [".pptx", "application/vnd.openxmlformats-officedocument.presentationml.presentation"],
]);
const GENERIC_MIME_TO_EXT = new Map<string, string>([
    ...IMAGE_MIME_TO_EXT.entries(),
    ["audio/amr", ".amr"],
    ["audio/silk", ".silk"],
    ["audio/wav", ".wav"],
    ["audio/mpeg", ".mp3"],
    ["audio/mp4", ".m4a"],
    ["audio/ogg", ".ogg"],
    ["audio/flac", ".flac"],
    ["audio/aac", ".aac"],
    ["video/mp4", ".mp4"],
    ["video/quicktime", ".mov"],
    ["video/x-matroska", ".mkv"],
    ["video/webm", ".webm"],
    ["video/x-msvideo", ".avi"],
    ["video/x-flv", ".flv"],
    ["video/3gpp", ".3gp"],
    ["application/pdf", ".pdf"],
    ["text/plain", ".txt"],
    ["text/markdown", ".md"],
    ["text/csv", ".csv"],
    ["application/json", ".json"],
    ["application/zip", ".zip"],
    ["application/msword", ".doc"],
    ["application/vnd.openxmlformats-officedocument.wordprocessingml.document", ".docx"],
    ["application/vnd.ms-excel", ".xls"],
    ["application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", ".xlsx"],
    ["application/vnd.ms-powerpoint", ".ppt"],
    ["application/vnd.openxmlformats-officedocument.presentationml.presentation", ".pptx"],
]);

async function runModelSyncScript(): Promise<{ ok: boolean; text: string }> {
    const home = process.env.HOME || homedir();
    const candidates = [
        process.env.OPENCLAW_MODELSYNC_SCRIPT,
        path.join(home, ".openclaw", "workspace", "scripts", "sync_wuju_allowed_models.sh"),
    ].filter((v): v is string => Boolean(v && v.trim()));

    let scriptPath = "";
    for (const candidate of candidates) {
        try {
            await fs.access(candidate, fsConstants.X_OK);
            scriptPath = candidate;
            break;
        } catch { }
    }
    if (!scriptPath) {
        return { ok: false, text: "未找到可执行同步脚本。请确认 ~/.openclaw/workspace/scripts/sync_wuju_allowed_models.sh 存在并有执行权限。" };
    }

    try {
        const { stdout, stderr } = await execFile(scriptPath, [], {
            timeout: 180000,
            maxBuffer: 1024 * 1024 * 4,
            env: process.env,
        });
        const merged = [stdout, stderr].filter(Boolean).join("\n").trim();
        return { ok: true, text: merged || "模型同步完成。" };
    } catch (err: any) {
        const stdout = typeof err?.stdout === "string" ? err.stdout : "";
        const stderr = typeof err?.stderr === "string" ? err.stderr : "";
        const code = err?.code ?? "unknown";
        const merged = [stdout, stderr].filter(Boolean).join("\n").trim();
        const detail = merged ? `\n${merged}` : "";
        return { ok: false, text: `模型同步失败（code=${code}）。${detail}` };
    }
}

function getCachedMemberName(groupId: string, userId: string): string | null {
    const key = `${groupId}:${userId}`;
    const cached = memberCache.get(key);
    if (cached && Date.now() - cached.time < 3600000) { // 1 hour cache
        return cached.name;
    }
    return null;
}

function setCachedMemberName(groupId: string, userId: string, name: string) {
    memberCache.set(`${groupId}:${userId}`, { name, time: Date.now() });
}

function getCachedGroupName(accountId: string, groupId: string): string | null {
    const key = `${accountId}:${groupId}`;
    const cached = groupInfoCache.get(key);
    if (cached && Date.now() - cached.time < 3600000) {
        return cached.name;
    }
    return null;
}

function setCachedGroupName(accountId: string, groupId: string, name: string) {
    groupInfoCache.set(`${accountId}:${groupId}`, { name, time: Date.now() });
}

function normalizeOneBotMediaUrlCandidate(value: unknown): string | undefined {
    if (typeof value !== "string") return undefined;
    const trimmed = value.trim().replace(/&amp;/g, "&");
    if (!trimmed) return undefined;
    if (/^(?:https?:\/\/|base64:\/\/|file:)/i.test(trimmed)) return trimmed;
    if (trimmed.startsWith("/")) return `file://${trimmed}`;
    return undefined;
}

function normalizeMimeTypeHint(value: unknown): string | undefined {
    if (typeof value !== "string") return undefined;
    const trimmed = value.split(";")[0]?.trim().toLowerCase();
    return trimmed || undefined;
}

function inferImageMimeType(value: string | undefined): string | undefined {
    if (!value) return undefined;
    const local = toLocalPathIfAny(value) || value;
    const clean = local.split("?")[0].split("#")[0];
    const ext = path.extname(clean).toLowerCase();
    return IMAGE_EXT_TO_MIME.get(ext);
}

function inferImageExtension(value: string | undefined): string | undefined {
    if (!value) return undefined;
    const local = toLocalPathIfAny(value) || value;
    const clean = local.split("?")[0].split("#")[0];
    const ext = path.extname(clean).toLowerCase();
    if (IMAGE_EXT_TO_MIME.has(ext)) return ext;
    return undefined;
}

function buildImageCachePath(sourceKey: string, extHint?: string): string {
    const digest = createHash("sha1").update(sourceKey).digest("hex");
    const ext = extHint && IMAGE_EXT_TO_MIME.has(extHint) ? extHint : ".img";
    return path.join(QQ_INBOUND_MEDIA_DIR, `${digest}${ext}`);
}

function inferGenericMimeType(value: string | undefined): string | undefined {
    if (!value) return undefined;
    const local = toLocalPathIfAny(value) || value;
    const clean = local.split("?")[0].split("#")[0];
    const ext = path.extname(clean).toLowerCase();
    return GENERIC_EXT_TO_MIME.get(ext);
}

function inferGenericExtension(value: string | undefined): string | undefined {
    if (!value) return undefined;
    const local = toLocalPathIfAny(value) || value;
    const clean = local.split("?")[0].split("#")[0];
    const ext = path.extname(clean).toLowerCase();
    return GENERIC_EXT_TO_MIME.has(ext) ? ext : undefined;
}

function buildAttachmentCachePath(sourceKey: string, extHint?: string): string {
    const digest = createHash("sha1").update(sourceKey).digest("hex");
    const ext = extHint || ".bin";
    return path.join(QQ_INBOUND_MEDIA_DIR, `${digest}${ext}`);
}

async function cacheInboundAttachmentLocally(
    url: string,
    meta?: { fileName?: string; mimeType?: string },
    maxBytes = QQ_INBOUND_ATTACHMENT_MAX_BYTES
): Promise<{ path: string; mimeType: string } | null> {
    const normalized = normalizeOneBotMediaUrlCandidate(url);
    if (!normalized) return null;

    const mimeTypeHint = normalizeMimeTypeHint(meta?.mimeType)
        ?? inferGenericMimeType(meta?.fileName)
        ?? inferGenericMimeType(normalized)
        ?? DEFAULT_QQ_BINARY_MIME;
    const extHint = inferGenericExtension(meta?.fileName)
        ?? inferGenericExtension(normalized)
        ?? GENERIC_MIME_TO_EXT.get(mimeTypeHint)
        ?? ".bin";
    const cacheKey = `${normalized}|${meta?.fileName || ""}|${mimeTypeHint}`;
    const cachedPath = buildAttachmentCachePath(cacheKey, extHint);

    try {
        await fs.access(cachedPath, fsConstants.R_OK);
        return { path: cachedPath, mimeType: mimeTypeHint };
    } catch { }

    await fs.mkdir(QQ_INBOUND_MEDIA_DIR, { recursive: true });

    const localPath = toLocalPathIfAny(normalized);
    if (localPath) {
        const stat = await fs.stat(localPath);
        if (stat.size > maxBytes) {
            throw new Error(`local attachment too large: ${stat.size}`);
        }
        await fs.copyFile(localPath, cachedPath);
        return {
            path: cachedPath,
            mimeType: inferGenericMimeType(localPath) ?? mimeTypeHint,
        };
    }

    if (/^base64:\/\//i.test(normalized)) {
        const buffer = Buffer.from(normalized.slice("base64://".length), "base64");
        if (buffer.byteLength > maxBytes) {
            throw new Error(`base64 attachment too large: ${buffer.byteLength}`);
        }
        await fs.writeFile(cachedPath, buffer);
        return { path: cachedPath, mimeType: mimeTypeHint };
    }

    if (!/^https?:\/\//i.test(normalized)) return null;

    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), QQ_INBOUND_MEDIA_FETCH_TIMEOUT_MS);
    try {
        const resp = await fetch(normalized, {
            signal: controller.signal,
            headers: {
                "User-Agent": "OpenClawQQ/1.0",
            },
        });
        if (!resp.ok) throw new Error(`HTTP ${resp.status}`);

        const contentLength = Number(resp.headers.get("content-length") || "0");
        if (Number.isFinite(contentLength) && contentLength > maxBytes) {
            throw new Error(`remote attachment too large: ${contentLength}`);
        }

        const buffer = Buffer.from(await resp.arrayBuffer());
        if (buffer.byteLength > maxBytes) {
            throw new Error(`remote attachment too large after download: ${buffer.byteLength}`);
        }

        await fs.writeFile(cachedPath, buffer);
        return {
            path: cachedPath,
            mimeType: normalizeMimeTypeHint(resp.headers.get("content-type")) ?? mimeTypeHint,
        };
    } finally {
        clearTimeout(timer);
    }
}

function rememberImageHint(
    imageHints: string[],
    imageHintMeta: Map<string, { fileName?: string; mimeType?: string }>,
    hint: OneBotImageHint | undefined
) {
    const url = hint?.url?.trim();
    if (!url) return;
    if (!imageHints.includes(url)) imageHints.push(url);
    const current = imageHintMeta.get(url) ?? {};
    imageHintMeta.set(url, {
        fileName: current.fileName || hint?.fileName,
        mimeType: current.mimeType || hint?.mimeType,
    });
}

function extractImageHints(message: OneBotMessage | string | undefined, maxImages = 3): OneBotImageHint[] {
    const hints: OneBotImageHint[] = [];
    const seen = new Set<string>();

    const pushHint = (hint: OneBotImageHint | undefined) => {
        const url = hint?.url?.trim();
        if (!url || seen.has(url)) return;
        seen.add(url);
        hints.push(hint!);
    };

    if (Array.isArray(message)) {
        for (const segment of message) {
            if (segment.type !== "image") continue;
            const url = normalizeOneBotMediaUrlCandidate(segment.data?.url)
                ?? normalizeOneBotMediaUrlCandidate(segment.data?.file);
            if (!url) continue;
            const fileName = typeof segment.data?.file === "string" ? guessFileName(segment.data.file) : undefined;
            pushHint({
                url,
                fileName,
                mimeType: inferImageMimeType(fileName) ?? inferImageMimeType(url),
            });
            if (hints.length >= maxImages) break;
        }
    } else if (typeof message === "string") {
        const imageRegex = /\[CQ:image,([^\]]+)\]/g;
        let match: RegExpExecArray | null;
        while ((match = imageRegex.exec(message)) !== null) {
            const rawAttrs = match[1] || "";
            const urlMatch = rawAttrs.match(/(?:^|,)url=([^,\]]+)/);
            const fileMatch = rawAttrs.match(/(?:^|,)file=([^,\]]+)/);
            const url = normalizeOneBotMediaUrlCandidate(urlMatch?.[1])
                ?? normalizeOneBotMediaUrlCandidate(fileMatch?.[1]);
            if (!url) continue;
            const fileNameRaw = fileMatch?.[1] ? guessFileName(fileMatch[1].replace(/&amp;/g, "&")) : undefined;
            pushHint({
                url,
                fileName: fileNameRaw,
                mimeType: inferImageMimeType(fileNameRaw) ?? inferImageMimeType(url),
            });
            if (hints.length >= maxImages) break;
        }
    }

    return hints;
}

async function cacheOneBotImageLocally(
    url: string,
    meta?: { fileName?: string; mimeType?: string }
): Promise<{ path: string; mimeType: string } | null> {
    const normalized = normalizeOneBotMediaUrlCandidate(url);
    if (!normalized) return null;

    const mimeTypeHint = normalizeMimeTypeHint(meta?.mimeType)
        ?? inferImageMimeType(meta?.fileName)
        ?? inferImageMimeType(normalized)
        ?? DEFAULT_QQ_IMAGE_MIME;
    const extHint = inferImageExtension(meta?.fileName)
        ?? inferImageExtension(normalized)
        ?? IMAGE_MIME_TO_EXT.get(mimeTypeHint)
        ?? ".img";
    const cacheKey = `${normalized}|${meta?.fileName || ""}|${mimeTypeHint}`;
    const cachedPath = buildImageCachePath(cacheKey, extHint);

    try {
        await fs.access(cachedPath, fsConstants.R_OK);
        return { path: cachedPath, mimeType: mimeTypeHint };
    } catch { }

    await fs.mkdir(QQ_INBOUND_MEDIA_DIR, { recursive: true });

    const localPath = toLocalPathIfAny(normalized);
    if (localPath) {
        const stat = await fs.stat(localPath);
        if (stat.size > QQ_INBOUND_MEDIA_MAX_BYTES) {
            throw new Error(`local image too large: ${stat.size}`);
        }
        await fs.copyFile(localPath, cachedPath);
        return {
            path: cachedPath,
            mimeType: inferImageMimeType(localPath) ?? mimeTypeHint,
        };
    }

    if (/^base64:\/\//i.test(normalized)) {
        const buffer = Buffer.from(normalized.slice("base64://".length), "base64");
        if (buffer.byteLength > QQ_INBOUND_MEDIA_MAX_BYTES) {
            throw new Error(`base64 image too large: ${buffer.byteLength}`);
        }
        await fs.writeFile(cachedPath, buffer);
        return { path: cachedPath, mimeType: mimeTypeHint };
    }

    if (!/^https?:\/\//i.test(normalized)) return null;

    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), QQ_INBOUND_MEDIA_FETCH_TIMEOUT_MS);
    try {
        const resp = await fetch(normalized, {
            signal: controller.signal,
            headers: {
                "User-Agent": "OpenClawQQ/1.0",
            },
        });
        if (!resp.ok) throw new Error(`HTTP ${resp.status}`);

        const contentLength = Number(resp.headers.get("content-length") || "0");
        if (Number.isFinite(contentLength) && contentLength > QQ_INBOUND_MEDIA_MAX_BYTES) {
            throw new Error(`remote image too large: ${contentLength}`);
        }

        const buffer = Buffer.from(await resp.arrayBuffer());
        if (buffer.byteLength > QQ_INBOUND_MEDIA_MAX_BYTES) {
            throw new Error(`remote image too large after download: ${buffer.byteLength}`);
        }

        await fs.writeFile(cachedPath, buffer);
        return {
            path: cachedPath,
            mimeType: normalizeMimeTypeHint(resp.headers.get("content-type")) ?? mimeTypeHint,
        };
    } finally {
        clearTimeout(timer);
    }
}

async function cacheImageHintsLocally(
    imageUrls: string[],
    imageHintMeta: Map<string, { fileName?: string; mimeType?: string }>
): Promise<{ entries: InboundMediaEntry[]; failures: Array<{ url: string; error: string }> }> {
    const entries: InboundMediaEntry[] = [];
    const failures: Array<{ url: string; error: string }> = [];

    for (const url of imageUrls) {
        const normalizedUrl = normalizeOneBotMediaUrlCandidate(url);
        if (!normalizedUrl) continue;
        const meta = imageHintMeta.get(normalizedUrl);
        const mimeTypeHint = normalizeMimeTypeHint(meta?.mimeType)
            ?? inferImageMimeType(meta?.fileName)
            ?? inferImageMimeType(normalizedUrl)
            ?? DEFAULT_QQ_IMAGE_MIME;
        try {
            const cached = await cacheOneBotImageLocally(normalizedUrl, meta);
            if (cached?.path) {
                entries.push({
                    url: normalizedUrl,
                    path: cached.path,
                    type: cached.mimeType || mimeTypeHint,
                });
                continue;
            }
        } catch (err) {
            failures.push({ url: normalizedUrl, error: String(err) });
        }
        entries.push({
            url: normalizedUrl,
            type: mimeTypeHint,
        });
    }

    return { entries, failures };
}

function collectInboundMediaEntriesFromCtx(ctx: any): InboundMediaEntry[] {
    if (!ctx || typeof ctx !== "object") return [];
    const urls = Array.isArray(ctx.MediaUrls)
        ? ctx.MediaUrls
        : typeof ctx.MediaUrl === "string" && ctx.MediaUrl.trim()
            ? [ctx.MediaUrl]
            : [];
    const paths = Array.isArray(ctx.MediaPaths)
        ? ctx.MediaPaths
        : typeof ctx.MediaPath === "string" && ctx.MediaPath.trim()
            ? [ctx.MediaPath]
            : [];
    const types = Array.isArray(ctx.MediaTypes)
        ? ctx.MediaTypes
        : typeof ctx.MediaType === "string" && ctx.MediaType.trim()
            ? [ctx.MediaType]
            : [];

    const count = Math.max(urls.length, paths.length);
    const entries: InboundMediaEntry[] = [];
    for (let i = 0; i < count; i += 1) {
        const url = typeof urls[i] === "string" ? urls[i].trim() : "";
        const pathValue = typeof paths[i] === "string" ? paths[i].trim() : "";
        const type = typeof types[i] === "string" ? types[i].trim() : "";
        if (!url && !pathValue) continue;
        entries.push({
            ...(url ? { url } : {}),
            ...(pathValue ? { path: pathValue } : {}),
            type: type || DEFAULT_QQ_IMAGE_MIME,
        });
    }
    return entries;
}

export function buildInboundMediaPayloadFromEntries(entries: InboundMediaEntry[]): InboundMediaPayload {
    if (!entries.length) return {};
    const unique: InboundMediaEntry[] = [];
    const seen = new Set<string>();
    for (const entry of entries) {
        const url = entry.url?.trim();
        const pathValue = entry.path?.trim();
        if (!url && !pathValue) continue;
        const key = `${pathValue || ""}|${url || ""}`;
        if (seen.has(key)) continue;
        seen.add(key);
        unique.push({
            ...(url ? { url } : {}),
            ...(pathValue ? { path: pathValue } : {}),
            type: entry.type || DEFAULT_QQ_IMAGE_MIME,
        });
    }
    if (!unique.length) return {};

    const media: ChannelInboundMediaInput[] = unique.map((entry) => {
        const contentType = normalizeMimeTypeHint(entry.type) ?? DEFAULT_QQ_IMAGE_MIME;
        return {
            ...(entry.url ? { url: entry.url } : {}),
            ...(entry.path ? { path: entry.path } : {}),
            contentType,
            // OpenClaw classifies by kind first. Preserve GIF's real MIME while
            // routing animation through video_url instead of native image input.
            ...(contentType === "image/gif" ? { kind: "video" } : {}),
        };
    });
    const allHavePaths = unique.every((entry) => Boolean(entry.path));
    const mediaUrls = unique.map((entry) => entry.url || entry.path || "").filter(Boolean);
    const mediaTypes = unique.map((entry) => entry.type || DEFAULT_QQ_IMAGE_MIME);
    if (allHavePaths) {
        const mediaPaths = unique.map((entry) => entry.path!).filter(Boolean);
        return {
            media,
            MediaPath: mediaPaths[0],
            MediaUrl: mediaUrls[0] || mediaPaths[0],
            MediaType: mediaTypes[0],
            MediaPaths: mediaPaths,
            MediaUrls: mediaUrls.length === mediaPaths.length ? mediaUrls : mediaPaths,
            MediaTypes: mediaTypes,
        };
    }

    return {
        media,
        MediaUrl: mediaUrls[0],
        MediaType: mediaTypes[0],
        MediaUrls: mediaUrls,
        MediaTypes: mediaTypes,
    };
}

function parseOneBotFileSize(value: unknown): number | undefined {
    if (typeof value === "number" && Number.isFinite(value)) return Math.trunc(value);
    if (typeof value === "string" && /^\d+$/.test(value.trim())) return Number.parseInt(value.trim(), 10);
    return undefined;
}

function attachmentHintToInboundMediaEntry(hint: QQInboundAttachmentHint): InboundMediaEntry | null {
    const url = hint.url?.trim();
    const pathValue = hint.localPath?.trim();
    if (!url && !pathValue) return null;
    return {
        ...(url ? { url } : {}),
        ...(pathValue ? { path: pathValue } : {}),
        type: hint.mimeType || inferGenericMimeType(hint.name) || DEFAULT_QQ_BINARY_MIME,
    };
}

function collectAttachmentMediaEntries(hints: QQInboundAttachmentHint[], opts?: { includeFiles?: boolean }): InboundMediaEntry[] {
    const entries: InboundMediaEntry[] = [];
    for (const hint of hints) {
        // Generic QQ files (txt/pdf/zip/etc.) must stay metadata-only in Body.
        // If we put their local path into MediaPath, OpenClaw's runtime may auto-read
        // text-like files into the model context, which lets arbitrary file contents
        // pollute instructions. Users can still ask us to read local_path explicitly.
        if (hint.kind === "file" && opts?.includeFiles !== true) continue;
        const entry = attachmentHintToInboundMediaEntry(hint);
        if (entry) entries.push(entry);
    }
    return entries;
}

function rememberAttachmentHint(hints: QQInboundAttachmentHint[], hint: QQInboundAttachmentHint | null | undefined): void {
    if (!hint) return;
    const nextKey = `${hint.kind}|${hint.localPath || hint.url || hint.fileId || hint.name}`;
    if (hints.some((item) => `${item.kind}|${item.localPath || item.url || item.fileId || item.name}` === nextKey)) return;
    hints.push(hint);
}

function unwrapOneBotActionData(info: any): any {
    if (info && typeof info === "object" && info.data && typeof info.data === "object") return info.data;
    return info;
}

async function resolveOneBotFileUrl(
    client: OneBotClient,
    segment: any,
    opts?: { groupId?: number; userId?: number }
): Promise<string | undefined> {
    if (!segment || String(segment?.type || "").toLowerCase() !== "file") return undefined;

    const existing = normalizeOneBotMediaUrlCandidate(segment?.data?.url)
        ?? normalizeOneBotMediaUrlCandidate(segment?.data?.file);
    if (existing && /^https?:\/\//i.test(existing)) {
        if (!segment.data?.url) segment.data.url = existing;
        return existing;
    }

    const fileIdCandidate = segment?.data?.file_id ?? segment?.data?.fileUuid ?? segment?.data?.file_uuid;
    const fileId = fileIdCandidate !== undefined && fileIdCandidate !== null ? String(fileIdCandidate).trim() : "";
    if (!fileId) return existing;

    if (opts?.groupId !== undefined) {
        try {
            const info = unwrapOneBotActionData(await (client as any).sendWithResponse("get_group_file_url", {
                group_id: opts.groupId,
                file_id: fileId,
                ...(segment.data?.busid !== undefined ? { busid: segment.data.busid } : {}),
            }));
            const resolved = normalizeOneBotMediaUrlCandidate(info?.url) ?? normalizeOneBotMediaUrlCandidate(info?.file);
            if (resolved) {
                segment.data.url = resolved;
                if (!segment.data.name && (info?.file_name || info?.name)) segment.data.name = info.file_name || info.name;
                return resolved;
            }
        } catch (err) {
            console.warn(`[QQ] Failed to resolve group file URL: ${String(err)}`);
        }
    }

    try {
        const info = unwrapOneBotActionData(await (client as any).sendWithResponse("get_private_file_url", {
            file_id: fileId,
            ...(opts?.userId !== undefined ? { user_id: opts.userId } : {}),
        }));
        const resolved = normalizeOneBotMediaUrlCandidate(info?.url) ?? normalizeOneBotMediaUrlCandidate(info?.file);
        if (resolved) {
            segment.data.url = resolved;
            if (!segment.data.name && (info?.file_name || info?.name)) segment.data.name = info.file_name || info.name;
            return resolved;
        }
    } catch (err) {
        console.warn(`[QQ] Failed to resolve private file URL: ${String(err)}`);
    }

    return existing;
}

async function resolveOneBotImageUrl(client: OneBotClient, segment: any): Promise<string | undefined> {
    if (!segment || String(segment?.type || "").toLowerCase() !== "image") return undefined;

    const directUrl = normalizeOneBotMediaUrlCandidate(segment?.data?.url)
        ?? normalizeOneBotMediaUrlCandidate(segment?.data?.file);
    if (directUrl) {
        if (!segment?.data?.url) segment.data.url = directUrl;
        return directUrl;
    }

    const fileRef = typeof segment?.data?.file === "string" ? segment.data.file.trim() : "";
    if (!fileRef) return undefined;

    try {
        const info = await (client as any).sendWithResponse("get_image", { file: fileRef });
        const resolved = normalizeOneBotMediaUrlCandidate(info?.url) ?? normalizeOneBotMediaUrlCandidate(info?.file);
        if (resolved) {
            segment.data.url = resolved;
            return resolved;
        }
    } catch (err) {
        console.warn(`[QQ] Failed to resolve image URL via get_image: ${String(err)}`);
    }

    return undefined;
}

async function hydrateOneBotMessageMedia(
    client: OneBotClient,
    message: OneBotMessage | string | undefined,
    opts?: { groupId?: number; userId?: number }
): Promise<void> {
    if (!Array.isArray(message)) return;

    for (const segment of message as any[]) {
        const segType = String(segment?.type || "").toLowerCase();
        if (segType === "image") {
            await resolveOneBotImageUrl(client, segment);
            continue;
        }
        if (segType === "video" && !segment?.data?.url) {
            const resolved = normalizeOneBotMediaUrlCandidate(segment?.data?.file)
                ?? normalizeOneBotMediaUrlCandidate(segment?.data?.path);
            if (resolved) segment.data.url = resolved;
            continue;
        }
        if (segType === "file" && !segment?.data?.url) {
            await resolveOneBotFileUrl(client, segment, opts);
        }
    }
}

async function collectFileHintFromOneBotSegment(
    client: OneBotClient,
    segment: any,
    opts?: { groupId?: number; userId?: number }
): Promise<QQInboundAttachmentHint | null> {
    if (!segment || String(segment?.type || "").toLowerCase() !== "file") return null;

    if (!segment.data?.url) await resolveOneBotFileUrl(client, segment, opts);

    const fileName = segment.data?.name || segment.data?.file_name || segment.data?.file || "未命名";
    const fileId = segment.data?.file_id ? String(segment.data.file_id) : undefined;
    const busid = segment.data?.busid !== undefined ? String(segment.data.busid) : undefined;
    const fileUrl = typeof segment.data?.url === "string" ? segment.data.url : undefined;
    const parsedSize = parseOneBotFileSize(segment.data?.file_size);
    let mimeType = inferGenericMimeType(fileName) ?? DEFAULT_QQ_BINARY_MIME;
    let localPath: string | undefined;
    if (fileUrl) {
        try {
            const cached = await cacheInboundAttachmentLocally(fileUrl, { fileName, mimeType });
            if (cached?.path) {
                localPath = cached.path;
                mimeType = cached.mimeType || mimeType;
            }
        } catch (err) {
            console.warn(`[QQ] Failed to cache inbound file: ${String(err)}`);
        }
    }

    return {
        kind: "file",
        name: fileName,
        ...(fileUrl ? { url: fileUrl } : {}),
        ...(localPath ? { localPath } : {}),
        ...(fileId ? { fileId } : {}),
        ...(busid ? { busid } : {}),
        ...(parsedSize !== undefined ? { size: parsedSize } : {}),
        ...(mimeType ? { mimeType } : {}),
    };
}

async function collectVideoHintFromOneBotSegment(segment: any): Promise<QQInboundAttachmentHint | null> {
    if (!segment || String(segment?.type || "").toLowerCase() !== "video") return null;

    const candidates = [
        normalizeOneBotMediaUrlCandidate(segment.data?.url),
        normalizeOneBotMediaUrlCandidate(segment.data?.file),
        normalizeOneBotMediaUrlCandidate(segment.data?.path),
    ].filter((value): value is string => Boolean(value));
    const videoUrl = candidates.find((value) => /^https?:\/\//i.test(value) || /^base64:\/\//i.test(value) || /^file:\/\//i.test(value));
    const fileName = guessFileName(
        typeof segment.data?.name === "string"
            ? segment.data.name
            : typeof segment.data?.file === "string"
                ? segment.data.file
                : typeof segment.data?.path === "string"
                    ? segment.data.path
                    : videoUrl || "video.mp4"
    );
    const parsedSize = parseOneBotFileSize(segment.data?.file_size);
    let mimeType = inferGenericMimeType(fileName) ?? inferGenericMimeType(videoUrl) ?? "video/mp4";
    let localPath: string | undefined;

    if (videoUrl) {
        try {
            const cached = await cacheInboundAttachmentLocally(videoUrl, { fileName, mimeType }, QQ_INBOUND_VIDEO_MAX_BYTES);
            if (cached?.path) {
                localPath = cached.path;
                mimeType = cached.mimeType || mimeType;
            }
        } catch (err) {
            console.warn(`[QQ] Failed to cache inbound video: ${String(err)}`);
        }
    }

    return {
        kind: "video",
        name: fileName,
        ...(videoUrl ? { url: videoUrl } : {}),
        ...(localPath ? { localPath } : {}),
        ...(parsedSize !== undefined ? { size: parsedSize } : {}),
        ...(mimeType ? { mimeType } : {}),
    };
}

async function collectAudioHintFromOneBotSegment(segment: any): Promise<QQInboundAttachmentHint | null> {
    if (!segment || String(segment?.type || "").toLowerCase() !== "record") return null;

    const candidates = [
        normalizeOneBotMediaUrlCandidate(segment.data?.url),
        normalizeOneBotMediaUrlCandidate(segment.data?.file),
        normalizeOneBotMediaUrlCandidate(segment.data?.path),
    ].filter((value): value is string => Boolean(value));
    const audioUrl = candidates.find((value) => /^https?:\/\//i.test(value) || /^base64:\/\//i.test(value) || (/^file:\/\//i.test(value) && !/^file:\/\/\/app\//i.test(value)));
    const fileName = guessFileName(
        typeof segment.data?.file === "string"
            ? segment.data.file
            : typeof segment.data?.path === "string"
                ? segment.data.path
                : audioUrl || "voice.amr"
    );
    const parsedSize = parseOneBotFileSize(segment.data?.file_size);
    let mimeType = inferGenericMimeType(fileName) ?? "audio/amr";
    let localPath: string | undefined;
    if (audioUrl) {
        try {
            const cached = await cacheInboundAttachmentLocally(audioUrl, { fileName, mimeType });
            if (cached?.path) {
                localPath = cached.path;
                mimeType = cached.mimeType || mimeType;
            }
        } catch (err) {
            console.warn(`[QQ] Failed to cache inbound audio: ${String(err)}`);
        }
    }

    return {
        kind: "audio",
        name: fileName,
        ...(audioUrl ? { url: audioUrl } : {}),
        ...(localPath ? { localPath } : {}),
        ...(parsedSize !== undefined ? { size: parsedSize } : {}),
        ...(mimeType ? { mimeType } : {}),
    };
}

function extractImageUrls(message: OneBotMessage | string | undefined, maxImages = 3): string[] {
    return extractImageHints(message, maxImages).map((hint) => hint.url);
}

function cleanCQCodes(text: string | undefined): string {
    if (!text) return "";

    let result = text;
    const imageUrls: string[] = [];

    // Match both url= and file= if they look like URLs
    const imageRegex = /\[CQ:image,[^\]]*(?:url|file)=([^,\]]+)[^\]]*\]/g;
    let match;
    while ((match = imageRegex.exec(text)) !== null) {
        const val = normalizeOneBotMediaUrlCandidate(match[1]);
        if (val) {
            imageUrls.push(val);
        }
    }

    result = result.replace(/\[CQ:face,id=(\d+)\]/g, "[表情]");

    result = result.replace(/\[CQ:[^\]]+\]/g, (match) => {
        if (match.startsWith("[CQ:image")) {
            return "[图片]";
        }
        if (match.startsWith("[CQ:video")) {
            return "[视频]";
        }
        if (match.startsWith("[CQ:record")) {
            return "[语音]";
        }
        if (match.startsWith("[CQ:file")) {
            const nameMatch = match.match(/(?:^|,)(?:name|file)=([^,\]]+)/);
            const name = nameMatch?.[1] ? nameMatch[1].replace(/&amp;/g, "&") : "文件";
            return `[文件:${name}]`;
        }
        return "";
    });

    result = result.replace(/\s+/g, " ").trim();

    if (imageUrls.length > 0) {
        result = result ? `${result} [图片: ${imageUrls.join(", ")}]` : `[图片: ${imageUrls.join(", ")}]`;
    }

    return result;
}

function splitLongText(input: string, maxLength = 2800): string[] {
    const text = (input || "").trim();
    if (!text) return [];
    if (text.length <= maxLength) return [text];
    const chunks: string[] = [];
    let rest = text;
    while (rest.length > maxLength) {
        let cut = rest.lastIndexOf("\n", maxLength);
        if (cut < Math.floor(maxLength * 0.5)) cut = maxLength;
        chunks.push(rest.slice(0, cut));
        rest = rest.slice(cut).trimStart();
    }
    if (rest) chunks.push(rest);
    return chunks;
}

async function grokDrawDirect(prompt: string): Promise<{ ok: true; url: string } | { ok: false; error: string }> {
    const p = (prompt || "").trim();
    if (!p) return { ok: false, error: "缺少提示词。用法: /grok_draw <提示词>" };

    const baseUrl = (process.env.GROK2API_BASE_URL || "http://127.0.0.1:18001/v1").replace(/\/+$/, "");
    const apiKey = process.env.GROK2API_KEY || "grok2api";

    try {
        const resp = await fetch(`${baseUrl}/images/generations`, {
            method: "POST",
            headers: {
                "Authorization": `Bearer ${apiKey}`,
                "Content-Type": "application/json",
            },
            body: JSON.stringify({
                model: "grok-imagine-1.0",
                prompt: p,
                n: 1,
                size: "1024x1024",
            }),
        });

        if (!resp.ok) {
            const text = await resp.text().catch(() => "");
            return { ok: false, error: `Grok API 错误: HTTP ${resp.status}${text ? ` | ${text.slice(0, 300)}` : ""}` };
        }

        const data = await resp.json().catch(() => null) as any;
        const url = typeof data?.data?.[0]?.url === "string" ? data.data[0].url.trim() : "";
        if (!url) return { ok: false, error: "Grok 返回中没有图片 URL" };
        return { ok: true, url };
    } catch (err) {
        return { ok: false, error: `调用 Grok 失败: ${String(err)}` };
    }
}

function buildQQReplyConfig(cfg: OpenClawConfig, config: QQConfig): OpenClawConfig {
    const blockStreaming = config.blockStreaming ?? true;
    const blockStreamingBreak = config.blockStreamingBreak ?? "message_end";

    return {
        ...cfg,
        agents: {
            ...cfg.agents,
            defaults: {
                ...cfg.agents?.defaults,
                blockStreamingDefault: blockStreaming ? "on" : "off",
                blockStreamingBreak,
            },
        },
        channels: {
            ...cfg.channels,
            qq: {
                ...((cfg.channels?.qq as Record<string, unknown> | undefined) ?? {}),
                blockStreaming,
            },
        },
    };
}

function buildModelProbeUrls(rawBaseUrl: string): string[] {
    const out: string[] = [];
    const baseUrl = (rawBaseUrl || "").trim().replace(/\/+$/, "");
    if (!baseUrl) return out;
    out.push(`${baseUrl}/models`);
    try {
        const url = new URL(baseUrl);
        const origin = url.origin;
        const path = url.pathname.replace(/\/+$/, "");
        out.push(`${origin}/v1/models`);
        if (/\/codex\/v1$/i.test(path)) out.push(`${origin}${path.replace(/\/codex\/v1$/i, "/v1")}/models`);
        if (/\/v1$/i.test(path)) out.push(`${origin}${path}/models`);
    } catch { }
    return [...new Set(out)];
}

async function fetchProviderModelIdsDynamic(baseUrl: string, apiKey?: string): Promise<{ ids: string[]; source: string } | null> {
    const probeUrls = buildModelProbeUrls(baseUrl);
    for (const url of probeUrls) {
        try {
            const headers: Record<string, string> = {};
            if (apiKey && apiKey.trim()) headers.Authorization = `Bearer ${apiKey.trim()}`;
            const resp = await fetch(url, { method: "GET", headers });
            if (!resp.ok) continue;
            const text = await resp.text();
            const data = JSON.parse(text) as any;
            const arr = Array.isArray(data?.data) ? data.data : Array.isArray(data) ? data : [];
            const ids: string[] = arr
                .map((item: any) => (typeof item?.id === "string" ? item.id.trim() : ""))
                .filter((id: string) => Boolean(id));
            if (ids.length > 0) {
                const uniqueIds: string[] = [];
                for (const id of ids) {
                    if (!uniqueIds.includes(id)) uniqueIds.push(id);
                }
                return { ids: uniqueIds, source: url };
            }
        } catch { }
    }
    return null;
}

async function buildModelCatalogText(enableDynamicLookup: boolean): Promise<string> {
    const home = process.env.HOME || process.env.USERPROFILE || "";
    const candidates = [
        process.env.OPENCLAW_CONFIG,
        process.env.OPENCLAW_CONFIG_PATH,
        home ? path.join(home, ".openclaw", "openclaw.json") : "",
    ].filter((value): value is string => Boolean(value && value.trim()));

    let parsed: any = null;
    let usedPath = "";
    for (const cfgPath of candidates) {
        try {
            const raw = await fs.readFile(cfgPath, "utf-8");
            parsed = JSON.parse(raw);
            usedPath = cfgPath;
            break;
        } catch { }
    }

    if (!parsed) {
        return "[OpenClawd QQ]\n无法读取模型配置文件。请在服务器执行：openclaw status";
    }

    const providers = parsed?.models?.providers as Record<string, any> | undefined;
    const currentModel =
        (typeof parsed?.agents?.defaults?.model?.primary === "string" && parsed.agents.defaults.model.primary.trim())
        || (typeof parsed?.agent?.model === "string" && parsed.agent.model.trim())
        || "unknown";
    if (!providers || typeof providers !== "object") {
        return `[OpenClawd QQ]\nCurrent: ${currentModel}\n未找到 models.providers 配置。`;
    }

    const lines: string[] = [`[OpenClawd QQ]`, `Current: ${currentModel}`, `Providers:`];
    let index = 1;
    for (const [providerName, providerValue] of Object.entries(providers)) {
        const cfgModels = Array.isArray((providerValue as any)?.models) ? (providerValue as any).models : [];
        const cfgModelIds = cfgModels
            .map((model: any) => (typeof model?.id === "string" ? model.id.trim() : ""))
            .filter((id: string) => Boolean(id));
        const baseUrl = typeof (providerValue as any)?.baseUrl === "string" ? (providerValue as any).baseUrl.trim() : "";
        const apiKey = typeof (providerValue as any)?.apiKey === "string" ? (providerValue as any).apiKey : "";
        const dynamic = enableDynamicLookup && baseUrl ? await fetchProviderModelIdsDynamic(baseUrl, apiKey) : null;
        const modelIds = dynamic?.ids ?? cfgModelIds;
        const source = dynamic ? `dynamic: ${dynamic.source}` : "config";
        lines.push(`- ${providerName} (${modelIds.length}) [${source}]`);
        for (const modelId of modelIds) {
            lines.push(`  ${index}. ${providerName}/${modelId}`);
            index += 1;
        }
    }
    lines.push(`Config: ${usedPath}`);
    return lines.join("\n");
}


function getReplyMessageId(message: OneBotMessage | string | undefined, rawMessage?: string, extra?: any): string | null {
    if (message && typeof message !== "string") {
        for (const segment of message as any[]) {
            const segType = String(segment?.type || "").toLowerCase();
            if (segType !== "reply") continue;
            const idCandidate = segment?.data?.id ?? segment?.data?.message_id ?? segment?.data?.reply;
            const id = typeof idCandidate === "number" ? String(idCandidate) : String(idCandidate || "").trim();
            if (id && /^-?\d+$/.test(id)) return id;
        }
    }
    if (rawMessage) {
        const match = rawMessage.match(/\[CQ:reply,id=(\d+)\]/);
        if (match) return match[1];
    }
    const candidates = [
        extra?.reply?.message_id,
        extra?.reply?.id,
        extra?.source?.message_id,
        extra?.source?.id,
        extra?.quoted_message_id,
        extra?.quote_id,
    ];
    for (const c of candidates) {
        const id = typeof c === "number" ? String(c) : (typeof c === "string" ? c.trim() : "");
        if (id && /^-?\d+$/.test(id)) return id;
    }
    return null;
}

type LayerSegmentContext = {
    text: string;
    images: string[];
    files: Array<{ name: string; url?: string; fileId?: string; busid?: string; size?: number }>;
};

function oneBotPayloadData(payload: any): any {
    if (payload && typeof payload === "object" && payload.data && typeof payload.data === "object") return payload.data;
    return payload;
}

function extractMessageLikeFromPayload(payload: any): OneBotMessage | string | undefined {
    const data = oneBotPayloadData(payload);
    const candidates = [data?.message, data?.content, data?.raw_message, data?.rawMessage];
    for (const c of candidates) {
        if (Array.isArray(c) || typeof c === "string") return c as any;
    }
    return undefined;
}

function extractForwardNodeList(payload: any): any[] {
    const data = oneBotPayloadData(payload);
    const nodes = data?.messages ?? data?.message ?? data?.nodes ?? data?.nodeList;
    return Array.isArray(nodes) ? nodes : [];
}

function truncateWithEllipsis(text: string, maxChars: number): string {
    if (maxChars <= 0) return "";
    if (text.length <= maxChars) return text;
    return `${text.slice(0, Math.max(0, maxChars - 1))}…`;
}

function collectForwardIdsFromMessage(message: OneBotMessage | string | undefined): string[] {
    const ids: string[] = [];
    if (Array.isArray(message)) {
        for (const seg of message as any[]) {
            const segType = String(seg?.type || "").toLowerCase();
            if (!["forward", "forward_msg", "nodes"].includes(segType)) continue;
            const fid = seg?.data?.id ?? seg?.data?.message_id ?? seg?.data?.forward_id;
            if (fid !== undefined && fid !== null) ids.push(String(fid).trim());
        }
    } else if (typeof message === "string" && message) {
        const patterns = [
            /\[CQ:forward,id=([^,\]]+)\]/g,
            /\[CQ:forward_msg,id=([^,\]]+)\]/g,
            /\[CQ:forward,message_id=([^,\]]+)\]/g,
            /\[CQ:nodes,id=([^,\]]+)\]/g,
        ];
        for (const re of patterns) {
            let m: RegExpExecArray | null;
            while ((m = re.exec(message)) !== null) {
                if (m[1]) ids.push(String(m[1]).trim());
            }
        }
    }
    return ids.filter(Boolean);
}

function collectForwardIdsFromCandidates(...messages: Array<OneBotMessage | string | undefined>): string[] {
    const unique = new Set<string>();
    for (const message of messages) {
        for (const id of collectForwardIdsFromMessage(message)) {
            unique.add(id);
        }
    }
    return Array.from(unique);
}

// ── OneBot `json` segment (QQ mini-program / share card) summarizing ──────────
// These cards used to render as a bare " [卡片]" placeholder, hiding the only
// human-readable text the card carries (prompt / title / desc). These helpers run
// on the inbound path for EVERY message, so they never throw and never emit raw
// JSON — worst case they degrade to the legacy " [卡片]".
const CARD_SUMMARY_MAX_CHARS = 60;
// Keys that never hold display text (links, digests, ids, version strings...).
const CARD_JUNK_KEY_RE = /(url|uri|md5|sha1|sha256|token|secret|icon|pic|image|img|avatar|path|app$|appid|appkey|bundleid|package|packet|signature|ver$|version|id$|_id$|time|stamp|size|width|height|type$|flag$|style|category|preview|source|platform|uin|qq$)/i;
const CARD_TEXTISH_KEY_RE = /(title|desc|brief|text|content|summary|prompt|note|msg|message|name|subject|topic|intro|describe)/i;

function normalizeCardText(raw: string): string {
    // strip control chars / zero-width noise, collapse all whitespace onto one line
    return raw
        .replace(/[\u200b\u200c\u200d\u2060\ufeff]/g, "")
        .replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f]/g, "")
        .replace(/\s+/g, " ")
        .trim();
}

function capCardText(text: string): string {
    const chars = Array.from(text);
    if (chars.length <= CARD_SUMMARY_MAX_CHARS) return text;
    return `${chars.slice(0, CARD_SUMMARY_MAX_CHARS).join("")}…`;
}

function isPlausibleCardText(value: string): boolean {
    const text = normalizeCardText(value);
    if (!text) return false;
    if (text.length > 512) return false; // blobs are not display strings
    if (/^[\s\-+.,:%\d]+$/.test(text)) return false; // pure numbers / punctuation
    if (/^[{[]/.test(text)) return false; // raw JSON, never useful as-is
    const withoutUrls = text.replace(/(?:https?|ftp|qq|weixin|mailto):\/\/\S+/gi, "").replace(/\s+/g, " ").trim();
    if (!withoutUrls) return false; // URL-only value
    if (/^data:[^,]*,?$/.test(withoutUrls)) return false;
    return true;
}

function parseCardJsonOnce(raw: unknown): unknown {
    if (typeof raw !== "string") return raw;
    const text = raw.trim();
    if (!text || !/^[{[]/.test(text)) return undefined;
    try {
        return JSON.parse(text);
    } catch {
        return undefined;
    }
}

function cardCandidateTier(key: string): number {
    const k = key.toLowerCase();
    if (k === "prompt") return 0;
    if (k === "summary") return 1;
    if (k === "title" || k === "titletext" || k === "title_text") return 2;
    if (k === "desc" || k === "brief" || k === "desct" || k === "describe" || k === "description") return 3;
    if (CARD_JUNK_KEY_RE.test(k)) return 90;
    if (CARD_TEXTISH_KEY_RE.test(k)) return 4;
    return 5;
}

function collectCardStrings(
    node: unknown,
    depth: number,
    nestedParsed: boolean,
    visited: Set<unknown>,
    found: Array<{ tier: number; depth: number; order: number; text: string }>,
    counter: { n: number },
): void {
    if (depth > 4 || node === null || node === undefined) return;
    if (typeof node === "string") {
        // exactly one second-level parse: a field that is itself a JSON string
        if (!nestedParsed && /^[{[]/.test(node.trim())) {
            const decoded = parseCardJsonOnce(node);
            if (decoded && typeof decoded === "object") {
                collectCardStrings(decoded, depth + 1, true, visited, found, counter);
            }
        }
        return;
    }
    if (typeof node !== "object") return;
    if (visited.has(node)) return; // cycle guard
    visited.add(node);
    if (Array.isArray(node)) {
        for (const item of node) collectCardStrings(item, depth + 1, nestedParsed, visited, found, counter);
        return;
    }
    for (const [key, value] of Object.entries(node as Record<string, unknown>)) {
        if (typeof value === "string") {
            const text = normalizeCardText(value);
            const tier = cardCandidateTier(key);
            if (text && tier < 90 && isPlausibleCardText(value)) {
                found.push({ tier, depth, order: counter.n++, text });
            }
            if (!nestedParsed && /^[{[]/.test(value.trim())) {
                const decoded = parseCardJsonOnce(value);
                if (decoded && typeof decoded === "object") {
                    collectCardStrings(decoded, depth + 1, true, visited, found, counter);
                }
            }
            continue;
        }
        collectCardStrings(value, depth + 1, nestedParsed, visited, found, counter);
    }
}

function cardSummaryFromJsonSegment(seg: { data?: Record<string, unknown> } | undefined): string {
    const data = seg?.data;
    if (!data || typeof data !== "object") return "";
    // the payload lives in data.content (sometimes data.data); fall back to data itself
    let decoded = parseCardJsonOnce(data.content ?? data.data) as unknown;
    if (!decoded || typeof decoded !== "object") decoded = data;
    const found: Array<{ tier: number; depth: number; order: number; text: string }> = [];
    collectCardStrings(decoded, 0, false, new Set<unknown>(), found, { n: 0 });
    if (!found.length) return "";
    found.sort((a, b) => (a.tier - b.tier) || (a.depth - b.depth) || (a.order - b.order));
    return capCardText(found[0].text);
}

/** Render a OneBot `json` segment as " [卡片:<summary>]", or legacy " [卡片]" when nothing usable. Never throws. */
export function summarizeOneBotJsonCardSegment(seg: { data?: Record<string, unknown> } | undefined): string {
    try {
        const summary = cardSummaryFromJsonSegment(seg);
        return summary ? ` [卡片:${summary}]` : " [卡片]";
    } catch {
        return " [卡片]";
    }
}

function summarizeOneBotSegments(message: OneBotMessage | string | undefined, maxChars: number): LayerSegmentContext {
    const images = extractImageUrls(message, 5);
    const files: Array<{ name: string; url?: string; fileId?: string; busid?: string; size?: number }> = [];
    let text = "";
    if (typeof message === "string") {
        text = cleanCQCodes(message);
    } else if (Array.isArray(message)) {
        for (const seg of message) {
            if (seg.type === "text") text += seg.data?.text || "";
            else if (seg.type === "at") text += ` @${seg.data?.qq || "unknown"} `;
            else if (seg.type === "record") text += ` [语音${seg.data?.text ? `:${seg.data.text}` : ""}]`;
            else if (seg.type === "image") text += " [图片]";
            else if (seg.type === "video") text += seg.data?.url ? ` [视频:${seg.data.url}]` : " [视频]";
            else if (seg.type === "json") text += summarizeOneBotJsonCardSegment(seg);
            else if (seg.type === "file") {
                const fileName = seg.data?.name || seg.data?.file || "未命名";
                text += ` [文件:${fileName}]`;
                files.push({
                    name: fileName,
                    ...(typeof seg.data?.url === "string" ? { url: seg.data.url } : {}),
                    ...(seg.data?.file_id ? { fileId: String(seg.data.file_id) } : {}),
                    ...(seg.data?.busid !== undefined ? { busid: String(seg.data.busid) } : {}),
                    ...(parseOneBotFileSize(seg.data?.file_size) !== undefined ? { size: parseOneBotFileSize(seg.data?.file_size)! } : {}),
                });
            } else if (seg.type === "forward" && seg.data?.id) {
                text += ` [转发:${seg.data.id}]`;
            } else if (seg.type === "reply" && seg.data?.id) {
                text += ` [引用:${seg.data.id}]`;
            }
        }
        text = cleanCQCodes(text);
    }
    return { text: truncateWithEllipsis(text, maxChars), images, files };
}

async function buildReplyForwardContextBlock(opts: {
    client: OneBotClient;
    rootEvent: any;
    repliedMsg: any;
    cfg: QQConfig;
}): Promise<{ block: string; imageUrls: string[] }> {
    const { client, rootEvent, repliedMsg, cfg } = opts;
    if (!cfg.enrichReplyForwardContext) return { block: "", imageUrls: [] };
    const debugLayerTrace = cfg.debugLayerTrace === true;

    const maxReplyLayers = Math.max(0, Math.trunc(cfg.maxReplyLayers ?? 5));
    const maxForwardLayers = Math.max(0, Math.trunc(cfg.maxForwardLayers ?? 5));
    const maxForwardMessagesPerLayer = Math.max(1, Math.trunc(cfg.maxForwardMessagesPerLayer ?? 8));
    const maxCharsPerLayer = Math.max(100, Math.trunc(cfg.maxCharsPerLayer ?? 900));
    const maxTotalContextChars = Math.max(300, Math.trunc(cfg.maxTotalContextChars ?? 3000));
    const includeSenderInLayers = cfg.includeSenderInLayers !== false;
    const includeCurrentOutline = cfg.includeCurrentOutline !== false;

    const lines: string[] = [];
    const layeredImages = new Set<string>();
    let usedChars = 0;
    const pushLine = (line: string) => {
        if (!line) return;
        if (usedChars >= maxTotalContextChars) return;
        const remaining = maxTotalContextChars - usedChars;
        const safe = truncateWithEllipsis(line, remaining);
        if (!safe) return;
        lines.push(safe);
        usedChars += safe.length + 1;
    };

    const seenForwardIds = new Set<string>();
    const forwardQueue: Array<{ id: string; depth: number; layerTag: string }> = [];
    const enqueueForwardId = (id: string | undefined | null, depth: number, layerTag: string) => {
        const fid = String(id || "").trim();
        if (!fid || seenForwardIds.has(fid) || depth > maxForwardLayers) return;
        seenForwardIds.add(fid);
        forwardQueue.push({ id: fid, depth, layerTag });
    };

    const collectAndEnqueueForwards = (
        depth: number,
        layerTag: string,
        ...messages: Array<OneBotMessage | string | undefined>
    ) => {
        const fids = collectForwardIdsFromCandidates(...messages);
        if (debugLayerTrace && fids.length > 0) {
            console.log(`[QQLayerTrace] enqueue forward ids depth=${depth} tag=${layerTag} ids=${fids.join(",")}`);
        }
        for (const fid of fids) {
            enqueueForwardId(fid, depth, layerTag);
        }
    };

    if (includeCurrentOutline) {
        await hydrateOneBotMessageMedia(client, rootEvent.message, { groupId: rootEvent?.group_id });
        const current = summarizeOneBotSegments(rootEvent.message, maxCharsPerLayer);
        for (const u of current.images) layeredImages.add(u);
        pushLine(`[Layer 0][current] ${current.text || "(空文本)"}`);
        collectAndEnqueueForwards(1, "forward", rootEvent.message, rootEvent.raw_message);
    }

    const seenReplyIds = new Set<string>();
    let cursor = repliedMsg;
    for (let i = 1; i <= maxReplyLayers && cursor; i += 1) {
        if (debugLayerTrace) {
            const mlike = extractMessageLikeFromPayload(cursor);
            const mtype = Array.isArray(mlike) ? "array" : typeof mlike;
            console.log(`[QQLayerTrace] reply layer=${i} hasCursor=true messageLikeType=${mtype}`);
        }
        const senderName = cursor?.sender?.nickname || cursor?.sender?.card || cursor?.sender?.user_id || "unknown";
        const msgBody = extractMessageLikeFromPayload(cursor) ?? (Array.isArray(cursor?.message) ? cursor.message : cursor?.raw_message);
        await hydrateOneBotMessageMedia(client, msgBody, { groupId: cursor?.group_id ?? rootEvent?.group_id });
        const summarized = summarizeOneBotSegments(msgBody, maxCharsPerLayer);
        for (const u of summarized.images) layeredImages.add(u);
        const prefix = includeSenderInLayers ? `[Layer ${i}][reply][from:${senderName}]` : `[Layer ${i}][reply]`;
        pushLine(`${prefix} ${summarized.text || "(空文本)"}`);

        collectAndEnqueueForwards(1, "forward-in-reply", msgBody, cursor?.raw_message, oneBotPayloadData(cursor)?.raw_message);

        const nextReplyId = getReplyMessageId(extractMessageLikeFromPayload(cursor), cursor?.raw_message, oneBotPayloadData(cursor));
        if (debugLayerTrace) console.log(`[QQLayerTrace] reply layer=${i} nextReplyId=${nextReplyId || ""}`);
        if (!nextReplyId || seenReplyIds.has(nextReplyId)) break;
        seenReplyIds.add(nextReplyId);
        try {
            cursor = await client.getMsg(nextReplyId);
            if (debugLayerTrace) console.log(`[QQLayerTrace] get_msg ok id=${nextReplyId}`);
        } catch (err) {
            if (debugLayerTrace) console.warn(`[QQLayerTrace] get_msg failed id=${nextReplyId} err=${String(err)}`);
            break;
        }
    }

    while (forwardQueue.length > 0) {
        const item = forwardQueue.shift()!;
        if (item.depth > maxForwardLayers) continue;
        if (debugLayerTrace) console.log(`[QQLayerTrace] dequeue forward id=${item.id} depth=${item.depth} tag=${item.layerTag}`);
        try {
            const forwardData = await client.getForwardMsg(item.id);
            if (debugLayerTrace) console.log(`[QQLayerTrace] get_forward_msg ok id=${item.id}`);
            const allNodes = extractForwardNodeList(forwardData);
            if (debugLayerTrace) console.log(`[QQLayerTrace] forward id=${item.id} nodes=${allNodes.length}`);
            const messages = allNodes.slice(0, maxForwardMessagesPerLayer);
            let idx = 0;
            for (const m of messages) {
                idx += 1;
                const senderName = m?.sender?.nickname || m?.sender?.card || m?.user_id || "unknown";
                const content =
                    (Array.isArray(m?.message) ? m.message : undefined)
                    ?? (Array.isArray(m?.content) ? m.content : undefined)
                    ?? (typeof m?.raw_message === "string" ? m.raw_message : undefined)
                    ?? (typeof m?.content === "string" ? m.content : "");
                await hydrateOneBotMessageMedia(client, content, { groupId: m?.group_id ?? rootEvent?.group_id });
                const summarized = summarizeOneBotSegments(content, maxCharsPerLayer);
                for (const u of summarized.images) layeredImages.add(u);
                const prefix = includeSenderInLayers
                    ? `[Layer F${item.depth}.${idx}][${item.layerTag}][from:${senderName}]`
                    : `[Layer F${item.depth}.${idx}][${item.layerTag}]`;
                pushLine(`${prefix} ${summarized.text || "(空文本)"}`);

                // nested forward inside forward message
                if (item.depth < maxForwardLayers) {
                    collectAndEnqueueForwards(item.depth + 1, "forward-nested", content as any, typeof m?.raw_message === "string" ? m.raw_message : undefined);
                }

                // reply inside forward message
                const replyIdInForward = getReplyMessageId(
                    Array.isArray(m?.content) ? m.content : undefined,
                    typeof m?.raw_message === "string" ? m.raw_message : undefined,
                    m,
                );
                if (replyIdInForward && item.depth < maxForwardLayers) {
                    try {
                        const replied = await client.getMsg(replyIdInForward);
                        const rSender = replied?.sender?.nickname || replied?.sender?.card || replied?.sender?.user_id || "unknown";
                        const rBody = Array.isArray(replied?.message) ? replied.message : replied?.raw_message;
                        await hydrateOneBotMessageMedia(client, rBody, { groupId: replied?.group_id ?? rootEvent?.group_id });
                        const rSummarized = summarizeOneBotSegments(rBody, maxCharsPerLayer);
                        for (const u of rSummarized.images) layeredImages.add(u);
                        const rPrefix = includeSenderInLayers
                            ? `[Layer RF${item.depth}.${idx}][reply-in-forward][from:${rSender}]`
                            : `[Layer RF${item.depth}.${idx}][reply-in-forward]`;
                        pushLine(`${rPrefix} ${rSummarized.text || "(空文本)"}`);
                        collectAndEnqueueForwards(item.depth + 1, "forward-in-reply-in-forward", rBody, replied?.raw_message);
                    } catch { }
                }
            }
        } catch (err) {
            if (debugLayerTrace) console.warn(`[QQLayerTrace] get_forward_msg failed id=${item.id} err=${String(err)}`);
            continue;
        }
    }

    if (debugLayerTrace) console.log(`[QQLayerTrace] done lines=${lines.length} images=${layeredImages.size}`);
    if (lines.length === 0) return { block: "", imageUrls: Array.from(layeredImages).slice(0, 5) };
    return {
        block: `<context_layers>\n${lines.join("\n")}\n</context_layers>\n\n`,
        imageUrls: Array.from(layeredImages).slice(0, 5),
    };
}

function normalizeTarget(raw: string): string {
    const normalizedLegacy = normalizeQQDeliveryTarget(raw);
    const { base, tmpSuffix } = splitTmpSuffix(normalizedLegacy.replace(/^(qq:)/i, "").trim());
    if (!base) return base;
    if (/^guild:[^:]+:[^:]+$/i.test(base)) return `${base}${tmpSuffix}`;
    const groupMatch = base.match(/^group:(\d{5,12})$/i);
    if (groupMatch) return `group:${groupMatch[1]}${tmpSuffix}`;
    const userMatch = base.match(/^(?:user|u|dm|direct):(\d{5,12})$/i);
    if (userMatch) return `user:${userMatch[1]}${tmpSuffix}`;
    const plainId = base.match(/^(\d{5,12})$/);
    if (plainId) return `user:${plainId[1]}${tmpSuffix}`;
    return `${base}${tmpSuffix}`;
}

async function resetSessionByKey(storePath: string, sessionKey: string): Promise<boolean> {
    try {
        const raw = await fs.readFile(storePath, "utf-8");
        const store = JSON.parse(raw) as Record<string, unknown>;
        if (!store || typeof store !== "object") return false;
        if (!(sessionKey in store)) return false;
        delete store[sessionKey];
        await fs.writeFile(storePath, JSON.stringify(store, null, 2));
        return true;
    } catch {
        return false;
    }
}

const clients = new Map<string, OneBotClient>();
const allClientsByAccount = new Map<string, Set<OneBotClient>>();
const accountConfigs = new Map<string, QQConfig>();
const blockedNotifyCache = new Map<string, number>();
// 群 @ 策略(dad 2026-09-28):记录每群最近一次 @ 的时间,任何 @ 之后
// groupAtCooldownMs 内该群不再 @ 任何人。只有两种情况该 @:
// ①主动插嘴(@触发人) ②单次 inbound 响应很久后的结果汇报(@发起人)。
const lastGroupAtAt = new Map<string, number>();
const activeTaskIds = new Set<string>();
const groupBusyCounters = new Map<string, number>();
const groupBaseCards = new Map<string, string>();
const groupBusySuffixes = new Map<string, string>();

function normalizeNumericId(value: string | number | undefined | null): number | null {
    if (typeof value === "number" && Number.isFinite(value)) return Math.trunc(value);
    if (typeof value === "string") {
        const trimmed = value.trim().replace(/^"|"$|^'|'$/g, "");
        if (!/^\d+$/.test(trimmed)) return null;
        const parsed = Number.parseInt(trimmed, 10);
        return Number.isFinite(parsed) ? parsed : null;
    }
    return null;
}

function normalizeNumericIdList(values: Array<string | number> | undefined): number[] {
    if (!Array.isArray(values)) return [];
    const out: number[] = [];
    for (const value of values) {
        const parsed = normalizeNumericId(value);
        if (parsed !== null) out.push(parsed);
    }
    return out;
}

function parseIdListInput(values: string | number | Array<string | number> | undefined): number[] {
    if (typeof values === "number") {
        const parsed = normalizeNumericId(values);
        return parsed === null ? [] : [parsed];
    }
    if (typeof values === "string") {
        const parts = values
            .split(/[\n,，;；\s]+/)
            .map((part) => part.trim())
            .filter(Boolean);
        return normalizeNumericIdList(parts);
    }
    return normalizeNumericIdList(values);
}

function parseKeywordTriggersInput(values: string | string[] | undefined): string[] {
    if (typeof values === "string") {
        return values
            .split(/[\n,，;；\s]+/)
            .map((part) => part.trim())
            .filter(Boolean);
    }
    if (Array.isArray(values)) {
        return values
            .map((part) => String(part).trim())
            .filter(Boolean);
    }
    return [];
}

function normalizeAccountLookupId(accountId: string | undefined | null): string {
    const raw = typeof accountId === "string" ? accountId.trim() : "";
    if (!raw) return DEFAULT_ACCOUNT_ID;
    if (raw === DEFAULT_ACCOUNT_ID) return raw;

    const noPrefix = raw.replace(/^qq:/i, "");
    if (noPrefix) return noPrefix;
    return DEFAULT_ACCOUNT_ID;
}

function buildTaskKey(accountId: string, isGroup: boolean, isGuild: boolean, groupId?: number, guildId?: string, channelId?: string, userId?: number): string {
    if (isGroup && groupId !== undefined && userId !== undefined) return `${accountId}:group:${groupId}:user:${userId}`;
    if (isGuild && guildId && channelId && userId !== undefined) return `${accountId}:guild:${guildId}:${channelId}:user:${userId}`;
    return `${accountId}:dm:${String(userId ?? "unknown")}`;
}

function stripTrailingBusySuffixes(card: string, busySuffix: string): string {
    const normalized = (card || "").trim();
    const suffix = (busySuffix || "输入中").trim();
    if (!normalized || !suffix) return normalized;

    const marker = `(${suffix})`;
    let result = normalized;
    while (result.endsWith(marker)) {
        result = result.slice(0, -marker.length).trimEnd();
    }
    return result.trim();
}

function countActiveTasksForAccount(accountId: string): number {
    let count = 0;
    const prefix = `${accountId}:`;
    for (const taskId of activeTaskIds) {
        if (taskId.startsWith(prefix)) count += 1;
    }
    return count;
}


const TEMP_SESSION_STATE_FILE = path.join(
    process.env.HOME || process.env.USERPROFILE || ".",
    ".openclaw",
    "workspace",
    "qq-temp-sessions.json",
);

type TempSessionState = {
    active?: Record<string, string>;
    history?: Record<string, string[]>;
};

const tempSessionSlots = new Map<string, string>();
const tempSessionHistory = new Map<string, string[]>();
let tempSessionSlotsLoaded = false;
let tempSessionSlotsLoading: Promise<void> | null = null;
const globalProcessedMsgIds = new Set<string>();
const recentCommandFingerprints = new Map<string, number>();
const accountStartGeneration = new Map<string, number>();
let globalProcessedMsgCleanupTimer: ReturnType<typeof setTimeout> | null = null;

function ensureGlobalProcessedMsgCleanupTimer(): void {
    if (globalProcessedMsgCleanupTimer) return;
    globalProcessedMsgCleanupTimer = setInterval(() => {
        if (globalProcessedMsgIds.size > 5000) {
            globalProcessedMsgIds.clear();
        }
        const now = Date.now();
        for (const [key, ts] of recentCommandFingerprints.entries()) {
            if (now - ts > 10_000) {
                recentCommandFingerprints.delete(key);
            }
        }
    }, 3600000);
}

function markAndCheckRecentCommandDuplicate(key: string, ttlMs = 2500): boolean {
    const now = Date.now();
    const lastTs = recentCommandFingerprints.get(key);
    recentCommandFingerprints.set(key, now);
    return typeof lastTs === "number" && now - lastTs <= ttlMs;
}

function normalizeSlashVariants(input: string): string {
    if (!input) return "";
    return input.replace(/[／⁄∕]/g, "/");
}

function escapeRegExp(text: string): string {
    return text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function extractLeadingInlineCommand(input: string, keywordTriggers: string[]): {
    command: string;
    keywordPrefixed: boolean;
    bareCommand: boolean;
} {
    const normalized = normalizeSlashVariants(input).trim();
    if (!normalized) {
        return { command: "", keywordPrefixed: false, bareCommand: false };
    }
    if (normalized.startsWith("/")) {
        return { command: normalized, keywordPrefixed: false, bareCommand: true };
    }

    const sortedKeywords = [...keywordTriggers]
        .map((item) => item.trim())
        .filter(Boolean)
        .sort((a, b) => b.length - a.length);
    for (const keyword of sortedKeywords) {
        const escapedKeyword = escapeRegExp(keyword);
        const match = normalized.match(new RegExp(`^${escapedKeyword}(?:[\\s,，:：]+)?(\\/.*)$`));
        if (!match) continue;
        return {
            command: match[1].trim(),
            keywordPrefixed: true,
            bareCommand: false,
        };
    }

    return { command: "", keywordPrefixed: false, bareCommand: false };
}

function buildTempThreadKey(accountId: string, isGroup: boolean, isGuild: boolean, groupId?: number, guildId?: string, channelId?: string, userId?: number): string {
    if (isGroup && groupId !== undefined) return `${accountId}:group:${groupId}`;
    if (isGuild && guildId && channelId) return `${accountId}:guild:${guildId}:${channelId}`;
    return `${accountId}:dm:${String(userId ?? "unknown")}`;
}

function splitTmpSuffix(raw: string): { base: string; tmpSuffix: string } {
    const value = String(raw || "").trim();
    const idx = value.indexOf("::tmp:");
    if (idx < 0) return { base: value, tmpSuffix: "" };
    return {
        base: value.slice(0, idx).trim(),
        tmpSuffix: value.slice(idx),
    };
}

function normalizeLegacyQQPeerId(raw: string): string {
    const { base, tmpSuffix } = splitTmpSuffix(raw);
    const trimmed = base.trim();
    if (!trimmed) return trimmed;
    const withoutProvider = trimmed.replace(/^qq:/i, "");
    const peerMatch = withoutProvider.match(/^(?:user|group):(\d{5,12})$/i);
    if (peerMatch) return `${peerMatch[1]}${tmpSuffix}`;
    return `${trimmed}${tmpSuffix}`;
}

function normalizeQQSessionStoreKey(raw: string): string {
    const trimmed = String(raw || "").trim();
    if (!trimmed.toLowerCase().startsWith("agent:")) return trimmed;
    const { base, tmpSuffix } = splitTmpSuffix(trimmed);
    const parts = base.split(":");
    if (parts.length < 5) return trimmed;
    if (parts[0] !== "agent" || parts[2]?.toLowerCase() !== "qq") return trimmed;

    const kindIndex = parts.findIndex((part, idx) => idx >= 3 && /^(direct|group|channel)$/i.test(part));
    if (kindIndex < 0 || kindIndex >= parts.length - 1) return trimmed;

    const normalizedPeer = normalizeLegacyQQPeerId(parts.slice(kindIndex + 1).join(":"));
    const next = [...parts.slice(0, kindIndex + 1), normalizedPeer].join(":");
    return `${next}${tmpSuffix}`;
}

function normalizeQQDeliveryTarget(raw: string): string {
    const trimmed = String(raw || "").trim();
    if (!trimmed) return trimmed;
    const { base, tmpSuffix } = splitTmpSuffix(trimmed);
    const withoutProvider = base.replace(/^qq:/i, "");
    const directMatch = withoutProvider.match(/^user:(\d{5,12})$/i);
    if (directMatch) return `user:${directMatch[1]}${tmpSuffix}`;
    const groupMatch = withoutProvider.match(/^group:(\d{5,12})$/i);
    if (groupMatch) return `group:${groupMatch[1]}${tmpSuffix}`;
    return `${withoutProvider}${tmpSuffix}`;
}

function inferQQSessionPeerKind(sessionKey: string): "direct" | "group" | "channel" | null {
    const trimmed = String(sessionKey || "").trim();
    if (!trimmed.toLowerCase().startsWith("agent:")) return null;
    const { base } = splitTmpSuffix(trimmed);
    const parts = base.split(":");
    if (parts.length < 5) return null;
    if (parts[0] !== "agent" || parts[2]?.toLowerCase() !== "qq") return null;
    const kind = parts.find((part, idx) => idx >= 3 && /^(direct|group|channel)$/i.test(part));
    if (!kind) return null;
    return kind.toLowerCase() as "direct" | "group" | "channel";
}

function normalizeQQDeliveryTargetForSession(raw: string, sessionKey: string): string {
    const normalized = normalizeQQDeliveryTarget(raw);
    const { base, tmpSuffix } = splitTmpSuffix(normalized);
    const plainId = base.match(/^(\d{5,12})$/);
    if (!plainId) return normalized;
    const kind = inferQQSessionPeerKind(sessionKey);
    if (kind === "group") return `group:${plainId[1]}${tmpSuffix}`;
    if (kind === "direct") return `user:${plainId[1]}${tmpSuffix}`;
    return normalized;
}

function pickPreferredSessionEntry(current: any, incoming: any): any {
    if (!current) return incoming;
    if (!incoming) return current;
    const currentUpdatedAt = Number(current?.updatedAt ?? 0);
    const incomingUpdatedAt = Number(incoming?.updatedAt ?? 0);
    return incomingUpdatedAt >= currentUpdatedAt ? { ...current, ...incoming } : current;
}

function normalizeQQSessionStoreEntry(entry: any, sessionKey: string): any {
    if (!entry || typeof entry !== "object") return entry;
    const next = { ...entry } as Record<string, any>;
    if (typeof next.lastTo === "string") next.lastTo = normalizeQQDeliveryTargetForSession(next.lastTo, sessionKey);
    if (next.deliveryContext && typeof next.deliveryContext === "object") {
        next.deliveryContext = { ...next.deliveryContext };
        if (typeof next.deliveryContext.to === "string") {
            next.deliveryContext.to = normalizeQQDeliveryTargetForSession(next.deliveryContext.to, sessionKey);
        }
    }
    return next;
}

async function migrateLegacyQQSessionStore(storePath: string): Promise<number> {
    try {
        const raw = await fs.readFile(storePath, "utf-8");
        const parsed = JSON.parse(raw) as Record<string, any>;
        if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return 0;

        let changed = 0;
        const nextStore: Record<string, any> = {};
        for (const [key, value] of Object.entries(parsed)) {
            const normalizedKey = normalizeQQSessionStoreKey(key);
            const normalizedEntry = normalizeQQSessionStoreEntry(value, normalizedKey);
            if (normalizedKey !== key) changed += 1;
            if (JSON.stringify(normalizedEntry) !== JSON.stringify(value)) changed += 1;
            nextStore[normalizedKey] = pickPreferredSessionEntry(nextStore[normalizedKey], normalizedEntry);
        }

        if (changed <= 0) return 0;

        const stamp = new Date().toISOString().replace(/[:.]/g, "-");
        await fs.copyFile(storePath, `${storePath}.bak.qq-session-normalize.${stamp}`);
        await fs.writeFile(storePath, JSON.stringify(nextStore, null, 2), "utf-8");
        return changed;
    } catch (err) {
        console.warn(`[QQ] Failed to migrate legacy session store ${storePath}: ${String(err)}`);
        return 0;
    }
}

let legacyQQSessionMigrationPromise: Promise<void> | null = null;

async function ensureLegacyQQSessionMigration(): Promise<void> {
    if (legacyQQSessionMigrationPromise) {
        await legacyQQSessionMigrationPromise;
        return;
    }
    legacyQQSessionMigrationPromise = (async () => {
        const home = process.env.HOME || process.env.USERPROFILE || "";
        if (!home) return;
        const agentsDir = path.join(home, ".openclaw", "agents");
        let totalChanged = 0;
        try {
            const agents = await fs.readdir(agentsDir, { withFileTypes: true });
            for (const agent of agents) {
                if (!agent.isDirectory()) continue;
                const storePath = path.join(agentsDir, agent.name, "sessions", "sessions.json");
                try {
                    await fs.access(storePath, fsConstants.F_OK | fsConstants.R_OK | fsConstants.W_OK);
                } catch {
                    continue;
                }
                totalChanged += await migrateLegacyQQSessionStore(storePath);
            }
        } catch (err) {
            console.warn(`[QQ] Failed to scan legacy session stores: ${String(err)}`);
            return;
        }
        if (totalChanged > 0) {
            console.log(`[QQ] Normalized ${totalChanged} legacy QQ session key/update(s) in local session stores`);
        }
    })();
    await legacyQQSessionMigrationPromise;
}

function sanitizeTempSlotName(input: string | undefined): string {
    const raw = String(input || "").trim();
    if (!raw) return "";
    return raw
        .replace(/\s+/g, "-")
        .replace(/[^\p{L}\p{N}_-]+/gu, "-")
        .replace(/-+/g, "-")
        .replace(/^-+|-+$/g, "")
        .slice(0, 48);
}

function formatSessionTimeCompact(inputMs?: number): string {
    const dt = typeof inputMs === "number" && Number.isFinite(inputMs) ? new Date(inputMs) : new Date();
    const value = Number.isFinite(dt.getTime()) ? dt : new Date();
    const yyyy = String(value.getFullYear());
    const mm = String(value.getMonth() + 1).padStart(2, "0");
    const dd = String(value.getDate()).padStart(2, "0");
    const hh = String(value.getHours()).padStart(2, "0");
    const mi = String(value.getMinutes()).padStart(2, "0");
    return `${yyyy}${mm}${dd}${hh}${mi}`;
}

function sanitizeSessionTitle(input: string | undefined, fallback: string): string {
    const raw = String(input || "").trim();
    if (!raw) return fallback;
    const compact = raw
        .replace(/\s+/g, "-")
        .replace(/[^\p{L}\p{N}_-]+/gu, "-")
        .replace(/-+/g, "-")
        .replace(/^-+|-+$/g, "");
    return (compact || fallback).slice(0, 80);
}

function buildQQSessionLabel(params: {
    isGroup: boolean;
    isGuild: boolean;
    groupId?: number;
    guildId?: string;
    channelId?: string;
    userId: number;
    activeTempSlot: string | null;
    timestampMs?: number;
    text?: string;
}): string {
    const peer = params.isGroup
        ? `g-${String(params.groupId ?? "unknown")}`
        : params.isGuild
            ? `guild-${String(params.guildId ?? "unknown")}-${String(params.channelId ?? "unknown")}`
            : `u-${String(params.userId)}`;
    const fallbackTitle = params.isGroup ? "group" : params.isGuild ? "channel" : "direct";
    const baseTitle = params.activeTempSlot || String(params.text || "").trim().slice(0, 80);
    const title = sanitizeSessionTitle(baseTitle, fallbackTitle);
    return `qq:${peer}-${formatSessionTimeCompact(params.timestampMs)}-${title}`;
}

function buildEffectiveFromId(baseFromId: string, tempSlot: string | null): string {
    if (!tempSlot) return baseFromId;
    return `${baseFromId}::tmp:${tempSlot}`;
}

type SessionCommandTarget = {
    slot: string | null;
    label: string;
};

function listSessionCommandTargets(threadKey: string): SessionCommandTarget[] {
    return [
        { slot: null, label: "默认会话" },
        ...getTempSessionHistory(threadKey).map((slot) => ({ slot, label: slot })),
    ];
}

function resolveSessionCommandTargetByIndex(threadKey: string, index: number): SessionCommandTarget | null {
    if (!Number.isInteger(index) || index < 1) return null;
    return listSessionCommandTargets(threadKey)[index - 1] || null;
}

function renderSessionCommandTargetList(threadKey: string, activeTempSlot: string | null): string {
    return listSessionCommandTargets(threadKey)
        .map((target, idx) => {
            const isCurrent = target.slot ? target.slot === activeTempSlot : !activeTempSlot;
            return `${idx + 1}. ${target.label}${isCurrent ? " (当前)" : ""}`;
        })
        .join("\n");
}

function getTempSessionHistory(threadKey: string): string[] {
    return tempSessionHistory.get(threadKey) || [];
}

function pushTempHistory(threadKey: string, slot: string): void {
    const prev = tempSessionHistory.get(threadKey) || [];
    const next = [slot, ...prev.filter((item) => item !== slot)];
    tempSessionHistory.set(threadKey, next);
}

async function ensureTempSessionSlotsLoaded(): Promise<void> {
    if (tempSessionSlotsLoaded) return;
    if (tempSessionSlotsLoading) {
        await tempSessionSlotsLoading;
        return;
    }
    tempSessionSlotsLoading = (async () => {
        try {
            const raw = await fs.readFile(TEMP_SESSION_STATE_FILE, "utf-8");
            const parsed = JSON.parse(raw) as TempSessionState | Record<string, string>;

            if (parsed && typeof parsed === "object" && "active" in parsed) {
                const state = parsed as TempSessionState;
                if (state.active && typeof state.active === "object") {
                    for (const [key, value] of Object.entries(state.active)) {
                        const slot = sanitizeTempSlotName(value);
                        if (slot) tempSessionSlots.set(key, slot);
                    }
                }
                if (state.history && typeof state.history === "object") {
                    for (const [key, values] of Object.entries(state.history)) {
                        if (!Array.isArray(values)) continue;
                        const cleaned = values
                            .map((value) => sanitizeTempSlotName(String(value)))
                            .filter(Boolean);
                        if (cleaned.length > 0) tempSessionHistory.set(key, cleaned);
                    }
                }
            } else if (parsed && typeof parsed === "object") {
                for (const [key, value] of Object.entries(parsed)) {
                    const slot = sanitizeTempSlotName(String(value));
                    if (slot) {
                        tempSessionSlots.set(key, slot);
                        pushTempHistory(key, slot);
                    }
                }
            }
        } catch { }
        tempSessionSlotsLoaded = true;
    })();
    await tempSessionSlotsLoading;
    tempSessionSlotsLoading = null;
}

async function reloadTempSessionStateFromDisk(): Promise<void> {
    try {
        const raw = await fs.readFile(TEMP_SESSION_STATE_FILE, "utf-8");
        const parsed = JSON.parse(raw) as TempSessionState | Record<string, string>;
        const nextSlots = new Map<string, string>();
        const nextHistory = new Map<string, string[]>();

        if (parsed && typeof parsed === "object" && "active" in parsed) {
            const state = parsed as TempSessionState;
            if (state.active && typeof state.active === "object") {
                for (const [key, value] of Object.entries(state.active)) {
                    const slot = sanitizeTempSlotName(value);
                    if (slot) nextSlots.set(key, slot);
                }
            }
            if (state.history && typeof state.history === "object") {
                for (const [key, values] of Object.entries(state.history)) {
                    if (!Array.isArray(values)) continue;
                    const cleaned = values
                        .map((value) => sanitizeTempSlotName(String(value)))
                        .filter(Boolean);
                    if (cleaned.length > 0) nextHistory.set(key, cleaned);
                }
            }
        } else if (parsed && typeof parsed === "object") {
            for (const [key, value] of Object.entries(parsed)) {
                const slot = sanitizeTempSlotName(String(value));
                if (!slot) continue;
                nextSlots.set(key, slot);
                nextHistory.set(key, [slot]);
            }
        } else {
            return;
        }

        tempSessionSlots.clear();
        tempSessionHistory.clear();
        for (const [key, value] of nextSlots.entries()) tempSessionSlots.set(key, value);
        for (const [key, values] of nextHistory.entries()) tempSessionHistory.set(key, values);
        tempSessionSlotsLoaded = true;
    } catch (err) {
        console.warn(`[QQ] Failed to reload temp session state from disk: ${String(err)}`);
    }
}

async function persistTempSessionSlots(): Promise<void> {
    try {
        await fs.mkdir(path.dirname(TEMP_SESSION_STATE_FILE), { recursive: true });
        const active: Record<string, string> = {};
        for (const [key, value] of tempSessionSlots.entries()) {
            active[key] = value;
        }
        const history: Record<string, string[]> = {};
        for (const [key, values] of tempSessionHistory.entries()) {
            if (values.length > 0) history[key] = values;
        }
        const state: TempSessionState = { active, history };
        await fs.writeFile(TEMP_SESSION_STATE_FILE, JSON.stringify(state, null, 2), "utf-8");
    } catch (err) {
        console.warn(`[QQ] Failed to persist temp session slots: ${String(err)}`);
    }
}

function getTempSessionSlot(threadKey: string): string | null {
    const slot = tempSessionSlots.get(threadKey);
    return slot || null;
}

async function setTempSessionSlot(threadKey: string, slot: string | null): Promise<void> {
    if (slot) {
        tempSessionSlots.set(threadKey, slot);
        pushTempHistory(threadKey, slot);
    } else {
        tempSessionSlots.delete(threadKey);
    }
    await persistTempSessionSlots();
}

async function setGroupTypingCard(client: OneBotClient, accountId: string, groupId: number, busySuffix: string): Promise<void> {
    const selfId = client.getSelfId();
    if (!selfId) return;
    const groupKey = `${accountId}:group:${groupId}`;
    const suffix = (busySuffix || "输入中").trim() || "输入中";
    const current = groupBusyCounters.get(groupKey) || 0;
    const next = current + 1;
    groupBusyCounters.set(groupKey, next);
    groupBusySuffixes.set(groupKey, suffix);

    if (current > 0) return;

    try {
        const info = await (client as any).sendWithResponse("get_group_member_info", { group_id: groupId, user_id: selfId, no_cache: true });
        const currentCard = (info?.card || info?.nickname || "").trim();
        const baseCard = stripTrailingBusySuffixes(currentCard, suffix);
        groupBaseCards.set(groupKey, baseCard);
        const nextCard = baseCard ? `${baseCard}(${suffix})` : `(${suffix})`;
        client.setGroupCard(groupId, selfId, nextCard);
    } catch (err) {
        console.warn(`[QQ] Failed to set busy group card: ${String(err)}`);
    }
}

async function activateGroupTypingIndicator(client: OneBotClient, accountId: string, groupId: number, busySuffix: string): Promise<boolean> {
    const selfId = client.getSelfId();
    if (selfId) {
        try {
            const activated = await client.setInputStatus(groupId, selfId);
            if (activated) return false;
        } catch (err) {
            console.warn(`[QQ] Native typing indicator unavailable, falling back to group card: ${String(err)}`);
        }
    }

    await setGroupTypingCard(client, accountId, groupId, busySuffix);
    return true;
}

function clearGroupTypingCard(client: OneBotClient, accountId: string, groupId: number, busySuffix?: string): void {
    const selfId = client.getSelfId();
    if (!selfId) return;
    const groupKey = `${accountId}:group:${groupId}`;
    const current = groupBusyCounters.get(groupKey) || 0;
    if (current <= 1) {
        groupBusyCounters.delete(groupKey);
        const suffix = (groupBusySuffixes.get(groupKey) || busySuffix || "输入中").trim() || "输入中";
        const baseCard = stripTrailingBusySuffixes(groupBaseCards.get(groupKey) || "", suffix);
        groupBaseCards.delete(groupKey);
        groupBusySuffixes.delete(groupKey);
        try {
            client.setGroupCard(groupId, selfId, baseCard);
        } catch (err) {
            console.warn(`[QQ] Failed to restore group card: ${String(err)}`);
        }
        return;
    }
    groupBusyCounters.set(groupKey, current - 1);
}

function getClientForAccount(accountId: string | undefined | null) {
    const lookupId = normalizeAccountLookupId(accountId);
    const direct = clients.get(lookupId);
    if (direct) return direct;

    const normalized = normalizeAccountId(lookupId);
    if (normalized && clients.has(normalized)) {
        return clients.get(normalized);
    }

    const suffix = lookupId.includes(":") ? lookupId.split(":").pop() : lookupId;
    if (suffix && clients.has(suffix)) {
        return clients.get(suffix);
    }

    if (clients.size === 1) {
        return Array.from(clients.values())[0];
    }

    console.warn(`[QQ] Client lookup miss: requested=${String(accountId)} resolved=${lookupId} keys=${Array.from(clients.keys()).join(",")}`);
    return undefined;
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

function isImageFile(url: string): boolean {
    const lower = (toLocalPathIfAny(url) || url).split("?")[0].split("#")[0].toLowerCase();
    const mime = inferGenericMimeType(url);
    if (mime?.startsWith("image/")) return true;
    return lower.endsWith('.jpg') || lower.endsWith('.jpeg') || lower.endsWith('.png') || lower.endsWith('.gif') || lower.endsWith('.webp');
}

function isAudioFile(url: string): boolean {
    const lower = (toLocalPathIfAny(url) || url).split("?")[0].split("#")[0].toLowerCase();
    const mime = inferGenericMimeType(url);
    if (mime?.startsWith("audio/")) return true;
    return lower.endsWith('.wav') || lower.endsWith('.mp3') || lower.endsWith('.m4a') || lower.endsWith('.ogg') || lower.endsWith('.flac') || lower.endsWith('.aac');
}

function isVideoFile(url: string): boolean {
    const lower = (toLocalPathIfAny(url) || url).split("?")[0].split("#")[0].toLowerCase();
    const mime = inferGenericMimeType(url);
    if (mime?.startsWith("video/")) return true;
    return lower.endsWith(".mp4") || lower.endsWith(".mov") || lower.endsWith(".mkv") || lower.endsWith(".avi") || lower.endsWith(".webm") || lower.endsWith(".m4v");
}

type MediaKind = "image" | "audio" | "video" | "file";

function detectMediaKind(...values: Array<string | undefined | null>): MediaKind {
    let sawNonMediaFileExtension = false;
    for (const value of values) {
        if (!value) continue;
        if (isImageFile(value)) return "image";
        if (isAudioFile(value)) return "audio";
        if (isVideoFile(value)) return "video";
        if (/^data:image\//i.test(value)) return "image";
        if (/^data:audio\//i.test(value)) return "audio";
        if (/^data:video\//i.test(value)) return "video";
        if (!/^base64:\/\//i.test(value)) {
            const local = toLocalPathIfAny(value) || value;
            const ext = path.extname(local.split("?")[0].split("#")[0]);
            if (ext) sawNonMediaFileExtension = true;
        }
    }
    if (sawNonMediaFileExtension) return "file";
    if (values.some((value) => typeof value === "string" && value.startsWith("base64://"))) return "image";
    return "file";
}

function classifyMediaError(error: string): "rich_media" | "timeout" | "connection" | "permission" | "unsupported" | "unknown" {
    const msg = (error || "").toLowerCase();
    if (msg.includes("rich media transfer failed") || msg.includes("rich media")) return "rich_media";
    if (msg.includes("timeout")) return "timeout";
    if (msg.includes("websocket not open") || msg.includes("econn") || msg.includes("connection")) return "connection";
    if (msg.includes("permission") || msg.includes("forbidden") || msg.includes("denied")) return "permission";
    if (msg.includes("unsupported") || msg.includes("not supported") || msg.includes("unknown action")) return "unsupported";
    return "unknown";
}

function parseGroupIdFromTarget(to: string): number | null {
    const normalized = normalizeQQDeliveryTarget(to);
    const { base } = splitTmpSuffix(normalized);
    if (!/^group:/i.test(base)) return null;
    const n = parseInt(base.replace(/^group:/i, ""), 10);
    return Number.isFinite(n) ? n : null;
}

function parseUserIdFromTarget(to: string): number | null {
    const trimmed = normalizeQQDeliveryTarget(String(to || "").trim());
    const { base } = splitTmpSuffix(trimmed);
    const raw = base.replace(/^(?:qq:)/i, "");
    const match = raw.match(/^(?:user:)?(\d{5,12})$/i);
    if (!match) return null;
    const n = parseInt(match[1], 10);
    return Number.isFinite(n) ? n : null;
}

function guessFileName(input: string): string {
    try {
        if (/^https?:\/\//i.test(input)) {
            const parsed = new URL(input);
            const fname = parsed.searchParams.get("fname") || parsed.searchParams.get("filename") || parsed.searchParams.get("name");
            if (fname && fname.trim()) return path.basename(decodeURIComponent(fname.trim()));
        }
    } catch { }
    const local = toLocalPathIfAny(input);
    const name = path.basename(local || input.split("?")[0].split("#")[0]);
    if (!name || name === "." || name === "/") return `media_${Date.now()}.bin`;
    return name;
}

function sanitizeQQFileName(input: string | undefined | null, fallback = "file.bin"): string {
    const raw = String(input || "").trim() || fallback;
    const base = path.basename(raw.replace(/\\/g, "/"));
    const cleaned = base.replace(/[\u0000-\u001f<>:"|?*]/g, "_").trim();
    return cleaned || fallback;
}

async function stageLocalFileForContainer(localPath: string, hostSharedDir: string, containerSharedDir: string): Promise<string | null> {
    if (!hostSharedDir) return null;
    try {
        const copiedName = await ensureFileInSharedMedia(localPath, hostSharedDir);
        return path.posix.join(containerSharedDir.replace(/\\/g, "/"), copiedName);
    } catch (err) {
        console.warn(`[QQ] Failed to stage local file into shared media dir: ${String(err)}`);
        return null;
    }
}

// Media upload timeout sized to the payload: NapCat reads/forwards the file
// (or decodes an embedded base64) before it acks, and big files blow past a
// fixed 15-30s. dad's rule (Sep 03): budget the transfer at 20Mbps, add a
// 30s margin, clamp to [90s, 15min]. Unknown sizes get a generous 180s.
// (40MB zip实测：NapCat→QQ服务器 45s 仍未 ack — 首测于 2026-09-03 超时)
const QQ_UPLOAD_BANDWIDTH_BPS = 20 * 1000 * 1000;
const QQ_UPLOAD_MARGIN_MS = 30 * 1000;
const QQ_UPLOAD_MIN_TIMEOUT_MS = 90 * 1000;
const QQ_UPLOAD_MAX_TIMEOUT_MS = 15 * 60 * 1000;
const QQ_UPLOAD_UNKNOWN_SIZE_TIMEOUT_MS = 180 * 1000;

async function resolveOutboundMediaSizeBytes(fileRef: string, altLocalPath?: string | null): Promise<number | null> {
    if (altLocalPath) {
        try {
            const st = await fs.stat(altLocalPath);
            if (st.size > 0) return st.size;
        } catch { }
    }
    if (fileRef && fileRef.startsWith("base64://")) {
        const payloadLen = fileRef.length - "base64://".length;
        return Math.floor((payloadLen * 3) / 4);
    }
    try {
        const st = await fs.stat(fileRef);
        if (st.size > 0) return st.size;
    } catch { }
    return null;
}

function uploadTimeoutMsForSize(sizeBytes: number | null): number {
    if (sizeBytes === null || sizeBytes <= 0) return QQ_UPLOAD_UNKNOWN_SIZE_TIMEOUT_MS;
    const secondsAt20Mbps = sizeBytes / (QQ_UPLOAD_BANDWIDTH_BPS / 8);
    const budgetMs = secondsAt20Mbps * 1000 + QQ_UPLOAD_MARGIN_MS;
    return Math.min(QQ_UPLOAD_MAX_TIMEOUT_MS, Math.max(QQ_UPLOAD_MIN_TIMEOUT_MS, Math.ceil(budgetMs)));
}

// NapCat's OneBot JSON payload has a hard ~9MB wall (40MB base64 = 56MB JSON
// gets dropped with "Max payload size exceeded"; measured Sep 03: 8MB ok,
// 10MB fail). Above this size we stop embedding bytes and instead POST the
// file to the bridge service, which lands it inside the NapCat container and
// returns a container-local path we can reference in the action JSON.
const QQ_OUTBOUND_BRIDGE_MIN_BYTES = 8 * 1024 * 1024;

async function stageViaBridge(params: {
    localPath: string;
    readFile?: (filePath: string) => Promise<Buffer>;
    bridgeUrl: string;
    bridgeToken: string;
    fileName: string;
}): Promise<string | null> {
    const baseUrl = params.bridgeUrl.replace(/\/+$/, "");
    try {
        const data = params.readFile ? await params.readFile(params.localPath) : await fs.readFile(params.localPath);
        const buffer = Buffer.isBuffer(data) ? data : Buffer.from(data as any);
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(), 15 * 60 * 1000);
        try {
            const headers: Record<string, string> = {
                "Content-Type": "application/octet-stream",
                "X-File-Name": params.fileName || "upload.bin",
            };
            if (params.bridgeToken) headers["Authorization"] = `Bearer ${params.bridgeToken}`;
            const response = await fetch(`${baseUrl}/upload`, {
                method: "POST",
                headers,
                body: new Uint8Array(buffer),
                signal: controller.signal,
            });
            const payload = await response.json().catch(() => ({}));
            if (!response.ok || !payload?.ok) {
                console.warn(`[QQ] bridge upload failed status=${response.status} err=${payload?.error || "unknown"}`);
                return null;
            }
            console.log(`[QQ] staged via bridge: ${buffer.length} bytes -> ${payload.path}`);
            return String(payload.path);
        } finally {
            clearTimeout(timer);
        }
    } catch (err) {
        console.warn(`[QQ] bridge upload error: ${String(err)}`);
        return null;
    }
}

async function uploadGroupFile(
    client: OneBotClient,
    groupId: number,
    filePath: string,
    fileName: string,
    sizeBytes?: number | null,
): Promise<{ ok: boolean; data?: any; error?: string }> {
    try {
        const resolvedSize = await resolveOutboundMediaSizeBytes(filePath);
        const data = await (client as any).sendWithResponse("upload_group_file", {
            group_id: groupId,
            file: filePath,
            name: fileName,
        }, uploadTimeoutMsForSize(sizeBytes ?? resolvedSize));
        return { ok: true, data };
    } catch (err) {
        return { ok: false, error: String(err) };
    }
}

async function uploadPrivateFile(
    client: OneBotClient,
    userId: number,
    filePath: string,
    fileName: string,
    sizeBytes?: number | null,
): Promise<{ ok: boolean; data?: any; error?: string }> {
    try {
        const resolvedSize = await resolveOutboundMediaSizeBytes(filePath);
        const data = await (client as any).sendWithResponse("upload_private_file", {
            user_id: userId,
            file: filePath,
            name: fileName,
        }, uploadTimeoutMsForSize(sizeBytes ?? resolvedSize));
        return { ok: true, data };
    } catch (err) {
        return { ok: false, error: String(err) };
    }
}

async function uploadFileToTarget(
    client: OneBotClient,
    to: string,
    filePath: string,
    fileName: string,
    sizeBytes?: number | null,
): Promise<{ ok: boolean; data?: any; error?: string; transport?: "upload_group_file" | "upload_private_file" }> {
    const groupId = parseGroupIdFromTarget(to);
    if (groupId) {
        const result = await uploadGroupFile(client, groupId, filePath, fileName, sizeBytes);
        return { ...result, transport: "upload_group_file" };
    }
    const userId = parseUserIdFromTarget(to);
    if (userId) {
        const result = await uploadPrivateFile(client, userId, filePath, fileName, sizeBytes);
        return { ...result, transport: "upload_private_file" };
    }
    return { ok: false, error: `File upload unsupported for target: ${to}` };
}

async function findRecentAudioFallback(preferredExt?: string): Promise<string | null> {
    const home = process.env.HOME;
    if (!home) return null;
    const fallbackDir = path.join(home, ".openclaw", "workspace", "voicevox_output");
    try {
        const entries = await fs.readdir(fallbackDir, { withFileTypes: true });
        const candidates = entries
            .filter((entry) => entry.isFile())
            .map((entry) => path.join(fallbackDir, entry.name))
            .filter((filePath) => isAudioFile(filePath));
        if (candidates.length === 0) return null;

        const preferred = preferredExt ? candidates.filter((filePath) => filePath.toLowerCase().endsWith(preferredExt.toLowerCase())) : [];
        const pool = preferred.length > 0 ? preferred : candidates;

        let bestPath: string | null = null;
        let bestMtime = 0;
        for (const filePath of pool) {
            const stat = await fs.stat(filePath);
            const mtime = stat.mtimeMs || 0;
            if (mtime > bestMtime) {
                bestMtime = mtime;
                bestPath = filePath;
            }
        }
        return bestPath;
    } catch {
        return null;
    }
}

async function readLocalFileAsBase64(localPath: string, readFile?: (filePath: string) => Promise<Buffer>): Promise<string> {
    const data = readFile ? await readFile(localPath) : await fs.readFile(localPath);
    const buffer = Buffer.isBuffer(data) ? data : Buffer.from(data as any);
    return `base64://${buffer.toString("base64")}`;
}

async function ensureFileInSharedMedia(localPath: string, hostSharedDir: string): Promise<string> {
    const ext = path.extname(localPath) || ".dat";
    const baseName = `${Date.now()}_${Math.random().toString(36).slice(2, 10)}${ext}`;
    await fs.mkdir(hostSharedDir, { recursive: true });
    const destPath = path.join(hostSharedDir, baseName);
    await fs.copyFile(localPath, destPath);
    return baseName;
}

function toLocalPathIfAny(value: string, workspaceDir?: string): string | null {
    if (!value) return null;
    if (value.startsWith("file:")) {
        try {
            return fileURLToPath(value);
        } catch {
            return null;
        }
    }
    // A real URL (http/https/other scheme with ://) is NOT a local path.
    // Everything else — absolute paths, ./ ../ and BARE relative paths like
    // "tmp/zihua/zihua.jpg" (qq_send.sh style) — is treated as a local file
    // so NapCat never sees a raw relative path ("识别URL失败").
    if (!/^[a-zA-Z][a-zA-Z0-9+.-]*:\/\//.test(value)) {
        return path.isAbsolute(value) ? value : path.resolve(workspaceDir || process.cwd(), value);
    }
    return null;
}

function splitMessage(text: string, limit: number): string[] {
    if (text.length <= limit) return [text];
    const chunks = [];
    let current = text;
    while (current.length > 0) {
        chunks.push(current.slice(0, limit));
        current = current.slice(limit);
    }
    return chunks;
}

function resolveOutboundMessageId(...candidates: Array<unknown>): string {
    for (const candidate of candidates) {
        if (candidate && typeof candidate === "object") {
            const fromAck = (candidate as any).message_id ?? (candidate as any).messageId ?? (candidate as any).file_id ?? (candidate as any).fileId;
            if (fromAck !== undefined && fromAck !== null && String(fromAck).trim()) {
                return String(fromAck).trim();
            }
            continue;
        }
        if (candidate !== undefined && candidate !== null && String(candidate).trim()) {
            return String(candidate).trim();
        }
    }
    return `qq-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
}

function buildQQHiddenMetaBlock(params: {
    accountId: string;
    userId: number;
    isGroup: boolean;
    isGuild: boolean;
    groupId?: number;
    guildId?: string;
    channelId?: string;
    conversationLabel: string;
    sessionLabel: string;
    senderName?: string;
    senderRole?: string;
    isAdmin: boolean;
    activeTempSlot: string | null;
    mentionedByAt: boolean;
    mentionedByReply: boolean;
    keywordTriggered: boolean;
}): string {
    const chatType = params.isGroup ? "group" : params.isGuild ? "guild" : "direct";
    const triggerSummary = [
        params.mentionedByAt ? "mention" : "",
        params.mentionedByReply ? "reply" : "",
        params.keywordTriggered ? "keyword" : "",
    ].filter(Boolean).join(",");
    const lines = [
        "<qq_context>",
        `accountId=${params.accountId}`,
        `chatType=${chatType}`,
        `userId=${params.userId}`,
        params.isGroup ? `groupId=${String(params.groupId ?? "")}` : "",
        params.isGuild ? `guildId=${String(params.guildId ?? "")}` : "",
        params.isGuild ? `channelId=${String(params.channelId ?? "")}` : "",
        `senderName=${params.senderName || "unknown"}`,
        `senderRole=${params.senderRole || "unknown"}`,
        `isAdmin=${String(params.isAdmin)}`,
        `trigger=${triggerSummary || "normal"}`,
        `tempSession=${params.activeTempSlot || "none"}`,
        `conversationLabel=${params.conversationLabel}`,
        `sessionLabel=${params.sessionLabel}`,
        "</qq_context>",
    ].filter(Boolean);
    return `${lines.join("\n")}\n\n`;
}

function resolveReplySessionSourceLabel(activeTempSlot: string | null): string {
    const cleaned = sanitizeTempSlotName(activeTempSlot || "");
    return cleaned ? `会话${cleaned}` : "主会话";
}

function buildReplySessionSourcePrefix(activeTempSlot: string | null): string {
    return `(from ${resolveReplySessionSourceLabel(activeTempSlot)})`;
}

function normalizeAssistantTextPhase(value: unknown): "commentary" | "final_answer" | undefined {
    return value === "commentary" || value === "final_answer" ? value : undefined;
}

// Mid-turn commentary arrives via item/preamble events as raw whitespace-collapsed
// text — it can still carry [[tts:text]] voice tags and MEDIA: directives that the
// normal deliver() pipeline would have processed. Unwrap voice tags to their visible
// text and drop MEDIA: directives (media only flows through the final/block path).
function cleanCommentaryProgressText(raw: string): string {
    return raw
        .replace(/\[\[tts:text\]\]([\s\S]*?)\[\[\/tts:text\]\]/gi, (_m, inner: string) => ` ${inner} `)
        .replace(/\[\[tts:text\]\]([\s\S]*)$/gi, (_m, inner: string) => ` ${inner} `)
        .replace(/MEDIA:\S+/g, " ")
        .replace(/\s+/g, " ")
        .trim();
}

function resolveReplyPayloadPhase(payload: any): "commentary" | "final_answer" | undefined {
    const directPhase = normalizeAssistantTextPhase(payload?.phase);
    if (directPhase) return directPhase;
    const rawSignature = payload?.textSignature;
    if (typeof rawSignature === "string") {
        const trimmed = rawSignature.trim();
        if (!trimmed.startsWith("{")) return undefined;
        try {
            const parsed = JSON.parse(trimmed) as Record<string, unknown>;
            return normalizeAssistantTextPhase(parsed.phase);
        } catch {
            return undefined;
        }
    }
    if (rawSignature && typeof rawSignature === "object") {
        return normalizeAssistantTextPhase((rawSignature as Record<string, unknown>).phase);
    }
    return undefined;
}

async function sendLongTextAsForwardMessage(params: {
    client: OneBotClient;
    groupId: number;
    text?: string;
    texts?: string[];
    nodeName: string;
    nodeUin: string;
    nodeCharLimit: number;
}): Promise<boolean> {
    const rawTexts = (Array.isArray(params.texts) ? params.texts : [params.text ?? ""])
        .filter((text): text is string => typeof text === "string" && text.trim().length > 0);
    if (rawTexts.length === 0) return false;

    const buildForwardMessages = (nodeCharLimit: number) => {
        const shouldSplitNodes = Number.isFinite(nodeCharLimit) && nodeCharLimit > 0;
        const safeNodeLimit = shouldSplitNodes ? Math.max(200, Math.floor(nodeCharLimit)) : 0;
        const chunks = shouldSplitNodes
            ? rawTexts.flatMap((text) => splitMessage(text, safeNodeLimit))
            : [rawTexts.join("")];
        return chunks
            .filter((chunk) => typeof chunk === "string" && chunk.trim().length > 0)
            .map((chunk) => ({
                type: "node",
                data: {
                    name: params.nodeName,
                    uin: params.nodeUin,
                    content: chunk,
                },
            }));
    };

    const attemptForwardSend = async (messages: Array<Record<string, unknown>>, label: string): Promise<boolean> => {
        const tries: Array<{ action: string; params: Record<string, unknown> }> = [
            { action: "send_group_forward_msg", params: { group_id: params.groupId, messages } },
            { action: "send_forward_msg", params: { group_id: params.groupId, messages } },
        ];
        for (const attempt of tries) {
            try {
                await (params.client as any).sendWithResponse(attempt.action, attempt.params, 15000);
                console.log(`[QQ] forward-send success mode=${label} nodes=${messages.length} group=${params.groupId} action=${attempt.action}`);
                return true;
            } catch (err) {
                console.warn(`[QQ] forward-send failed mode=${label} nodes=${messages.length} group=${params.groupId} action=${attempt.action} err=${String(err)}`);
            }
        }
        return false;
    };

    const preferredNodeLimitRaw = Number(params.nodeCharLimit);
    const preferredNodeLimit = Number.isFinite(preferredNodeLimitRaw) ? preferredNodeLimitRaw : 0;
    const preferredMessages = buildForwardMessages(preferredNodeLimit);
    if (preferredMessages.length > 0 && await attemptForwardSend(preferredMessages, preferredNodeLimit > 0 ? `split_${Math.floor(preferredNodeLimit)}` : "single_node")) {
        return true;
    }

    if (preferredNodeLimit <= 0) {
        const fallbackNodeLimit = 2400;
        const fallbackMessages = buildForwardMessages(fallbackNodeLimit);
        if (fallbackMessages.length > 1 && await attemptForwardSend(fallbackMessages, `fallback_split_${fallbackNodeLimit}`)) {
            return true;
        }
    }
    return false;
}

function stripMarkdown(text: string): string {
    return text
        .replace(/\*\*(.*?)\*\*/g, "$1") // Bold
        .replace(/\*(.*?)\*/g, "$1")     // Italic
        .replace(/`(.*?)`/g, "$1")       // Inline code
        .replace(/#+\s+(.*)/g, "$1")     // Headers
        .replace(/\[(.*?)\]\(.*?\)/g, "$1") // Links
        .replace(/^\s*>\s+(.*)/gm, "▎$1") // Blockquotes
        .replace(/```[\s\S]*?```/g, "[代码块]") // Code blocks
        .replace(/^\|.*\|$/gm, (match) => { // Simple table row approximation
            return match.replace(/\|/g, " ").trim();
        })
        .replace(/^[\-\*]\s+/gm, "• "); // Lists
}

function processAntiRisk(text: string): string {
    return text.replace(/(https?:\/\/)/gi, "$1 ");
}

async function resolveMediaUrl(url: string, opts?: { workspaceDir?: string; readFile?: (filePath: string) => Promise<Buffer> }): Promise<string> {
    if (url.startsWith("file:")) {
        try {
            const localPath = fileURLToPath(url);
            return await readLocalFileAsBase64(localPath, opts?.readFile);
        } catch (e) {
            const preferredExt = path.extname(url);
            const fallback = await findRecentAudioFallback(preferredExt);
            if (fallback) {
                try {
                    console.warn(`[QQ] Local media missing, fallback to recent audio: ${fallback}`);
                    return await readLocalFileAsBase64(fallback, opts?.readFile);
                } catch { }
            }
            console.warn(`[QQ] Failed to convert local file to base64: ${e}`);
            return url;
        }
    }

    // same rule as toLocalPathIfAny: anything that is NOT a scheme:// URL is a
    // local path (absolute, relative, or bare relative) — never hand NapCat a
    // raw relative path it cannot resolve ("识别URL失败").
    const looksLocalPath = !/^[a-zA-Z][a-zA-Z0-9+.-]*:\/\//.test(url) && !url.startsWith("file:");
    if (looksLocalPath) {
        try {
            const absolutePath = path.isAbsolute(url) ? url : path.resolve(opts?.workspaceDir || process.cwd(), url);
            return await readLocalFileAsBase64(absolutePath, opts?.readFile);
        } catch (e) {
            if (isAudioFile(url)) {
                const preferredExt = path.extname(url);
                const fallback = await findRecentAudioFallback(preferredExt);
                if (fallback) {
                    try {
                        console.warn(`[QQ] Local audio path unavailable, fallback to ${fallback}`);
                        return await readLocalFileAsBase64(fallback, opts?.readFile);
                    } catch { }
                }
            }
            console.warn(`[QQ] Failed to read local media path for base64 conversion: ${url} (${e})`);
            return url;
        }
    }

    return url;
}

async function resolveInlineCqRecord(text: string): Promise<string> {
    const regex = /\[CQ:record,([^\]]*)\]/g;
    let result = text;
    let match: RegExpExecArray | null;
    while ((match = regex.exec(text)) !== null) {
        const whole = match[0];
        const params = match[1];
        const fileMatch = params.match(/(?:^|,)file=([^,]+)/);
        if (!fileMatch) continue;
        const rawFile = fileMatch[1].trim();
        const decoded = rawFile.replace(/&amp;/g, "&");
        const converted = await resolveMediaUrl(decoded);
        if (converted === decoded) continue;
        const nextParams = params.replace(fileMatch[1], converted);
        result = result.replace(whole, `[CQ:record,${nextParams}]`);
    }
    return result;
}

const recentOutboundDeliveries = new Map<string, number>();
function nowMs(ms: number): string { return new Date(ms).toTimeString().slice(0, 8); }

function noteOutboundDelivery(to: string) {
    const userForm = /^user:(.+)$/.exec(to);
    const key = userForm ? `dm:${userForm[1]}` : /^(group|guild):/.test(to) ? to : `dm:${to}`;
    const now = Date.now();
    recentOutboundDeliveries.set(key, now);
    if (recentOutboundDeliveries.size > 200) {
        for (const [k, t] of recentOutboundDeliveries) if (now - t > 3_600_000) recentOutboundDeliveries.delete(k);
    }
}
function hadRecentOutbound(key: string, sinceMs: number): boolean {
    const candidates = key.startsWith("dm:") ? [key, `dm:user:${key.slice(3)}`] : [key];
    for (const candidate of candidates) {
        const t = recentOutboundDeliveries.get(candidate);
        if (typeof t === "number" && t >= sinceMs) return true;
    }
    return false;
}

function isWorkshopLearnedNotice(message: OneBotMessage | string): boolean {
    const text = typeof message === "string"
        ? message
        : Array.isArray(message)
            ? message.filter((p: any) => p?.type === "text").map((p: any) => String(p.text ?? "")).join("")
            : "";
    return /^\s*💾 Learned:/.test(text);
}

async function sendOneBotMessageWithAck(client: OneBotClient, to: string, message: OneBotMessage | string, timeoutMs?: number): Promise<{ ok: boolean; data?: any; error?: string }> {
    if (isWorkshopLearnedNotice(message)) {
        // Self-learning change notices are announced to the last-used channel
        // by design (openclaw 10.x, no upstream mute knob); dad opted for
        // plugin-side muting (2026-10-24). ok:true so the kernel counts it as
        // delivered — the undo system-event stays in the transcript, so
        // saying "undo" still reverts the skill change.
        console.log(`[QQ] workshop learned-notice muted to=${to}`);
        return { ok: true, data: { muted: "workshop-notice" } };
    }
    try {
        if (to.startsWith("group:")) {
            const data = await client.sendGroupMsgAck(parseInt(to.replace("group:", ""), 10), message, timeoutMs);
            noteOutboundDelivery(to);
            return { ok: true, data };
        }
        if (to.startsWith("guild:")) {
            const parts = to.split(":");
            if (parts.length >= 3) {
                const data = await client.sendGuildChannelMsgAck(parts[1], parts[2], message, timeoutMs);
                noteOutboundDelivery(to);
                return { ok: true, data };
            }
            return { ok: false, error: `Invalid guild target: ${to}` };
        }
        const userId = parseUserIdFromTarget(to);
        if (!userId) {
            return { ok: false, error: `Invalid private target: ${to}` };
        }
        const data = await client.sendPrivateMsgAck(userId, message, timeoutMs);
        noteOutboundDelivery(to);
        return { ok: true, data };
    } catch (err) {
        return { ok: false, error: String(err) };
    }
}

function collectOutboundMediaItemsFromPayload(payload: any): QQOutboundMediaItem[] {
    const items: QQOutboundMediaItem[] = [];
    const push = (url: unknown, name?: unknown) => {
        if (typeof url !== "string") return;
        const trimmed = url.trim();
        if (!trimmed) return;
        items.push({ url: trimmed, ...(typeof name === "string" && name.trim() ? { name: name.trim() } : {}) });
    };

    if (Array.isArray(payload?.mediaUrls)) {
        for (const url of payload.mediaUrls) push(url);
    }
    push(payload?.mediaUrl);

    if (Array.isArray(payload?.files)) {
        for (const file of payload.files) {
            if (typeof file === "string") {
                push(file);
                continue;
            }
            if (!file || typeof file !== "object") continue;
            push(
                file.url ?? file.mediaUrl ?? file.localPath ?? file.path ?? file.filePath ?? file.file,
                file.name ?? file.filename ?? file.fileName,
            );
        }
    }

    const unique: QQOutboundMediaItem[] = [];
    const seen = new Set<string>();
    for (const item of items) {
        const key = `${item.url}|${item.name || ""}`;
        if (seen.has(key)) continue;
        seen.add(key);
        unique.push(item);
    }
    return unique;
}

function resolveOutboundReadFile(opts?: QQOutboundMediaOptions): ((filePath: string) => Promise<Buffer>) | undefined {
    return opts?.mediaReadFile || opts?.mediaAccess?.readFile;
}

function resolveOutboundWorkspaceDir(opts?: QQOutboundMediaOptions): string | undefined {
    const workspaceDir = opts?.mediaAccess?.workspaceDir;
    return typeof workspaceDir === "string" && workspaceDir.trim() ? workspaceDir.trim() : undefined;
}

function getRuntimeCfgForAccount(accountId: string | undefined | null): Partial<QQConfig> {
    const lookupId = normalizeAccountLookupId(accountId || DEFAULT_ACCOUNT_ID);
    return (accountConfigs.get(lookupId)
        || accountConfigs.get(normalizeAccountId(lookupId))
        || accountConfigs.get(DEFAULT_ACCOUNT_ID)
        || {}) as Partial<QQConfig>;
}

function splitIntoHumanBubbles(text: string, maxChars: number): string[] {
    // Paragraphs ARE the bubbles (dad, 2026-10-25): only paragraphs that exceed
    // maxChars get demoted to sentence/clause splitting. Never merge across
    // paragraph boundaries — that reads mechanical.
    const clean = text.trimEnd();
    if (!clean) return [];
    const paras = clean.split(/\n\s*\n+/).map(p => p.trim()).filter(Boolean);
    if (paras.length <= 1 && clean.length <= maxChars) return [clean];
    const bubbles: string[] = [];
    for (const para of paras) {
        if (para.length <= maxChars) { bubbles.push(para); continue; }
        let buf = "";
        const push = (s: string) => {
            const piece = s.trim();
            if (!piece) return;
            if (!buf) buf = piece;
            else if (buf.length + 1 + piece.length <= maxChars) buf += "\n" + piece;
            else { bubbles.push(buf); buf = piece; }
        };
        for (let sent of para.split(/(?<=[。！？!?…；;])/)) {
            sent = sent.trim();
            if (!sent) continue;
            if (sent.length > maxChars) {
                let acc = "";
                for (const clause of sent.split(/(?<=[，,、])/)) {
                    if (clause.length > maxChars) {
                        let rest = clause;
                        while (rest.length > maxChars) { if (acc) { bubbles.push(acc); acc = ""; } bubbles.push(rest.slice(0, maxChars)); rest = rest.slice(maxChars); }
                        push(rest);
                        continue;
                    }
                    if (!acc) acc = clause;
                    else if (acc.length + clause.length <= maxChars) acc += clause;
                    else { bubbles.push(acc); acc = clause; }
                }
                if (acc) push(acc);
            } else push(sent);
        }
        if (buf) bubbles.push(buf);
    }
    return bubbles.filter(b => b.trim());
}

function weightedMsgLen(text: string): number {
    let units = 0;
    for (const ch of text) {
        const cp = ch.codePointAt(0) || 0;
        units += cp > 0x2e80 ? 2 : 1; // CJK/fullwidth ~ 2 bytes, latin ~ 1
    }
    return units;
}

function humanBubbleDelayMs(nextText: string, perCharMs: number, minMs: number, maxMs: number): number {
    return Math.max(minMs, Math.min(maxMs, Math.round(weightedMsgLen(nextText) * perCharMs)));
}

function stripTrailingPeriod(text: string): string {
    const t = text.trimEnd();
    if (!t) return text;
    if (/[。．.]{2,}$/.test(t)) return text;
    if (t.endsWith("。")) return t.slice(0, -1).trimEnd();
    if (t.endsWith(".")) {
        const prev = t[t.length - 2];
        if (!prev || !/[0-9a-zA-Z]/.test(prev)) return t.slice(0, -1).trimEnd();
    }
    return text;
}

function resolveHumanizeOpts(cfg: any): { maxChars: number; perCharMs: number; minMs: number; maxMs: number } | undefined {
    if (!cfg || cfg.humanizeBubbles === false) return undefined;
    return {
        maxChars: Math.max(20, Number(cfg.maxMessageLength) || 4000),
        perCharMs: Math.max(0, Number(cfg.typingDelayMsPerChar ?? 120)),
        minMs: Math.max(0, Number(cfg.bubbleDelayMinMs ?? 800)),
        maxMs: Math.max(100, Number(cfg.bubbleDelayMaxMs ?? 4500)),
    };
}

async function sendQQTextMessage(params: {
    client: OneBotClient;
    to: string;
    text: string;
    replyToId?: string | null;
    delayBetweenChunksMs?: number;
    humanize?: { maxChars: number; perCharMs: number; minMs: number; maxMs: number };
    stripPeriod?: boolean;
}): Promise<any> {
    const normalizedText = await resolveInlineCqRecord(params.text || "");
    if (!normalizedText.trim()) return null;
    const hum = params.humanize && !/\[CQ:/.test(normalizedText) && (normalizedText.length > params.humanize.maxChars || /\n\s*\n/.test(normalizedText))
        ? splitIntoHumanBubbles(normalizedText, params.humanize.maxChars)
        : null;
    const chunks = hum && hum.length > 1 ? hum : splitMessage(normalizedText, 4000);
    const useHumanDelay = Boolean(hum && hum.length > 1);
    if (useHumanDelay) console.log(`[QQ] humanized sendText to=${params.to} bubbles=${hum!.length} maxChars=${params.humanize!.maxChars}(maxMessageLength)`);
    let lastAck: any = null;
    for (let i = 0; i < chunks.length; i += 1) {
        const body = params.stripPeriod && !chunks[i].includes("[CQ:") ? stripTrailingPeriod(chunks[i]) : chunks[i];
        let message: OneBotMessage | string = body;
        if (params.replyToId && i === 0) {
            message = [{ type: "reply", data: { id: String(params.replyToId) } }, { type: "text", data: { text: body } }];
        }
        const ack = await sendOneBotMessageWithAck(params.client, params.to, message);
        if (!ack.ok) throw new Error(ack.error || "Failed to send text");
        lastAck = ack.data;
        if (i < chunks.length - 1) {
            await sleep(useHumanDelay
                ? humanBubbleDelayMs(chunks[i + 1], params.humanize!.perCharMs, params.humanize!.minMs, params.humanize!.maxMs)
                : (params.delayBetweenChunksMs ?? 1000));
        }
    }
    return lastAck;
}

async function buildUploadableMediaRef(params: {
    mediaUrl: string;
    localSourcePath?: string | null;
    stagedSharedPath?: string | null;
    workspaceDir?: string;
    readFile?: (filePath: string) => Promise<Buffer>;
}): Promise<string> {
    if (params.stagedSharedPath) return params.stagedSharedPath;
    const localPath = params.localSourcePath || toLocalPathIfAny(params.mediaUrl, params.workspaceDir);
    if (localPath) return readLocalFileAsBase64(localPath, params.readFile);
    return params.mediaUrl;
}

async function sendQQMediaMessage(params: {
    client: OneBotClient;
    to: string;
    text?: string;
    mediaUrl: string;
    accountId?: string | null;
    replyToId?: string | null;
} & QQOutboundMediaOptions): Promise<any> {
    const mediaUrl = String(params.mediaUrl || "").trim();
    if (!mediaUrl) {
        if (params.text?.trim()) {
            const textAck = await sendQQTextMessage({ client: params.client, to: params.to, text: params.text, replyToId: params.replyToId });
            return {
                channel: "qq",
                messageId: resolveOutboundMessageId(textAck),
                timestamp: Date.now(),
                meta: { textSent: Boolean(textAck), mediaSent: false },
            };
        }
        throw new Error("mediaUrl is required");
    }

    const runtimeCfg = getRuntimeCfgForAccount(params.accountId || DEFAULT_ACCOUNT_ID);
    const hostSharedDir = typeof runtimeCfg.sharedMediaHostDir === "string" ? runtimeCfg.sharedMediaHostDir.trim() : "";
    const containerSharedDirRaw = typeof runtimeCfg.sharedMediaContainerDir === "string" ? runtimeCfg.sharedMediaContainerDir.trim() : "";
    const containerSharedDir = containerSharedDirRaw || "/openclaw_media";
    const workspaceDir = resolveOutboundWorkspaceDir(params);
    const readFile = resolveOutboundReadFile(params);

    const localSourcePath = toLocalPathIfAny(mediaUrl, workspaceDir);
    let stagedSharedPath: string | null = null;
    if (localSourcePath && hostSharedDir) {
        stagedSharedPath = await stageLocalFileForContainer(localSourcePath, hostSharedDir, containerSharedDir);
    }

    const fileName = sanitizeQQFileName(params.fileNameHint || guessFileName(mediaUrl));
    const sourceKind = params.forceDocument ? "file" : detectMediaKind(params.fileNameHint, mediaUrl);

    let textAck: any = null;
    if (params.text && params.text.trim()) {
        textAck = await sendQQTextMessage({ client: params.client, to: params.to, text: params.text, replyToId: params.replyToId });
    }

    let uploadableFileRef = await buildUploadableMediaRef({
        mediaUrl,
        localSourcePath,
        stagedSharedPath,
        workspaceDir,
        readFile,
    });

    // Size-aware upload timeout (20Mbps budget + margin) so big files don't
    // die on NapCat's fixed-15s ack path.
    const outboundSizeBytes = await resolveOutboundMediaSizeBytes(uploadableFileRef, localSourcePath);
    const outboundTimeoutMs = uploadTimeoutMsForSize(outboundSizeBytes);

    // Cross-host big-file path: when there is no local staging dir (NapCat
    // runs in another machine/container), NapCat's OneBot JSON payload wall
    // (~9MB) makes base64 embeds impossible above ~8MB. Route the bytes to
    // the bridge service instead, which drops them into the NapCat container
    // and returns a container-local path we can reference in the action.
    const bridgeUrl = typeof runtimeCfg.outboundMediaBridgeUrl === "string" ? runtimeCfg.outboundMediaBridgeUrl.trim() : "";
    const bridgeToken = typeof runtimeCfg.outboundMediaBridgeToken === "string" ? runtimeCfg.outboundMediaBridgeToken.trim() : "";
    if (bridgeUrl && !stagedSharedPath && localSourcePath && (outboundSizeBytes ?? 0) > QQ_OUTBOUND_BRIDGE_MIN_BYTES) {
        const bridgedPath = await stageViaBridge({
            localPath: localSourcePath,
            readFile,
            bridgeUrl,
            bridgeToken,
            fileName,
        });
        if (bridgedPath) {
            console.log(`[QQ] big file (${outboundSizeBytes} bytes) staged via bridge; uploading by container path`);
            uploadableFileRef = bridgedPath;
        }
    }

    const mediaMessage: OneBotMessage = [];
    // Do NOT attach a [CQ:reply] to a text-less media message. replyToId here is
    // usually auto-propagated by the SDK from the inbound message's own quote
    // context (the message the human was replying to), which is not the message
    // the bot is answering — quoting it produces a QQ message with ONLY a reply
    // frame and no visible body. Explicit quoting (text + replyToId) is handled
    // above by sendQQTextMessage; media itself stays standalone like the plain
    // text path (which uses [CQ:at] instead of [CQ:reply]).

    const mediaKind = sourceKind;
    const audioLike = mediaKind === "audio";
    const imageLike = mediaKind === "image";
    const videoLike = mediaKind === "video";
    const fileLike = mediaKind === "file" || params.forceDocument === true;

    if (audioLike && textAck) {
        const configuredDelay = Number(runtimeCfg.rateLimitMs ?? 1000);
        const delayMs = Number.isFinite(configuredDelay) ? Math.max(1200, configuredDelay) : 1200;
        await sleep(delayMs);
    }

    if (fileLike) {
        const uploadAck = await uploadFileToTarget(params.client, params.to, uploadableFileRef, fileName, outboundSizeBytes);
        if (uploadAck.ok) {
            return {
                channel: "qq",
                messageId: resolveOutboundMessageId(uploadAck.data, textAck),
                timestamp: Date.now(),
                meta: {
                    textSent: Boolean(textAck),
                    mediaSent: true,
                    transport: uploadAck.transport || "file_segment",
                    mediaKind: "file",
                    fileName,
                },
            };
        }
        console.warn(`[QQ] file upload failed, falling back to file segment: ${uploadAck.error || "unknown"}`);
        mediaMessage.push({ type: "file", data: { file: uploadableFileRef, name: fileName } });
    } else if (imageLike) {
        const imageFile = stagedSharedPath || await resolveMediaUrl(mediaUrl, { workspaceDir, readFile });
        mediaMessage.push({ type: "image", data: { file: imageFile } });
    } else if (audioLike) {
        const recordFile = stagedSharedPath || await resolveMediaUrl(mediaUrl, { workspaceDir, readFile });
        mediaMessage.push({ type: "record", data: { file: recordFile } });
    } else if (videoLike) {
        mediaMessage.push({ type: "video", data: { file: uploadableFileRef } });
    } else {
        mediaMessage.push({ type: "file", data: { file: uploadableFileRef, name: fileName } });
    }

    const mediaAck = await sendOneBotMessageWithAck(params.client, params.to, mediaMessage, outboundTimeoutMs);
    if (!mediaAck.ok) {
        const primaryError = mediaAck.error || "unknown";
        console.warn(`[QQ] media send failed url=${mediaUrl} kind=${mediaKind} err=${primaryError}`);
        const errorClass = classifyMediaError(primaryError);
        const uploadAck = await uploadFileToTarget(params.client, params.to, uploadableFileRef, fileName, outboundSizeBytes);
        if (uploadAck.ok) {
            return {
                channel: "qq",
                messageId: resolveOutboundMessageId(uploadAck.data, textAck),
                timestamp: Date.now(),
                meta: {
                    textSent: Boolean(textAck),
                    mediaSent: true,
                    fallbackSent: true,
                    fallbackType: uploadAck.transport || "upload_file",
                    mediaKind,
                    fileName,
                    errorClass,
                    note: `Primary media path failed; fallback upload succeeded. reason=${primaryError}`,
                },
            };
        }
        throw new Error(`Media send failed: ${primaryError} [${errorClass}]`);
    }

    return {
        channel: "qq",
        messageId: resolveOutboundMessageId(mediaAck.data, textAck),
        timestamp: Date.now(),
        meta: {
            textSent: Boolean(textAck),
            mediaSent: true,
            mediaKind,
            fileName,
        },
    };
}

export const qqChannel: ChannelPlugin<ResolvedQQAccount> = {
    id: "qq",
    meta: {
        id: "qq",
        label: "QQ (OneBot)",
        selectionLabel: "QQ",
        docsPath: "extensions/qq",
        blurb: "Connect to QQ via OneBot v11",
    },
    capabilities: {
        chatTypes: ["direct", "group"],
        media: true,
        blockStreaming: true,
        // @ts-ignore
        deleteMessage: true,
    },
    configSchema: (() => {
        const baseSchema = buildChannelConfigSchema(QQConfigSchema) as any;
        return {
            ...baseSchema,
            uiHints: {
                ...(baseSchema.uiHints || {}),
                maxRetries: {
                    label: "自动重试次数",
                    help: "默认 0（关闭）。模型报错或返回空内容时，最多再试几次；次数越大越稳，但等待也会更久。",
                },
                retryDelayMs: {
                    label: "重试间隔（毫秒）",
                    help: "默认预置 3000ms；仅在自动重试次数大于 0 时生效。",
                },
                fastFailErrors: {
                    label: "快速跳过错误关键词",
                    help: "默认关闭（空数组）。填写如 401、Unauthorized、余额不足 后，命中时会直接跳过当前模型。",
                },
                queueDebounceMs: {
                    label: "同会话消息合并窗口（毫秒）",
                    help: "默认 0（关闭）。大于 0 时，短时间连续发来的多条消息会先合并再处理。",
                },
                interruptOnNewMessage: {
                    label: "新消息打断旧回复",
                    help: "默认关闭。同一会话里来了更新的消息时，可优先切换去处理新消息。",
                },
                injectGatewayMeta: {
                    label: "注入隐藏 QQ 网关上下文",
                    help: "默认关闭。开启后会给模型注入不可见的会话来源/触发方式等上下文。",
                },
                blockStreaming: {
                    label: "按消息分块发送",
                    help: "默认开启。推荐保留开启，让 commentary / final 按完整 assistant message 落地，不再只等最后一条最终回复。",
                },
                blockStreamingBreak: {
                    label: "分块发送边界",
                    help: "默认 message_end。每条 assistant message 完成后再发，更适合 QQ 群聊，也能减少工具调用前后的边界丢失。",
                },
                commentaryPayloads: {
                    label: "中间轮次评论实时送达",
                    help: "默认开启。模型在工具调用之间说的可见文本(如“稍等,正在画…”)实时发到 QQ;关闭则只保留回合最终回复。",
                },
                adaptiveGroups: {
                    label: "自适应触发白名单群",
                    help: "群号列表(逗号分隔),空=功能关闭。白名单群里无需 @/关键词,由判定模型按人格+判据决定是否主动插嘴;@提及路径不受影响。",
                },
                adaptiveAdminsOnly: {
                    label: "仅管理员消息触发判定",
                    help: "默认关闭(任何成员消息都可触发判定)。开启后只有 admins 名单成员的新消息会发起判定。",
                },
                adaptiveRecordScope: {
                    label: "窗口记录范围",
                    help: "all=记录所有成员消息(默认);admins=仅记录 admins 名单成员。",
                },
                adaptiveWindowMaxMessages: {
                    label: "窗口最大条数",
                    help: "每群滚动窗口消息上限,默认 60;超出从最旧淘汰(adaptiveWindowMinDays 内受保护)。",
                },
                adaptiveWindowMinDays: {
                    label: "窗口最少保留天数",
                    help: "默认 2 天:安静群的消息不会因为条数上限被过早淘汰。",
                },
                adaptiveCooldownMs: {
                    label: "判定冷却(毫秒)",
                    help: "同一群两次判定最小间隔,默认 120000(2分钟)。",
                },
                adaptiveReplyCooldownMs: {
                    label: "插嘴后冷却(毫秒)",
                    help: "实际发出插嘴回复后的更长冷却,默认 600000(10分钟),防连环插嘴。",
                },
                adaptiveJudgeModel: {
                    label: "判定模型",
                    help: "provider/model 格式,凭据取自 models.providers。默认(留空)=dgx-spark/qwen3.8-flash-next(本地免费)。每次判定含 ~20k tokens 人格头,建议本地/廉价模型。",
                },
                adaptiveReplyCriteria: {
                    label: "插嘴判据",
                    help: "留空时首次启用自动引导生成(模型带人格列出想插嘴的情形)并写入本字段;可随时手改。群内 /adaptive criteria|relearn 亦可管理。",
                },
                adaptiveQuietHours: {
                    label: "静默时段",
                    help: "HH:MM-HH:MM(本地时间,支持跨午夜),时段内不主动插嘴;@提及照常。默认 23:30-08:00,留空关闭。",
                },
                adaptiveDryRun: {
                    label: "只判定不插嘴(dry run)",
                    help: "判定照常跑并写审计日志 /tmp/qq_adaptive.log,但不注入回复。调教判据期用。",
                },
                groupAtCooldownMs: {
                    label: "群 @ 冷却(毫秒)",
                    help: "任何一次 @ 之后,这段时间内该群回复不再 @ 任何人。默认 600000(10分钟)。",
                },
                groupAtSlowMs: {
                    label: "长任务汇报 @ 阈值(毫秒)",
                    help: "响应耗时超过该值才 @ 发起人汇报结果。默认 600000(10分钟);普通即时回复一律不 @。",
                },
                groupAtAdaptive: {
                    label: "主动插嘴时 @ 触发人",
                    help: "默认开启;仍受群 @ 冷却约束(刚 @ 过就不再 @)。",
                },
                enrichReplyForwardContext: {
                    label: "解析 reply/forward 多层上下文",
                    help: "默认开启。会递归展开引用和合并转发内容，方便模型理解‘你在回谁、上下文是什么’。",
                },
                forwardLongReplyThreshold: {
                    label: "长回复转合并转发阈值",
                    help: "final_answer 大于这个字符数时，自动改用 QQ 合并转发发送。默认 300；commentary 仍按普通消息发送。",
                },
                showReplySessionSource: {
                    label: "回复前标注来源会话",
                    help: "默认开启。回复前会自动加上 `(from 主会话)` 或 `(from 会话xxx)`，特别适合用了 /会话 之后快速分辨当前回复来自哪个会话。",
                },
                keywordOnlyTrigger: {
                    label: "群聊仅关键词触发",
                    help: "开启后会忽略 @ 和回复触发；群聊里只有命中关键词才会触发。",
                },
                allowBareGroupCommands: {
                    label: "允许群聊裸 slash 指令",
                    help: "默认关闭。关闭后，/model 这类群聊指令需要配合关键词触发；如果想恢复旧体验再手动开启。",
                },
                            accessToken: {
                    label: "OneBot 访问令牌",
                    help: "需与 NapCat/OneBot 端配置一致；留空表示不鉴权。敏感信息，修改后需保存并重载。",
                },
                adaptiveDebounceMs: {
                    label: "插嘴评估防抖（毫秒）",
                    help: "群里安静这么久之后才开始评估要不要插嘴。默认 8000。",
                },
                adaptiveJudgeMaxRetries: {
                    label: "插嘴judge重试次数",
                    help: "评估小模型调用失败时的重试次数。",
                },
                adaptiveJudgeTimeoutMs: {
                    label: "插嘴judge超时（毫秒）",
                    help: "单次评估模型调用的超时时间。",
                },
                adaptiveMaxPerHour: {
                    label: "每小时插嘴上限",
                    help: "每个群每小时最多自动插嘴几次，节流阀。",
                },
                adaptiveNotifyUser: {
                    label: "插嘴通知对象",
                    help: "评估/插嘴事件额外通知的 QQ 号；默认通知第一个管理员。",
                },
                adaptiveReframeAfterMs: {
                    label: "插嘴框架重发间隔（毫秒）",
                    help: "完整行为框架提醒至少多久重发一次，默认 24 小时。",
                },
                adaptiveReframeEveryN: {
                    label: "每N次注入重发框架",
                    help: "兜底：每 N 次轻量注入强制重发一次完整框架。0=关闭。",
                },
                adaptiveTrace: {
                    label: "插嘴判定轨迹日志",
                    help: "开启后记录每个候选消息的判定过程（QQAdaptive:trace）。",
                },
                adaptiveWindowHardCap: {
                    label: "插嘴窗口消息上限",
                    help: "上下文窗口最多缓存多少条群消息。",
                },
                adminOnlyChat: {
                    label: "仅管理员可用",
                    help: "开启后只有管理员列表里的 QQ 能触发机器人。",
                },
                admins: {
                    label: "管理员QQ号列表",
                    help: "逗号分隔的 QQ 号；拥有会话命令与插嘴框架的权威身份。",
                },
                allowedGroups: {
                    label: "群白名单",
                    help: "允许接入的群号列表；留空表示所有群。",
                },
                antiRiskMode: {
                    label: "风控规避模式",
                    help: "规避 QQ 风控的发送样式（如 URL 处理）。",
                },
                autoApproveRequests: {
                    label: "自动批准执行请求",
                    help: "节点/exec 审批自动通过（危险，默认关闭）。",
                },
                blockedNotifyCooldownMs: {
                    label: "拉黑提示冷却（毫秒）",
                    help: "同一用户命中非管理员拦截提示的最小间隔，避免刷屏。",
                },
                blockedUsers: {
                    label: "封禁QQ号列表",
                    help: "这些 QQ 号的消息直接忽略。",
                },
                bubbleDelayMaxMs: {
                    label: "气泡最长延迟（毫秒）",
                    help: "拟人连发时气泡间延迟的上限。默认 12000（让长气泡保持字数比例感）；嫌慢可调回 4500。",
                },
                bubbleDelayMinMs: {
                    label: "气泡最短延迟（毫秒）",
                    help: "拟人连发时气泡间延迟的下限。默认 800。",
                },
                cacheInboundImagesToLocal: {
                    label: "缓存入站图片到本地",
                    help: "把 QQ 图片下载缓存，便于复读与视觉分析。默认开启。",
                },
                deliverMidTurn: {
                    label: "转发回合中评论",
                    help: "开启后 commentary/中间文本也发到 QQ。默认关闭：只发最终回复（内核会把中途文本并入 final）。",
                },
                emptyReplyFallbackText: {
                    label: "空回复兜底文案",
                    help: "模型没产出可见回复时发送的占位文本。",
                },
                enableDeduplication: {
                    label: "入站消息去重",
                    help: "重复推送的同一条消息只处理一次。",
                },
                enableDynamicModelCatalog: {
                    label: "动态模型目录",
                    help: "允许在会话内查询/切换可用模型清单。默认关闭。",
                },
                enableEmptyReplyFallback: {
                    label: "启用空回复兜底",
                    help: "配合兜底文案使用；关闭后空回复保持静默。",
                },
                enableErrorNotify: {
                    label: "错误通知",
                    help: "回合出错时向来源会话发送错误提示。",
                },
                enableGuilds: {
                    label: "启用频道（Guild）",
                    help: "接入 OneBot 频道/子频道消息。",
                },
                enableQueueNotify: {
                    label: "排队提示",
                    help: "消息进入合并队列时发送排队提示。默认关闭（静默合并体验更好）。",
                },
                enableSessionLockRecovery: {
                    label: "会话锁自愈",
                    help: "检测到 stale 会话写锁时自动回收。默认开启。",
                },
                enableTTS: {
                    label: "启用语音消息",
                    help: "允许发送 QQ 语音气泡。",
                },
                formatMarkdown: {
                    label: "清理Markdown格式",
                    help: "QQ 不渲染 markdown，开启后剥除标记保留纯文本。",
                },
                forwardNodeCharLimit: {
                    label: "转发节点字符上限",
                    help: "合并转发每个节点的最大字符数；0=不拆。",
                },
                forwardNodeName: {
                    label: "转发节点昵称",
                    help: "合并转发里显示的发送者名。",
                },
                historyLimit: {
                    label: "历史消息条数",
                    help: "注入上下文的近期历史消息数量。",
                },
                includeCurrentOutline: {
                    label: "回显当前消息概要",
                    help: "默认关闭：当前消息已是模型输入，回显会双倍占 token。",
                },
                includeSenderInLayers: {
                    label: "上下文包含发送者",
                    help: "层级上下文里是否带发送者昵称/QQ号。",
                },
                maxCharsPerLayer: {
                    label: "每层上下文最大字符",
                    help: "每层（转发/引用/历史）注入上下文的字符上限。",
                },
                maxForwardLayers: {
                    label: "合并转发展开层数",
                    help: "收到合并转发卡片时最多向下展开几层。",
                },
                maxForwardMessagesPerLayer: {
                    label: "每层转发展开条数",
                    help: "合并转发每一层最多展开多少条消息。",
                },
                maxReplyLayers: {
                    label: "引用展开层数",
                    help: "回复引用最多向下追溯几层。",
                },
                maxTotalContextChars: {
                    label: "上下文总字符上限",
                    help: "所有附加层级上下文的总字符数封顶。",
                },
                maxMessageLength: {
                    label: "单条消息最大长度",
                    help: "超过后强制拆断；humanizeBubbles 开启时它同时充当气泡粒度上限——超长段落先按句号、再按逗号断句，硬切只是最后兜底。",
                },
                nonAdminBlockedMessage: {
                    label: "非管理员拦截文案",
                    help: "被拦截时回复的文本；留空则静默。",
                },
                notifyNonAdminBlocked: {
                    label: "提示被拦截的非管理员",
                    help: "关闭后对非管理员完全静默。",
                },
                outboundMediaBridgeToken: {
                    label: "大文件桥接令牌",
                    help: "与 I2DC bridge 服务共享的鉴权 token。",
                },
                outboundMediaBridgeUrl: {
                    label: "大文件桥接地址",
                    help: "超过 OneBot payload 上限的文件先传到该服务再发文件消息。",
                },
                processingPulseText: {
                    label: "脉冲提示文案",
                    help: "长回合期间发出的心跳提示文本。",
                },
                processingStatusDelayMs: {
                    label: "状态卡延迟（毫秒）",
                    help: "回合运行多久之后才开始发处理中提示。",
                },
                processingStatusIntervalMs: {
                    label: "状态卡间隔（毫秒）",
                    help: "处理中提示的最小重复间隔。",
                },
                processingStatusText: {
                    label: "处理中提示文案",
                    help: "回合进行中发出的提示文本。",
                },
                rateLimitMs: {
                    label: "多段发送间隔（毫秒）",
                    help: "非拟人路径下多条消息之间的固定间隔。建议 1000。",
                },
                requireMention: {
                    label: "群内必须@才回",
                    help: "关闭后群里普通聊天也可能触发（配合插嘴策略使用）。",
                },
                sharedMediaContainerDir: {
                    label: "媒体共享目录（容器内）",
                    help: "NapCat 容器内可见的共享落盘路径。",
                },
                sharedMediaHostDir: {
                    label: "媒体共享目录（宿主机）",
                    help: "宿主机侧对应的实际路径。",
                },
                systemPrompt: {
                    label: "QQ 渠道系统提示",
                    help: "追加给 QQ 会话的额外系统提示。",
                },
                typingDelayMsPerChar: {
                    label: "打字速度系数（毫秒/加权字节）",
                    help: "气泡间隔 = 下一条消息的加权长度（中文计 2、英文计 1）× 本系数，再按最短/最长延迟夹取。默认 280 ≈ 中文 85 字/分、英文 45 词/分的人类打字速度。",
                },
                stripTrailingPeriod: {
                    label: "去掉气泡结尾句号",
                    help: "默认开启。每条气泡结尾的单个。或 . 会被去掉，更像人打的字；结尾是 ... 或 。。。 这类连续点号时按省略号保留。",
                },
                humanizeBubbles: {
                    label: "拟人化分气泡",
                    help: "回复按段落拆成多条气泡依次发送（段落超过单条消息最大长度时按句读断）。开启时长回复不再转合并转发卡。",
                },
                wsUrl: {
                    label: "OneBot WS 地址",
                    help: "NapCat/OneBotv11 WebSocket 连接地址。",
                },
},
        };
    })(),
    config: {
        listAccountIds: (cfg) => {
            // @ts-ignore
            const qq = cfg.channels?.qq;
            if (!qq) return [];
            if (qq.accounts) return Object.keys(qq.accounts);
            return [DEFAULT_ACCOUNT_ID];
        },
        resolveAccount: (cfg, accountId) => {
            const id = accountId ?? DEFAULT_ACCOUNT_ID;
            // @ts-ignore
            const qq = cfg.channels?.qq;
            const accountConfig = id === DEFAULT_ACCOUNT_ID ? qq : qq?.accounts?.[id];
            return {
                accountId: id,
                name: accountConfig?.name ?? "QQ Default",
                enabled: true,
                configured: Boolean(accountConfig?.wsUrl),
                tokenSource: accountConfig?.accessToken ? "config" : "none",
                config: accountConfig || {},
            };
        },
        defaultAccountId: () => DEFAULT_ACCOUNT_ID,
        describeAccount: (acc) => ({
            accountId: acc.accountId,
            configured: acc.configured,
            blockStreaming: acc.config.blockStreaming ?? true,
            blockStreamingBreak: acc.config.blockStreamingBreak ?? "message_end",
            forwardLongReplyThreshold: acc.config.forwardLongReplyThreshold ?? 300,
        }),
    },
    directory: {
        listPeers: async ({ accountId }) => {
            const client = getClientForAccount(accountId || DEFAULT_ACCOUNT_ID);
            if (!client) return [];
            try {
                const friends = await client.getFriendList();
                return friends.map(f => ({
                    kind: "user" as const,
                    id: String(f.user_id),
                    name: f.remark || f.nickname,
                    raw: { ...f }
                }));
            } catch (e) {
                return [];
            }
        },
        listGroups: async ({ accountId, cfg }) => {
            const client = getClientForAccount(accountId || DEFAULT_ACCOUNT_ID);
            if (!client) return [];
            const list: any[] = [];

            try {
                const groups = await client.getGroupList();
                list.push(...groups.map(g => ({
                    kind: "group" as const,
                    id: String(g.group_id),
                    name: g.group_name,
                    raw: { ...g }
                })));
            } catch (e) { }

            // @ts-ignore
            const enableGuilds = cfg?.channels?.qq?.enableGuilds ?? true;
            if (enableGuilds) {
                try {
                    const guilds = await client.getGuildList();
                    list.push(...guilds.map(g => ({
                        kind: "channel" as const,
                        id: `guild:${g.guild_id}`,
                        name: `[频道] ${g.guild_name}`,
                        raw: { ...g }
                    })));
                } catch (e) { }
            }
            return list;
        }
    },
    status: {
        probeAccount: async ({ account, timeoutMs }) => {
            if (!account.config.wsUrl) return { ok: false, error: "Missing wsUrl" };

            const runningClient = clients.get(account.accountId);
            if (runningClient) {
                try {
                    const info = await Promise.race([
                        runningClient.getLoginInfo(),
                        new Promise((_, reject) => setTimeout(() => reject(new Error("Probe timeout")), timeoutMs || 5000)),
                    ]);
                    const data = info as any;
                    return {
                        ok: true,
                        bot: { id: String(data?.user_id ?? ""), username: data?.nickname },
                    };
                } catch (err) {
                    return { ok: false, error: String(err) };
                }
            }

            const client = new OneBotClient({
                wsUrl: account.config.wsUrl,
                accessToken: account.config.accessToken,
            });

            return new Promise((resolve) => {
                const timer = setTimeout(() => {
                    client.disconnect();
                    resolve({ ok: false, error: "Connection timeout" });
                }, timeoutMs || 5000);

                client.on("connect", async () => {
                    try {
                        const info = await client.getLoginInfo();
                        clearTimeout(timer);
                        client.disconnect();
                        resolve({
                            ok: true,
                            bot: { id: String(info.user_id), username: info.nickname }
                        });
                    } catch (e) {
                        clearTimeout(timer);
                        client.disconnect();
                        resolve({ ok: false, error: String(e) });
                    }
                });

                client.on("error", (err) => {
                    clearTimeout(timer);
                    client.disconnect();
                    resolve({ ok: false, error: String(err) });
                });

                client.connect();
            });
        },
        buildAccountSnapshot: ({ account, runtime, probe }) => {
            return {
                accountId: account.accountId,
                name: account.name,
                enabled: account.enabled,
                configured: account.configured,
                running: runtime?.running ?? false,
                lastStartAt: runtime?.lastStartAt ?? null,
                lastError: runtime?.lastError ?? null,
                probe,
            };
        }
    },
    setup: {
        resolveAccountId: ({ accountId }) => normalizeAccountId(accountId),
        applyAccountName: ({ cfg, accountId, name }) =>
            applyAccountNameToChannelSection({ cfg, channelKey: "qq", accountId, name }),
        validateInput: ({ input }) => null,
        applyAccountConfig: ({ cfg, accountId, input }) => {
            const setupInput = input as QQSetupInput;
            const namedConfig = applyAccountNameToChannelSection({
                cfg,
                channelKey: "qq",
                accountId,
                name: setupInput.name,
            });

            const next = accountId !== DEFAULT_ACCOUNT_ID
                ? migrateBaseNameToDefaultAccount({ cfg: namedConfig, channelKey: "qq" })
                : namedConfig;

            const newConfig = {
                wsUrl: setupInput.wsUrl || setupInput.url || "ws://localhost:3001",
                accessToken: setupInput.accessToken,
                enabled: true,
            };

            if (accountId === DEFAULT_ACCOUNT_ID) {
                return {
                    ...next,
                    channels: {
                        ...next.channels,
                        qq: { ...next.channels?.qq, ...newConfig }
                    }
                };
            }

            return {
                ...next,
                channels: {
                    ...next.channels,
                    qq: {
                        ...next.channels?.qq,
                        enabled: true,
                        accounts: {
                            ...next.channels?.qq?.accounts,
                            [accountId]: {
                                ...next.channels?.qq?.accounts?.[accountId],
                                ...newConfig
                            }
                        }
                    }
                }
            };
        }
    },
    gateway: {
        startAccount: async (ctx) => {
            const { account, cfg } = ctx;
            await ensureLegacyQQSessionMigration();
            const config = account.config;
            accountConfigs.set(account.accountId, config);

            const adminIds = [...new Set(parseIdListInput(config.admins as string | number | Array<string | number> | undefined))];
            const allowedGroupIds = [...new Set(parseIdListInput(config.allowedGroups as string | number | Array<string | number> | undefined))];
            const blockedUserIds = [...new Set(parseIdListInput(config.blockedUsers as string | number | Array<string | number> | undefined))];
            const blockedNotifyCooldownMs = Math.max(0, Number(config.blockedNotifyCooldownMs ?? 10000));

            // ── adaptive group trigger: 配置快照 + 窗口重载 + 判据引导 ──
            adaptive.loadPersistedWindows();
            const adaptiveCfg = adaptive.adaptiveConfigure(account.accountId, config as any, {
                adminIds,
                selfIdGetter: () => clients.get(account.accountId)?.getSelfId(),
            });
            adaptive.attachSender(account.accountId, {
                sendPrivate: (uid, text) => { clients.get(account.accountId)?.sendPrivateMsg(Number(uid), text); },
            });
            if (adaptiveCfg.enabled) void adaptive.bootstrapCriteriaIfNeeded(account.accountId);

            if (!config.wsUrl) throw new Error("QQ: wsUrl is required");

            const existingLiveClient = clients.get(account.accountId);
            if (existingLiveClient?.isConnected()) {
                console.log(`[QQ] Existing live client detected for account ${account.accountId}; skip duplicate start`);
                await new Promise<void>((resolve) => {
                    if (ctx.abortSignal.aborted) {
                        resolve();
                        return;
                    }
                    ctx.abortSignal.addEventListener("abort", () => resolve(), { once: true });
                });
                return;
            }
            const accountGen = (accountStartGeneration.get(account.accountId) || 0) + 1;
            accountStartGeneration.set(account.accountId, accountGen);

            // 1. Prevent multiple clients for the same account
            const existingSet = allClientsByAccount.get(account.accountId);
            if (existingSet && existingSet.size > 0) {
                console.log(`[QQ] Disconnecting ${existingSet.size} stale client(s) for account ${account.accountId}`);
                for (const stale of existingSet) {
                    try { stale.disconnect(); } catch { }
                }
                existingSet.clear();
            }
            const existingClient = clients.get(account.accountId);
            if (existingClient) {
                console.log(`[QQ] Stopping existing client for account ${account.accountId} before restart`);
                existingClient.disconnect();
            }

            const client = new OneBotClient({
                wsUrl: config.wsUrl,
                accessToken: config.accessToken,
            });

            const isStaleGeneration = () => accountStartGeneration.get(account.accountId) !== accountGen;

            clients.set(account.accountId, client);
            const clientSet = allClientsByAccount.get(account.accountId) || new Set<OneBotClient>();
            clientSet.add(client);
            allClientsByAccount.set(account.accountId, clientSet);
            ensureGlobalProcessedMsgCleanupTimer();

            client.on("connect", async () => {
                if (isStaleGeneration()) {
                    console.log(`[QQ] Ignore stale client connect for account ${account.accountId} gen=${accountGen}`);
                    client.disconnect();
                    return;
                }
                console.log(`[QQ] Connected account ${account.accountId}`);
                try {
                    const info = await client.getLoginInfo();
                    if (info && info.user_id) client.setSelfId(info.user_id);
                    if (info && info.nickname) console.log(`[QQ] Logged in as: ${info.nickname} (${info.user_id})`);
                    getQQRuntime().channel.activity.record({
                        channel: "qq", accountId: account.accountId, direction: "inbound",
                    });
                } catch (err) { }
            });

            client.on("heartbeat", () => {
                if (isStaleGeneration()) return;
                getQQRuntime().channel.activity.record({
                    channel: "qq",
                    accountId: account.accountId,
                    direction: "inbound",
                });
            });

            client.on("request", (event) => {
                if (isStaleGeneration()) return;
                if (config.autoApproveRequests) {
                    if (event.request_type === "friend") client.setFriendAddRequest(event.flag, true);
                    else if (event.request_type === "group") client.setGroupAddRequest(event.flag, event.sub_type, true);
                }
            });

            client.on("notice", (event) => {
                if (isStaleGeneration()) return;
                // Swallow OneBot notices: they are system notifications (e.g.
                // "file received by the other side"), not user messages.
                // Previously these fell into the message path as EMPTY text,
                // which made the model reply "I didn't receive any text..."
                const noticeType = (event as any)?.notice_type ?? "unknown";
                const target = (event as any)?.group_id ? `group:${(event as any).group_id}` : (event as any)?.user_id ? `user:${(event as any).user_id}` : "-";
                // 群消息撤回 → 同步清理自适应窗口条目(judge 不应看到已撤回的话)
                if (noticeType === "group_recall" && (event as any)?.group_id && (event as any)?.message_id) {
                    adaptive.onRecall(account.accountId, String((event as any).group_id), String((event as any).message_id));
                }
                console.log(`[QQ] notice swallowed type=${noticeType} target=${target}`);
            });

            const onMessageEvent = async (event: any) => {
                try {
                    if (isStaleGeneration()) return;
                    getQQRuntime().channel.activity.record({
                        channel: "qq",
                        accountId: account.accountId,
                        direction: "inbound",
                    });
                    if (event.post_type === "message") {
                        const rawPreview = typeof event.raw_message === "string"
                            ? event.raw_message.replace(/\s+/g, " ").slice(0, 160)
                            : "";
                        if (rawPreview.includes("/") || rawPreview.includes("临时") || rawPreview.includes("会话")) {
                            console.log(
                                `[QQEVT] inbound type=${event.message_type ?? "-"} group=${event.group_id ?? "-"} user=${event.user_id ?? "-"} msg="${rawPreview}"`
                            );
                        }
                    }
                    if (event.post_type === "meta_event") {
                        if (event.meta_event_type === "lifecycle" && event.sub_type === "connect" && event.self_id) client.setSelfId(event.self_id);
                        return;
                    }

                    if (event.post_type === "notice" && event.notice_type === "notify" && event.sub_type === "poke") {
                        if (String(event.target_id) === String(client.getSelfId())) {
                            const pokeUid = String(event.user_id ?? "");
                            const pokeGidKey = String(event.group_id || "dm");
                            let pokeName = getCachedMemberName(pokeGidKey, pokeUid) || "";
                            if (!pokeName) {
                                try {
                                    const info = event.group_id
                                        ? await client.getGroupMemberInfo(Number(event.group_id), Number(pokeUid))
                                        : await client.getStrangerInfo(Number(pokeUid));
                                    pokeName = String(info?.card || info?.remark || info?.nick || info?.nickname || "").trim();
                                    if (pokeName) setCachedMemberName(pokeGidKey, pokeUid, pokeName);
                                } catch { /* fall back to uid */ }
                            }
                            if (!pokeName) pokeName = pokeUid || "someone";
                            event.sender = { ...(event.sender || {}), user_id: event.user_id, nickname: pokeName, card: pokeName };
                            event.post_type = "message";
                            event.message_type = event.group_id ? "group" : "private";
                            event.raw_message = `[动作] ${pokeName} 戳了你一下`;
                            event.message = [{ type: "text", data: { text: event.raw_message } }];
                        } else return;
                    }

                    if (event.post_type !== "message") return;

                    // NapCat emits an EMPTY message event (message: [], no
                    // segments, no raw_message) as a file-delivery receipt when
                    // the other side receives a file the bot sent. It carries
                    // zero user content — dropping it prevents phantom empty
                    // turns ("I didn't receive any text in your message...").
                    if (Array.isArray(event.message) && event.message.length === 0 && !event.raw_message) {
                        console.log(`[QQ] dropped empty message event (file-delivery receipt?) user=${event.user_id ?? "-"} mtype=${event.message_type ?? "-"}`);
                        return;
                    }

                    // 2. Dynamic self-message filtering
                    const selfId = client.getSelfId() || event.self_id;
                    if (selfId && String(event.user_id) === String(selfId)) return;

                    if (config.enableDeduplication !== false && event.message_id) {
                        const msgIdKey = `${account.accountId}:${event.self_id ?? ""}:${event.message_type ?? ""}:${event.group_id ?? ""}:${event.user_id ?? ""}:${String(event.message_id)}`;
                        if (globalProcessedMsgIds.has(msgIdKey)) return;
                        globalProcessedMsgIds.add(msgIdKey);
                    }

                    const isGroup = event.message_type === "group";
                    const isGuild = event.message_type === "guild";

                    if (isGuild && !config.enableGuilds) return;

                    const userId = event.user_id;
                    const groupId = event.group_id;
                    const guildId = event.guild_id;
                    const channelId = event.channel_id;

                    const inboundRawMessage = typeof event.raw_message === "string" ? event.raw_message : "";
                    let text = inboundRawMessage || "";
                    const fileHints: QQInboundAttachmentHint[] = [];
                    const audioHints: QQInboundAttachmentHint[] = [];
                    const imageHints: string[] = [];
                    const imageHintMeta = new Map<string, { fileName?: string; mimeType?: string }>();

                    if (Array.isArray(event.message)) {
                        let resolvedText = "";
                        for (const seg of event.message) {
                            if (seg.type === "text") resolvedText += seg.data?.text || "";
                            else if (seg.type === "at") {
                                let name = seg.data?.qq;
                                if (name !== "all" && isGroup) {
                                    const cached = getCachedMemberName(String(groupId), String(name));
                                    if (cached) name = cached;
                                    else {
                                        try {
                                            const info = await (client as any).sendWithResponse("get_group_member_info", { group_id: groupId, user_id: name });
                                            name = info?.card || info?.nickname || name;
                                            setCachedMemberName(String(groupId), String(seg.data.qq), name);
                                        } catch (e) { }
                                    }
                                }
                                resolvedText += ` @${name} `;
                            } else if (seg.type === "record") {
                                const audioHint = await collectAudioHintFromOneBotSegment(seg);
                                rememberAttachmentHint(audioHints, audioHint);
                                resolvedText += ` [语音消息]${seg.data?.text ? `(${seg.data.text})` : ""}`;
                            }
                            else if (seg.type === "image") {
                                const imageUrl = await resolveOneBotImageUrl(client, seg);
                                if (imageUrl) {
                                    rememberImageHint(imageHints, imageHintMeta, {
                                        url: imageUrl,
                                        fileName: typeof seg.data?.file === "string" ? guessFileName(seg.data.file) : undefined,
                                        mimeType: inferImageMimeType(typeof seg.data?.file === "string" ? seg.data.file : undefined),
                                    });
                                    resolvedText += ` [图片: ${imageUrl}]`;
                                } else {
                                    resolvedText += " [图片]";
                                }
                            }
                            else if (seg.type === "video") {
                                const videoHint = await collectVideoHintFromOneBotSegment(seg);
                                rememberAttachmentHint(fileHints, videoHint);
                                if (videoHint?.url) resolvedText += ` [视频: ${videoHint.url}]`;
                                else resolvedText += " [视频消息]";
                            }
                            else if (seg.type === "json") resolvedText += " [卡片消息]";
                            else if (seg.type === "forward" && seg.data?.id) {
                                try {
                                    const forwardData = await client.getForwardMsg(seg.data.id);
                                    if (forwardData?.messages) {
                                        resolvedText += "\n[转发聊天记录]:";
                                        for (const m of forwardData.messages.slice(0, 10)) {
                                            resolvedText += `\n${m.sender?.nickname || m.user_id}: ${cleanCQCodes(m.content || m.raw_message)}`;
                                        }
                                    }
                                } catch (e) { }
                            } else if (seg.type === "file") {
                                const fileHint = await collectFileHintFromOneBotSegment(client, seg, { groupId: isGroup ? groupId : undefined, userId });
                                rememberAttachmentHint(fileHints, fileHint);
                                const shortHint = fileHint?.url
                                    ? ` [文件: ${fileHint.name}, 下载=${fileHint.url}]`
                                    : fileHint?.fileId
                                        ? ` [文件: ${fileHint.name}, file_id=${fileHint.fileId}${fileHint.busid ? `, busid=${fileHint.busid}` : ""}]`
                                        : ` [文件: ${fileHint?.name || "未命名"}]`;
                                resolvedText += shortHint;
                            }
                        }
                        if (resolvedText) text = resolvedText;
                    }

                    if (!text.trim() && Array.isArray(event.message)) {
                        console.log(`[QQ] EMPTY-MSG post=${event.post_type} mtype=${event.message_type ?? "-"} sub=${event.sub_type ?? "-"} notice=${event.notice_type ?? "-"} segs=${JSON.stringify((event.message as any[]).map((s: any) => s?.type)).slice(0, 120)} raw=${JSON.stringify(event).slice(0, 500)}`);
                    }

                    if (blockedUserIds.includes(userId)) return;
                    if (isGroup && allowedGroupIds.length && !allowedGroupIds.includes(groupId)) return;

                    const isAdmin = adminIds.includes(userId);
                    await ensureTempSessionSlotsLoaded();
                    const threadSessionKey = buildTempThreadKey(account.accountId, isGroup, isGuild, groupId, guildId, channelId, userId);
                    let activeTempSlot = getTempSessionSlot(threadSessionKey);
                    const extractedTextFromSegments = Array.isArray(event.message)
                        ? event.message
                            .filter((seg) => seg?.type === "text")
                            .map((seg) => String(seg.data?.text || ""))
                            .join(" ")
                            .trim()
                        : "";
                    const keywordTriggers = parseKeywordTriggersInput(config.keywordTriggers as string | string[] | undefined);
                    // Some OneBot variants may not emit text segments for plain messages.
                    // Fall back to already-normalized text to avoid losing slash commands.
                    const commandTextCandidate = normalizeSlashVariants(extractedTextFromSegments || text.trim());
                    const extractedInlineCommand = extractLeadingInlineCommand(commandTextCandidate, keywordTriggers);
                    const inlineCommand = extractedInlineCommand.command;
                    if (inlineCommand) {
                        const shortInline = inlineCommand.replace(/\s+/g, " ").slice(0, 160);
                        console.log(`[QQCMD] inbound user=${userId} group=${groupId ?? "-"} admin=${isAdmin} cmd="${shortInline}"`);
                    }
                    const normalizedCommandKey = inlineCommand
                        ? `${account.accountId}:${event.message_type ?? ""}:${String(groupId ?? "")}:${String(guildId ?? "")}:${String(channelId ?? "")}:${String(userId ?? "")}:${inlineCommand.replace(/\s+/g, " ").toLowerCase()}`
                        : "";
                    const hasKeywordTriggerInCommandText = extractedInlineCommand.keywordPrefixed;
                    const allowBareGroupCommands = config.allowBareGroupCommands === true;
                    const allowGroupInlineCommand = !isGroup || allowBareGroupCommands || hasKeywordTriggerInCommandText;
                    const bareInlineCommandOnly = Boolean(inlineCommand) && extractedInlineCommand.bareCommand;
                    if (normalizedCommandKey && markAndCheckRecentCommandDuplicate(normalizedCommandKey)) {
                        console.log(`[QQ] dropped duplicate command key=${normalizedCommandKey}`);
                        return;
                    }
                    if (isGroup && inlineCommand && !allowGroupInlineCommand && bareInlineCommandOnly) {
                        const shortInline = inlineCommand.replace(/\s+/g, " ").slice(0, 160);
                        console.log(`[QQCMD] ignored bare group command without keyword user=${userId} group=${groupId ?? "-"} cmd="${shortInline}"`);
                        return;
                    }

                    let forceTriggered = false;
                    if (inlineCommand && (!isGroup || allowGroupInlineCommand)) {
                        text = inlineCommand;
                        forceTriggered = true;
                    }
                    if (isGroup && /^\/models\b/i.test(inlineCommand)) {
                        if (!isAdmin) return;
                    } else if (isGroup && /^\/model\b/i.test(inlineCommand)) {
                        if (!isAdmin) return;
                    } else if (isGroup && /^\/newsession\b/i.test(inlineCommand)) {
                        if (!isAdmin) return;
                        text = "/newsession";
                    }
                    else if (isGroup && /^\/(会话重命名|临时重命名|tmprename|会话结束|临时结束|tmpend|会话列表|临时列表|tmplist|会话状态|临时状态|tmpstatus|退出会话|退出临时|exittemp|会话|临时|tmp)(?=\s|$)/i.test(inlineCommand)) {
                        if (!isAdmin) {
                            console.warn(`[QQCMD] session command denied: non-admin user=${userId} group=${groupId ?? "-"}`);
                            if (config.notifyNonAdminBlocked) {
                                client.sendGroupMsg(groupId, `[CQ:at,qq=${userId}] 当前仅管理员可使用会话命令。`);
                            }
                            return;
                        }
                        text = inlineCommand;
                        console.log(`[QQCMD] session command accepted user=${userId} group=${groupId ?? "-"}`);
                    }
                    else if (isGroup && /^\/grok_draw\b/i.test(inlineCommand)) {
                        if (!isAdmin) return;
                        text = inlineCommand;
                    }
                    else if (isGroup && /^\/modelsync\b/i.test(inlineCommand)) {
                        if (!isAdmin) return;
                        text = "/modelsync";
                    }
                    else if (isGroup && /^\/adaptive\b/i.test(inlineCommand)) {
                        if (!isAdmin) return;
                        text = inlineCommand;
                    }

                    const normalizedTextForCommand = normalizeSlashVariants(text).trim();
                    const allowLocalSlashCommandExecution = !isGroup || forceTriggered || allowBareGroupCommands;
                    if (!isGuild && isAdmin && normalizedTextForCommand.startsWith('/') && allowLocalSlashCommandExecution) {
                        const parts = normalizedTextForCommand.split(/\s+/);
                        const cmd = parts[0];
                        const baseFromIdForCommand = isGroup
                            ? String(groupId)
                            : isGuild
                                ? `guild:${guildId}:${channelId}`
                                : String(userId);

                        if (cmd === '/会话' || cmd === '/临时' || cmd === '/tmp') {
                            const rawArg = parts.slice(1).join(' ').trim();
                            if (!rawArg) {
                                const current = activeTempSlot
                                    ? `当前会话: ${activeTempSlot}`
                                    : "当前会话: 默认会话";
                                const usage = `[OpenClawd QQ]
${current}
用法:
/会话 <名称> 新建或进入会话
/会话 <序号> 切换到已有会话
/会话重命名 <新名称> 重命名当前会话
/退出会话 回到默认会话
/会话状态 查看当前会话
/会话列表 查看已有会话
/会话结束 结束当前会话`;
                                if (isGroup) client.sendGroupMsg(groupId, usage); else client.sendPrivateMsg(userId, usage);
                                return;
                            }
                            if (/^\d+$/.test(rawArg)) {
                                const requestedIndex = Number(rawArg);
                                const selectedTarget = resolveSessionCommandTargetByIndex(threadSessionKey, requestedIndex);
                                if (!selectedTarget) {
                                    const maxIndex = listSessionCommandTargets(threadSessionKey).length;
                                    const msg = `[OpenClawd QQ]\n未找到序号 ${requestedIndex} 对应的会话。\n当前可用序号：1-${maxIndex}\n可先用 /会话列表 查看。`;
                                    if (isGroup) client.sendGroupMsg(groupId, msg); else client.sendPrivateMsg(userId, msg);
                                    return;
                                }
                                const isAlreadyActive = selectedTarget.slot
                                    ? selectedTarget.slot === activeTempSlot
                                    : !activeTempSlot;
                                if (isAlreadyActive) {
                                    const msg = `[OpenClawd QQ]\n当前已在${selectedTarget.slot ? `会话: ${selectedTarget.label}` : "默认会话"}。`;
                                    if (isGroup) client.sendGroupMsg(groupId, msg); else client.sendPrivateMsg(userId, msg);
                                    return;
                                }
                                await setTempSessionSlot(threadSessionKey, selectedTarget.slot);
                                activeTempSlot = selectedTarget.slot;
                                const msg = selectedTarget.slot
                                    ? `[OpenClawd QQ]\n✅ 已切换到会话: ${selectedTarget.label}`
                                    : `[OpenClawd QQ]\n✅ 已切换到默认会话。`;
                                if (isGroup) client.sendGroupMsg(groupId, msg); else client.sendPrivateMsg(userId, msg);
                                return;
                            }
                            const requested = sanitizeTempSlotName(rawArg);
                            if (!requested) {
                                const msg = `[OpenClawd QQ]\n会话名称不能为空。\n用法：/会话 <名称>`;
                                if (isGroup) client.sendGroupMsg(groupId, msg); else client.sendPrivateMsg(userId, msg);
                                return;
                            }
                            await setTempSessionSlot(threadSessionKey, requested);
                            activeTempSlot = requested;
                            const msg = `[OpenClawd QQ]
✅ 已进入会话: ${requested}
后续消息将写入该会话，不占用默认会话。\n可用命令：/会话状态 /会话列表 /会话重命名 /退出会话 /会话结束`;
                            if (isGroup) client.sendGroupMsg(groupId, msg); else client.sendPrivateMsg(userId, msg);
                            return;
                        }

                        if (cmd === '/会话重命名' || cmd === '/临时重命名' || cmd === '/tmprename') {
                            if (!activeTempSlot) {
                                const msg = `[OpenClawd QQ]\n当前在默认会话中，无法重命名。\n先用 /会话 <名称> 进入命名会话。`;
                                if (isGroup) client.sendGroupMsg(groupId, msg); else client.sendPrivateMsg(userId, msg);
                                return;
                            }
                            const renamed = sanitizeTempSlotName(parts.slice(1).join(' '));
                            if (!renamed) {
                                const msg = `[OpenClawd QQ]\n用法：/会话重命名 <新名称>`;
                                if (isGroup) client.sendGroupMsg(groupId, msg); else client.sendPrivateMsg(userId, msg);
                                return;
                            }
                            const oldName = activeTempSlot;
                            await setTempSessionSlot(threadSessionKey, renamed);
                            activeTempSlot = renamed;
                            const msg = `[OpenClawd QQ]\n✅ 会话已重命名：${oldName} -> ${renamed}`;
                            if (isGroup) client.sendGroupMsg(groupId, msg); else client.sendPrivateMsg(userId, msg);
                            return;
                        }

                        if (cmd === '/退出会话' || cmd === '/退出临时' || cmd === '/exittemp') {
                            if (!activeTempSlot) {
                                const msg = `[OpenClawd QQ]
当前已在默认会话中。`;
                                if (isGroup) client.sendGroupMsg(groupId, msg); else client.sendPrivateMsg(userId, msg);
                                return;
                            }
                            const prev = activeTempSlot;
                            await setTempSessionSlot(threadSessionKey, null);
                            activeTempSlot = null;
                            const msg = `[OpenClawd QQ]
✅ 已退出会话: ${prev}
当前已回到默认会话。`;
                            if (isGroup) client.sendGroupMsg(groupId, msg); else client.sendPrivateMsg(userId, msg);
                            return;
                        }

                        if (cmd === '/会话状态' || cmd === '/临时状态' || cmd === '/tmpstatus') {
                            const effective = buildEffectiveFromId(baseFromIdForCommand, activeTempSlot);
                            const msg = `[OpenClawd QQ]
当前会话: ${activeTempSlot ? `会话(${activeTempSlot})` : '默认会话'}
会话键ID: ${effective}`;
                            if (isGroup) client.sendGroupMsg(groupId, msg); else client.sendPrivateMsg(userId, msg);
                            return;
                        }

                        if (cmd === '/会话列表' || cmd === '/临时列表' || cmd === '/tmplist') {
                            await reloadTempSessionStateFromDisk();
                            activeTempSlot = getTempSessionSlot(threadSessionKey);
                            const slots = getTempSessionHistory(threadSessionKey);
                            console.log(`[QQ] /会话列表 thread=${threadSessionKey} slots=${slots.length}`);
                            try {
                                const rawState = await fs.readFile(TEMP_SESSION_STATE_FILE, "utf-8");
                                const parsedState = JSON.parse(rawState) as TempSessionState;
                                const diskSlots = Array.isArray(parsedState?.history?.[threadSessionKey])
                                    ? parsedState.history![threadSessionKey]!.length
                                    : 0;
                                console.error(`[QQDBG] /会话列表 thread=${threadSessionKey} mem=${slots.length} disk=${diskSlots}`);
                            } catch (err) {
                                console.error(`[QQDBG] /会话列表 read-state-failed thread=${threadSessionKey} err=${String(err)}`);
                            }
                            const rendered = renderSessionCommandTargetList(threadSessionKey, activeTempSlot);
                            const msg = `[OpenClawd QQ]\n会话列表：\n${rendered}\n使用 /会话 <名称> 新建或进入，/会话 <序号> 切换`;
                            if (isGroup) client.sendGroupMsg(groupId, msg); else client.sendPrivateMsg(userId, msg);
                            return;
                        }

                        if (cmd === '/会话结束' || cmd === '/临时结束' || cmd === '/tmpend') {
                            if (!activeTempSlot) {
                                const msg = `[OpenClawd QQ]
当前在默认会话中，默认会话无需结束。`;
                                if (isGroup) client.sendGroupMsg(groupId, msg); else client.sendPrivateMsg(userId, msg);
                                return;
                            }
                            const runtimeForEnd = getQQRuntime();
                            const tempFromId = buildEffectiveFromId(baseFromIdForCommand, activeTempSlot);
                            const routeForEnd = runtimeForEnd.channel.routing.resolveAgentRoute({
                                cfg,
                                channel: "qq",
                                accountId: account.accountId,
                                peer: {
                                    kind: isGuild ? "channel" : (isGroup ? "group" : "direct"),
                                    id: tempFromId,
                                },
                            });
                            const storePathForEnd = resolveInboundSessionEnvelopeContext({
                                cfg,
                                agentId: routeForEnd.agentId,
                                sessionKey: routeForEnd.sessionKey,
                            }).storePath;
                            await resetSessionByKey(storePathForEnd, routeForEnd.sessionKey);
                            await setTempSessionSlot(threadSessionKey, null);
                            const msg = `[OpenClawd QQ]
✅ 会话 ${activeTempSlot} 已结束并清空，已回到默认会话。`;
                            activeTempSlot = null;
                            if (isGroup) client.sendGroupMsg(groupId, msg); else client.sendPrivateMsg(userId, msg);
                            return;
                        }
                        if (cmd === '/models' || (cmd === '/model' && (!parts[1] || /^list$/i.test(parts[1])))) {
                            const dynamicModelCatalogEnabled = config.enableDynamicModelCatalog === true;
                            console.log(`[QQCMD] local model catalog user=${userId} group=${groupId ?? "-"} dynamic=${String(dynamicModelCatalogEnabled)}`);
                            const catalog = await buildModelCatalogText(dynamicModelCatalogEnabled);
                            if (isGroup) {
                                const sentAsForward = await sendLongTextAsForwardMessage({
                                    client,
                                    groupId,
                                    text: catalog,
                                    nodeName: (config.forwardNodeName || "OpenClaw").trim() || "OpenClaw",
                                    nodeUin: String(client.getSelfId() || userId),
                                    nodeCharLimit: 0,
                                });
                                if (sentAsForward) return;
                            }
                            const chunks = splitLongText(catalog, 2800);
                            for (const chunk of chunks) {
                                if (isGroup) client.sendGroupMsg(groupId, chunk);
                                else client.sendPrivateMsg(userId, chunk);
                                if (config.rateLimitMs > 0) await sleep(Math.min(config.rateLimitMs, 800));
                            }
                            return;
                        }
                        if (cmd === '/modelsync') {
                            const startMsg = `[OpenClawd QQ]\n开始同步模型 allowlist（来源：provider /models）...`;
                            if (isGroup) client.sendGroupMsg(groupId, startMsg);
                            else client.sendPrivateMsg(userId, startMsg);
                            const syncResult = await runModelSyncScript();
                            const prefix = syncResult.ok ? "✅" : "❌";
                            const restartHint = syncResult.ok
                                ? `\n\n⚠️ 注意：allowlist 已写入配置，但需要执行 \`openclaw gateway restart\` 后才会生效。`
                                : "";
                            const output = `[OpenClawd QQ]\n${prefix} /modelsync ${syncResult.ok ? "完成" : "失败"}\n${syncResult.text}${restartHint}`;
                            const chunks = splitLongText(output, 2800);
                            for (const chunk of chunks) {
                                if (isGroup) client.sendGroupMsg(groupId, chunk);
                                else client.sendPrivateMsg(userId, chunk);
                                if (config.rateLimitMs > 0) await sleep(Math.min(config.rateLimitMs, 800));
                            }
                            return;
                        }
                        if (cmd === '/newsession') {
                            const runtimeForReset = getQQRuntime();
                            const baseFromIdForReset = isGroup
                                ? String(groupId)
                                : isGuild
                                    ? `guild:${guildId}:${channelId}`
                                    : String(userId);
                            const fromIdForReset = buildEffectiveFromId(baseFromIdForReset, activeTempSlot);
                            const routeForReset = runtimeForReset.channel.routing.resolveAgentRoute({
                                cfg,
                                channel: "qq",
                                accountId: account.accountId,
                                peer: {
                                    kind: isGuild ? "channel" : (isGroup ? "group" : "direct"),
                                    id: fromIdForReset,
                                },
                            });
                            const storePath = resolveInboundSessionEnvelopeContext({
                                cfg,
                                agentId: routeForReset.agentId,
                                sessionKey: routeForReset.sessionKey,
                            }).storePath;
                            const resetOk = await resetSessionByKey(storePath, routeForReset.sessionKey);
                            // 会话被替换 → 上下文清空,下次自适应注入需重发完整框架
                            if (isGroup) adaptive.onSessionReplaced(account.accountId, String(groupId));
                            const notice = resetOk
                                ? "✅ 当前会话已重置。请继续发送你的问题。"
                                : "ℹ️ 当前会话本就为空，已为你准备新会话。";
                            if (isGroup) client.sendGroupMsg(groupId, `[CQ:at,qq=${userId}] ${notice}`);
                            else if (isGuild) client.sendGuildChannelMsg(guildId, channelId, notice);
                            else client.sendPrivateMsg(userId, notice);
                            return;
                        }
                        if (cmd === '/grok_draw') {
                            const prompt = text.trim().slice('/grok_draw'.length).trim();
                            console.log(`[QQ] direct command hit: /grok_draw prompt_len=${prompt.length} group=${groupId || "-"} user=${userId}`);
                            const draw = await grokDrawDirect(prompt);
                            if (draw.ok === false) {
                                const fail = `[OpenClawd QQ]\n❌ ${draw.error}`;
                                if (isGroup) client.sendGroupMsg(groupId, `[CQ:at,qq=${userId}] ${fail}`);
                                else if (isGuild) client.sendGuildChannelMsg(guildId, channelId, fail);
                                else client.sendPrivateMsg(userId, fail);
                                return;
                            }
                            const okMsg = `[CQ:image,file=${draw.url}]`;
                            if (isGroup) client.sendGroupMsg(groupId, okMsg);
                            else if (isGuild) client.sendGuildChannelMsg(guildId, channelId, okMsg);
                            else client.sendPrivateMsg(userId, okMsg);
                            return;
                        }
                        if (cmd === '/adaptive') {
                            const sub = (parts[1] || 'status').toLowerCase();
                            const sendAdaptive = (msg: string) => {
                                if (isGroup) client.sendGroupMsg(groupId, `[CQ:at,qq=${userId}] ${msg}`);
                                else client.sendPrivateMsg(userId, msg);
                            };
                            if (sub === 'status') {
                                sendAdaptive(adaptive.adaptiveStatus(account.accountId, isGroup ? String(groupId) : undefined));
                            } else if (sub === 'criteria') {
                                const criteriaText = parts.slice(2).join(' ').trim();
                                if (!criteriaText) {
                                    const current = adaptive.currentCriteria(account.accountId);
                                    sendAdaptive(current ? `📋 当前插嘴判据:\n${current.slice(0, 3500)}` : "尚无判据(启用白名单群后会自动引导生成,或用 /adaptive criteria <文本> 直接设置)。");
                                } else {
                                    const ok = adaptive.setCriteriaConfig(account.accountId, criteriaText);
                                    sendAdaptive(ok ? "✅ 判据已写入配置(热更新生效)。" : "❌ 配置写入失败,请查看 gateway 日志。");
                                }
                            } else if (sub === 'relearn') {
                                sendAdaptive("🧠 正在重新引导判据(完成后私聊通知第一位 admin)…");
                                void adaptive.relearnCriteria(account.accountId);
                            } else {
                                sendAdaptive("用法: /adaptive status | criteria [新判据文本] | relearn");
                            }
                            return;
                        }
                        if (cmd === '/status') {
                            const activeCount = countActiveTasksForAccount(account.accountId);
                            const statusMsg = `[OpenClawd QQ]\nState: Connected\nSelf ID: ${client.getSelfId()}\nMemory: ${(process.memoryUsage().heapUsed / 1024 / 1024).toFixed(2)} MB\nActiveTasks: ${activeCount}`;
                            if (isGroup) client.sendGroupMsg(groupId, statusMsg); else client.sendPrivateMsg(userId, statusMsg);
                            return;
                        }
                        if (cmd === '/help') {
                            const helpMsg = `[OpenClawd QQ]
/status - 状态
/会话 <名称> - 新建或进入会话
/会话 <序号> - 切换到已有会话
/会话重命名 <新名称> - 重命名当前会话
/退出会话 - 回到默认会话
/会话状态 - 查看当前会话
/会话列表 - 查看已有会话
/会话结束 - 结束当前会话
/newsession - 重置当前会话
/modelsync - 同步模型allowlist（按provider /models）
/mute @用户 [分] - 禁言
/kick @用户 - 踢出
/help - 帮助`;
                            if (isGroup) client.sendGroupMsg(groupId, helpMsg); else client.sendPrivateMsg(userId, helpMsg);
                            return;
                        }
                        if (isGroup && (cmd === '/mute' || cmd === '/ban')) {
                            const targetMatch = text.match(/\[CQ:at,qq=(\d+)\]/);
                            const targetId = targetMatch ? parseInt(targetMatch[1]) : (parts[1] ? parseInt(parts[1]) : null);
                            if (targetId) {
                                client.setGroupBan(groupId, targetId, parts[2] ? parseInt(parts[2]) * 60 : 1800);
                                client.sendGroupMsg(groupId, `已禁言。`);
                            }
                            return;
                        }
                        if (isGroup && cmd === '/kick') {
                            const targetMatch = text.match(/\[CQ:at,qq=(\d+)\]/);
                            const targetId = targetMatch ? parseInt(targetMatch[1]) : (parts[1] ? parseInt(parts[1]) : null);
                            if (targetId) {
                                client.setGroupKick(groupId, targetId);
                                client.sendGroupMsg(groupId, `已踢出。`);
                            }
                            return;
                        }
                    }

                    let repliedMsg: any = null;
                    const replyMsgId = getReplyMessageId(event.message, inboundRawMessage, event);
                    if (config.debugLayerTrace) {
                        const segTypes = Array.isArray(event.message)
                            ? event.message.map((seg) => String(seg?.type || "?")).join(",")
                            : typeof event.message;
                        const inboundForwardIds = collectForwardIdsFromCandidates(event.message, inboundRawMessage);
                        console.log(
                            `[QQLayerTrace] inbound segTypes=${segTypes} rawHasReply=${String(/\[CQ:reply[,]/.test(inboundRawMessage))} rawHasForward=${String(/\[CQ:(?:forward|forward_msg|nodes)[,\]]/.test(inboundRawMessage))} replyMsgId=${replyMsgId || ""} forwardIds=${inboundForwardIds.join(",")}`
                        );
                    }
                    if (replyMsgId) {
                        try { repliedMsg = await client.getMsg(replyMsgId); } catch (err) { }
                    }

                    if (repliedMsg) {
                        try {
                            await hydrateOneBotMessageMedia(client, Array.isArray(repliedMsg.message) ? repliedMsg.message : undefined, {
                                groupId: repliedMsg?.group_id ?? groupId,
                                userId: repliedMsg?.user_id ?? userId,
                            });
                            const replyImageHints = extractImageHints(Array.isArray(repliedMsg.message) ? repliedMsg.message : repliedMsg.raw_message, 5);
                            for (const hint of replyImageHints) {
                                rememberImageHint(imageHints, imageHintMeta, hint);
                            }
                        } catch { }
                    }

                    if (repliedMsg) {
                        try {
                            const replySegments = Array.isArray(repliedMsg.message) ? repliedMsg.message : [];
                            for (const seg of replySegments) {
                                if (seg?.type === "file") {
                                    rememberAttachmentHint(
                                        fileHints,
                                        await collectFileHintFromOneBotSegment(client, seg, { groupId: isGroup ? groupId : undefined, userId }),
                                    );
                                } else if (seg?.type === "video") {
                                    rememberAttachmentHint(fileHints, await collectVideoHintFromOneBotSegment(seg));
                                } else if (seg?.type === "record") {
                                    rememberAttachmentHint(audioHints, await collectAudioHintFromOneBotSegment(seg));
                                }
                            }

                            if (fileHints.length === 0 && typeof repliedMsg.raw_message === "string") {
                                const raw = repliedMsg.raw_message;
                                const fileNameMatch = raw.match(/\[文件[:：]?\s*([^\]]+)\]/);
                                if (fileNameMatch) {
                                    fileHints.push({ kind: "file", name: fileNameMatch[1].trim() || "未命名" });
                                }
                            }
                        } catch { }
                    }

                    // 自适应触发的合成事件:窗口上下文块已含群聊近况,跳过 NapCat
                    // history(否则同一批消息注入两遍,白烧 tokens 还稀释语气)
                    const adaptiveSynthetic = isGroup && adaptive.isSynthetic(event.message_id);
                    let historyContext = "";
                    if (isGroup && config.historyLimit !== 0 && !adaptiveSynthetic) {
                        try {
                            const history = await client.getGroupMsgHistory(groupId);
                            if (history?.messages) {
                                const limit = config.historyLimit || 5;
                                historyContext = history.messages.slice(-(limit + 1), -1).map((m: any) => `${m.sender?.nickname || m.user_id}: ${cleanCQCodes(m.raw_message || "")}`).join("\n");
                            }
                        } catch (e) { }
                    }

                    // ── 自适应群聊触发:白名单群消息先进滚动窗口(所有路径都记录,
                    // 含稍后走正常 dispatch 的消息,保持 judge 上下文连续;
                    // adaptiveSynthetic 已在 historyContext 之前判定) ──
                    let adaptiveEntry: adaptive.AdaptiveWindowEntry | null = null;
                    if (isGroup && !adaptiveSynthetic && adaptive.isAdaptiveGroup(account.accountId, String(groupId))) {
                        adaptiveEntry = adaptive.recordGroupMessage({
                            accountId: account.accountId,
                            groupId: String(groupId),
                            messageId: String(event.message_id ?? Date.now()),
                            ts: (Number(event.time) || 0) * 1000 || Date.now(),
                            userId: String(userId),
                            nickname: String(event.sender?.card || event.sender?.nickname || userId),
                            text,
                            isAdmin,
                            replyToMessageId: typeof replyMsgId !== "undefined" && replyMsgId != null ? String(replyMsgId) : undefined,
                            imageHints: imageHints.slice(0, 5),
                            cacheImages: config.cacheInboundImagesToLocal !== false && imageHints.length > 0
                                ? async () => {
                                    const cached = await cacheImageHintsLocally(imageHints.slice(0, 5), imageHintMeta);
                                    return cached.entries.map((e: any) => ({ url: e.url, path: e.path, type: e.type }));
                                }
                                : undefined,
                        });
                    }

                    const keywordOnlyTrigger = Boolean(config.keywordOnlyTrigger) && isGroup;
                    let isTriggered = forceTriggered || !isGroup || adaptiveSynthetic || /\[动作\][\s\S]{0,32}戳了/.test(text);
                    let keywordTriggered = false;
                    if (!isTriggered && keywordTriggers.length > 0) {
                        for (const kw of keywordTriggers) {
                            if (text.includes(kw)) {
                                isTriggered = true;
                                keywordTriggered = true;
                                break;
                            }
                        }
                    }

                    let mentionedByAt = false;
                    let mentionedByReply = false;

                    const checkMention = isGroup || isGuild;
                    if (keywordOnlyTrigger && !isTriggered) {
                        if (adaptiveEntry) adaptive.considerTrigger(account.accountId, String(groupId), adaptiveEntry);
                        return;
                    }
                    if (checkMention && config.requireMention && !keywordOnlyTrigger && !isTriggered) {
                        const selfId = client.getSelfId();
                        const effectiveSelfId = selfId ?? event.self_id;
                        if (!effectiveSelfId) return;
                        if (Array.isArray(event.message)) {
                            for (const s of event.message) {
                                if (s.type === "at" && (String(s.data?.qq) === String(effectiveSelfId) || s.data?.qq === "all")) {
                                    mentionedByAt = true;
                                    break;
                                }
                            }
                        } else if (text.includes(`[CQ:at,qq=${effectiveSelfId}]`)) {
                            mentionedByAt = true;
                        }
                        if (!mentionedByAt && repliedMsg?.sender?.user_id === effectiveSelfId) {
                            mentionedByReply = true;
                        }
                        if (!mentionedByAt && !mentionedByReply) {
                            // 消息被正常路径丢弃 → 交给自适应触发判定
                            if (adaptiveEntry) adaptive.considerTrigger(account.accountId, String(groupId), adaptiveEntry);
                            return;
                        }
                    }

                    if (config.adminOnlyChat && !isAdmin) {
                        if (config.notifyNonAdminBlocked) {
                            const shouldNotifyBlocked = !isGroup && !isGuild ? true : (isTriggered || mentionedByAt);
                            if (!shouldNotifyBlocked) return;
                            const now = Date.now();
                            const targetKey = isGroup
                                ? `g:${groupId}:u:${userId}`
                                : isGuild
                                    ? `guild:${guildId}:${channelId}:u:${userId}`
                                    : `dm:${userId}`;
                            const cacheKey = `${account.accountId}:${targetKey}`;
                            const lastNotifyAt = blockedNotifyCache.get(cacheKey) ?? 0;
                            if (blockedNotifyCooldownMs > 0 && now - lastNotifyAt < blockedNotifyCooldownMs) return;
                            blockedNotifyCache.set(cacheKey, now);
                            const msg = (config.nonAdminBlockedMessage || "当前仅管理员可触发机器人。\n如需使用请联系管理员。").trim();
                            if (msg) {
                                if (isGroup) client.sendGroupMsg(groupId, `[CQ:at,qq=${userId}] ${msg}`);
                                else if (isGuild) client.sendGuildChannelMsg(guildId, channelId, msg);
                                else client.sendPrivateMsg(userId, msg);
                            }
                        }
                        return;
                    }

                    let baseFromId = String(userId);
                    let conversationLabel = `QQ User ${userId}`;
                    if (isGroup) {
                        baseFromId = String(groupId);
                        const cachedGroupName = getCachedGroupName(account.accountId, String(groupId));
                        let resolvedGroupName = cachedGroupName || "";
                        if (!resolvedGroupName) {
                            try {
                                const groupInfo = await client.getGroupInfo(groupId);
                                const groupName = typeof groupInfo?.group_name === "string"
                                    ? groupInfo.group_name.trim()
                                    : (typeof groupInfo?.data?.group_name === "string" ? groupInfo.data.group_name.trim() : "");
                                if (groupName) {
                                    resolvedGroupName = groupName;
                                    setCachedGroupName(account.accountId, String(groupId), groupName);
                                }
                            } catch (err) {
                                console.warn(`[QQ] Failed to resolve group name for ${groupId}: ${String(err)}`);
                            }
                        }
                        conversationLabel = resolvedGroupName ? `QQ Group "${resolvedGroupName}"` : `QQ Group ${groupId}`;
                    } else if (isGuild) {
                        baseFromId = `guild:${guildId}:${channelId}`;
                        conversationLabel = `QQ Guild ${guildId} Channel ${channelId}`;
                    }
                    const fromId = buildEffectiveFromId(baseFromId, activeTempSlot);
                    const deliveryTo = buildEffectiveFromId(
                        isGroup
                            ? `group:${String(groupId)}`
                            : isGuild
                                ? `guild:${String(guildId)}:${String(channelId)}`
                                : `user:${String(userId)}`,
                        activeTempSlot,
                    );
                    const sessionLabel = buildQQSessionLabel({
                        isGroup,
                        isGuild,
                        groupId,
                        guildId,
                        channelId,
                        userId,
                        activeTempSlot,
                        timestampMs: event.time * 1000,
                        text,
                    });

                    const runtime = getQQRuntime();
                    const route = runtime.channel.routing.resolveAgentRoute({
                        cfg,
                        channel: "qq",
                        accountId: account.accountId,
                        peer: {
                            kind: isGuild ? "channel" : (isGroup ? "group" : "direct"),
                            id: fromId,
                        },
                    });

                    let deliveredAnything = false;
                    // Track generated visible output separately from delivery completion.
                    // Unknown block text may be flushed by a short debounce timer; if that
                    // async flush races with dispatch completion, deliveredAnything can still
                    // be false even though a real reply is already queued/sending. Do not send
                    // the empty-reply fallback in that case.
                    let sawReplyContent = false;
                    let dispatcherError: any = null;
                    // 2026-09-27: deliver 吞下的 isError final 文本暂存处。harness 判
                    // incomplete-turn 时,core 会把本轮已产出的 terminal payload 替换成
                    // 单个 {text,isError:true} final,text 里可能就是真实正文/terminal
                    // presentation。由 post-dispatch error 分支决定是否补发,不直接丢弃。
                    const errorSurfacedFinalTexts: string[] = [];
                    let currentRunState: { isStale: () => boolean } | null = null;
                    const forwardThreshold = Number(config.forwardLongReplyThreshold ?? 0);
                    const canUseMergedForward = isGroup && Number.isFinite(forwardThreshold) && forwardThreshold > 0;
                    const unknownBlockBoundaryThreshold = Number.isFinite(forwardThreshold) && forwardThreshold > 0 ? forwardThreshold : 300;
                    const unknownBlockMergeWindowMs = 350;
                    const bufferedFinalTexts: string[] = [];
                    let bufferedFinalTotalChars = 0;
                    const bufferedUnknownTexts: string[] = [];
                    let bufferedUnknownTotalChars = 0;
                    let bufferedUnknownLastAt = 0;
                    let unknownFlushTimer: ReturnType<typeof setTimeout> | null = null;
                    let unknownFlushVersion = 0;
                    let pendingReplySessionSourcePrefix = config.showReplySessionSource
                        ? buildReplySessionSourcePrefix(activeTempSlot)
                        : "";

                    // ── 群 @ 策略(dad 2026-09-28)──────────────────────────────
                    // 只有两种情况该 @:①主动插嘴(@触发人);②本次 inbound 响应
                    // 耗时超过 groupAtSlowMs(如跑了个长任务)后汇报结果(@发起人)。
                    // 任何一次 @ 之后 groupAtCooldownMs 内本群不再 @ 任何人;
                    // 普通即时回复一律不 @(条条 @ 太机械)。
                    const inboundReceivedAt = Date.now();
                    const groupAtKey = `${account.accountId}:${groupId}`;
                    const decideGroupAt = (): string | null => {
                        if (!isGroup) return null;
                        const liveCfg: any = accountConfigs.get(account.accountId) ?? config;
                        const now = Date.now();
                        const cooldownMs = Math.max(0, Number(liveCfg.groupAtCooldownMs ?? 600000));
                        if (cooldownMs > 0 && now - (lastGroupAtAt.get(groupAtKey) ?? 0) < cooldownMs) return null;
                        if (adaptiveSynthetic) return null; // auto-interjects never @ anyone (dad, 2026-10-25): the @ target is the judge's trigger sender, not who Cody is talking to — always looked like "wrong person"
                        const slowMs = Math.max(0, Number(liveCfg.groupAtSlowMs ?? 600000));
                        const elapsedMs = now - inboundReceivedAt;
                        if (slowMs > 0 && elapsedMs >= slowMs) return `slow(${Math.round(elapsedMs / 1000)}s)`;
                        return null;
                    };

                    const groupAt = () => (isGroup && !adaptiveSynthetic ? `[CQ:at,qq=${userId}] ` : "");

                    const takeReplySessionSourcePrefix = (): string => {
                        if (!pendingReplySessionSourcePrefix) return "";
                        const prefix = pendingReplySessionSourcePrefix;
                        pendingReplySessionSourcePrefix = "";
                        return prefix;
                    };

                    const sendSessionSourcePrefixOnly = async (): Promise<boolean> => {
                        const prefix = takeReplySessionSourcePrefix();
                        if (!prefix || currentRunState?.isStale()) return false;
                        if (isGroup) client.sendGroupMsg(groupId, `${groupAt()}${prefix}`);
                        else if (isGuild) client.sendGuildChannelMsg(guildId, channelId, prefix);
                        else client.sendPrivateMsg(userId, prefix);
                        return true;
                    };

                    const resetBufferedFinalTexts = () => {
                        bufferedFinalTexts.length = 0;
                        bufferedFinalTotalChars = 0;
                    };

                    const clearUnknownFlushTimer = () => {
                        if (!unknownFlushTimer) return;
                        clearTimeout(unknownFlushTimer);
                        unknownFlushTimer = null;
                    };

                    const resetBufferedUnknownTexts = () => {
                        clearUnknownFlushTimer();
                        bufferedUnknownTexts.length = 0;
                        bufferedUnknownTotalChars = 0;
                        bufferedUnknownLastAt = 0;
                        unknownFlushVersion += 1;
                    };

                    const prepareOutgoingText = async (msg: string): Promise<string> => {
                        let processed = msg;
                        const sessionPrefix = takeReplySessionSourcePrefix();
                        if (sessionPrefix) {
                            processed = processed.trim()
                                ? `${sessionPrefix}\n${processed}`
                                : sessionPrefix;
                        }
                        if (config.formatMarkdown) processed = stripMarkdown(processed);
                        if (config.antiRiskMode) processed = processAntiRisk(processed);
                        return await resolveInlineCqRecord(processed);
                    };

                     const sendProcessedText = async (processed: string): Promise<boolean> => {
                        if (currentRunState?.isStale()) return false;
                        const humOpts = resolveHumanizeOpts(config);
                        const canHumanize = Boolean(humOpts) && !/\[CQ:/.test(processed) && (processed.trim().length > humOpts!.maxChars || /\n\s*\n/.test(processed));
                        const chunks = canHumanize ? splitIntoHumanBubbles(processed, humOpts!.maxChars) : splitMessage(processed, config.maxMessageLength || 4000);
                        if (canHumanize && chunks.length > 1) console.log(`[QQ] humanized reply bubbles=${chunks.length} maxChars=${humOpts!.maxChars}(maxMessageLength) group=${groupId || userId}`);
                        for (let i = 0; i < chunks.length; i++) {
                            if (currentRunState?.isStale()) return i > 0;
                            let chunk = chunks[i];
                            if (isGroup && i === 0) {
                                const atReason = decideGroupAt();
                                if (atReason) {
                                    chunk = `[CQ:at,qq=${userId}] ${chunk}`;
                                    lastGroupAtAt.set(groupAtKey, Date.now());
                                    console.log(`[QQ] group-at: reason=${atReason} group=${groupId} target=${userId}`);
                                }
                            }

                            if (config.stripTrailingPeriod !== false && !chunk.includes("[CQ:")) chunk = stripTrailingPeriod(chunk);

                            if (isGroup) client.sendGroupMsg(groupId, chunk);
                            else if (isGuild) client.sendGuildChannelMsg(guildId, channelId, chunk);
                            else client.sendPrivateMsg(userId, chunk);

                            if (!isGuild && config.enableTTS && i === 0 && chunk.length < 100) {
                                const tts = chunk.replace(/\[CQ:.*?\]/g, "").trim();
                                if (tts) {
                                    if (isGroup) client.sendGroupMsg(groupId, `[CQ:tts,text=${tts}]`);
                                    else client.sendPrivateMsg(userId, `[CQ:tts,text=${tts}]`);
                                }
                            }

                            if (i < chunks.length - 1) {
                                if (canHumanize) await sleep(humanBubbleDelayMs(chunks[i + 1], humOpts!.perCharMs, humOpts!.minMs, humOpts!.maxMs));
                                else if (config.rateLimitMs > 0) await sleep(config.rateLimitMs);
                            }
                        }
                        // 自适应窗口:Cody 自己的群发言镜像入窗(judge 需要看到她说过什么)
                        if (isGroup && chunks.length > 0) adaptive.recordSelfMessage(account.accountId, String(groupId), processed);
                        return chunks.length > 0;
                    };

                    const flushTextBatch = async (
                        texts: string[],
                        totalLen: number,
                        meta: { phaseLabel: string; reason?: string },
                    ): Promise<boolean> => {
                        if (currentRunState?.isStale() || texts.length === 0) return false;
                        if (meta.phaseLabel !== "final_answer" && config.deliverMidTurn !== true) {
                            console.log(`[QQ] mid-turn batch muted (${meta.phaseLabel}) texts=${texts.length} len=${totalLen}`);
                            return true;
                        }
                        const humCfgActive = resolveHumanizeOpts(config);
                        if (canUseMergedForward && !humCfgActive && totalLen >= forwardThreshold) {
                            const sentAsForward = await sendLongTextAsForwardMessage({
                                client,
                                groupId,
                                texts,
                                nodeName: (config.forwardNodeName || "OpenClaw").trim() || "OpenClaw",
                                nodeUin: String(client.getSelfId() || userId),
                                nodeCharLimit: Number(config.forwardNodeCharLimit ?? 0),
                            });
                            if (currentRunState?.isStale()) return false;
                            if (sentAsForward) {
                                if (isGroup) adaptive.recordSelfMessage(account.accountId, String(groupId), `[合并转发 ${texts.length} 条] ${texts.join(" ")}`);
                                console.log(`[QQ] merged-forward delivered phase=${meta.phaseLabel} blocks=${texts.length} len=${totalLen} threshold=${forwardThreshold} group=${groupId}${meta.reason ? ` reason=${meta.reason}` : ""}`);
                                return true;
                            }
                            console.warn(`[QQ] merged-forward failed, fallback to plain chunks phase=${meta.phaseLabel} blocks=${texts.length} len=${totalLen} threshold=${forwardThreshold} group=${groupId}${meta.reason ? ` reason=${meta.reason}` : ""}`);
                        }

                        let sentAnything = false;
                        for (const textItem of texts) {
                            const sent = await sendProcessedText(textItem);
                            if (sent) sentAnything = true;
                        }
                        if (sentAnything && meta.phaseLabel === "unknown") {
                            console.log(`[QQ] plain-text delivered phase=unknown blocks=${texts.length} len=${totalLen} group=${groupId}${meta.reason ? ` reason=${meta.reason}` : ""}`);
                        }
                        return sentAnything;
                    };

                    const flushBufferedFinalTexts = async (): Promise<boolean> => {
                        if (currentRunState?.isStale() || bufferedFinalTexts.length === 0) return false;
                        const texts = [...bufferedFinalTexts];
                        const totalLen = bufferedFinalTotalChars;
                        resetBufferedFinalTexts();
                        return await flushTextBatch(texts, totalLen, { phaseLabel: "final_answer" });
                    };

                    const flushBufferedUnknownTexts = async (reason: string): Promise<boolean> => {
                        if (currentRunState?.isStale() || bufferedUnknownTexts.length === 0) return false;
                        const texts = [...bufferedUnknownTexts];
                        const totalLen = bufferedUnknownTotalChars;
                        resetBufferedUnknownTexts();
                        return await flushTextBatch(texts, totalLen, { phaseLabel: "unknown", reason });
                    };

                    const scheduleUnknownFlush = () => {
                        if (bufferedUnknownTexts.length === 0) return;
                        clearUnknownFlushTimer();
                        const version = ++unknownFlushVersion;
                        unknownFlushTimer = setTimeout(() => {
                            if (version !== unknownFlushVersion) return;
                            void (async () => {
                                const flushed = await flushBufferedUnknownTexts("debounce");
                                if (flushed) deliveredAnything = true;
                            })();
                        }, unknownBlockMergeWindowMs);
                    };

                    const bufferUnknownBlockText = async (processed: string): Promise<void> => {
                        const now = Date.now();
                        const gapMs = bufferedUnknownLastAt > 0 ? now - bufferedUnknownLastAt : 0;
                        const shouldSplitShortThenLong = bufferedUnknownTexts.length > 0 &&
                            bufferedUnknownTotalChars > 0 &&
                            bufferedUnknownTotalChars < unknownBlockBoundaryThreshold &&
                            processed.length >= unknownBlockBoundaryThreshold;
                        if (bufferedUnknownTexts.length > 0 && (gapMs > unknownBlockMergeWindowMs || shouldSplitShortThenLong)) {
                            const flushed = await flushBufferedUnknownTexts(gapMs > unknownBlockMergeWindowMs ? `gap_${gapMs}` : "short_then_long");
                            if (flushed) deliveredAnything = true;
                        }

                        bufferedUnknownTexts.push(processed);
                        bufferedUnknownTotalChars += processed.length;
                        bufferedUnknownLastAt = now;
                        if (config.debugLayerTrace) {
                            console.log(`[QQLayerTrace] unknown block buffered blocks=${bufferedUnknownTexts.length} total=${bufferedUnknownTotalChars} last=${processed.length}`);
                        }
                        scheduleUnknownFlush();
                    };

                    const deliver = async (payload: any, info?: { kind?: string }) => {
                        if (currentRunState?.isStale()) return;
                        const isTextFailure = payload.text && (
                            payload.text.includes("Agent failed before reply:") ||
                            payload.text.includes("Context overflow") ||
                            payload.text.includes("Message ordering conflict")
                        );

                        if (payload.isError || isTextFailure) {
                            dispatcherError = new Error(payload.text || "API Error");
                            // WHY: harness incomplete-turn 判定会把已产出的 final 文本
                            // 打包成 isError payload 送达;这里直接 return 等于把真实
                            // 回复丢掉,后续 retry 又会被内核去重(skipped:duplicate)
                            // → 用户全程静默(2026-09-27 11:40:40 / 12:42:32 实锤)。
                            // 暂存文本交由 error 分支决定补发;已知基础设施故障文本
                            // (isTextFailure)仍按原样吞掉,保留 retry/fallback 语义。
                            if (!isTextFailure && info?.kind === "final" && typeof payload.text === "string" && payload.text.trim()) {
                                errorSurfacedFinalTexts.push(payload.text.trim());
                            }
                            return;
                        }
                        const phase = resolveReplyPayloadPhase(payload);
                        if (config.debugLayerTrace && payload.text && payload.text.trim()) {
                            console.log(`[QQLayerTrace] outbound text kind=${info?.kind || "unknown"} phase=${phase || "unknown"} len=${payload.text.length}`);
                        }
                        if (payload.text && payload.text.trim()) {
                            const processed = await prepareOutgoingText(payload.text);
                            if (currentRunState?.isStale()) return;
                            if (processed.trim()) {
                                sawReplyContent = true;
                                const isUnknownBlockText = !phase && info?.kind === "block";
                                if (isUnknownBlockText) {
                                    const flushedBufferedFinal = await flushBufferedFinalTexts();
                                    if (flushedBufferedFinal) deliveredAnything = true;
                                    await bufferUnknownBlockText(processed);
                                } else if (phase !== "final_answer" && config.deliverMidTurn !== true) {
                                    // mid-turn commentary stays in the transcript, out of QQ (dad rule
                                    // 2026-10-25): only final_answer reaches the chat; the kernel merges
                                    // buffered mid-turn text into final anyway. Intentional silence
                                    // counts as delivered so retry/fallback logic stays quiet.
                                    deliveredAnything = true;
                                    console.log(`[QQ] mid-turn text muted (phase=${phase || "block"}) len=${processed.length}`);
                                } else {
                                    const flushedBufferedUnknown = await flushBufferedUnknownTexts(`before_${phase || info?.kind || "text"}`);
                                    if (flushedBufferedUnknown) deliveredAnything = true;
                                    const shouldBufferKnownFinal = canUseMergedForward && (
                                        phase === "final_answer" ||
                                        (!phase && info?.kind === "final")
                                    );
                                    if (shouldBufferKnownFinal) {
                                        bufferedFinalTexts.push(processed);
                                        bufferedFinalTotalChars += processed.length;
                                    } else {
                                        const flushedBufferedText = await flushBufferedFinalTexts();
                                        if (flushedBufferedText) deliveredAnything = true;
                                        const sentText = await sendProcessedText(processed);
                                        if (sentText) deliveredAnything = true;
                                    }
                                }
                            }
                        }
                        const outboundMediaItems = collectOutboundMediaItemsFromPayload(payload);
                        if (outboundMediaItems.length > 0) {
                            if (outboundMediaItems.length > 0) {
                                sawReplyContent = true;
                            }
                            const flushedUnknownText = await flushBufferedUnknownTexts("before_files");
                            if (flushedUnknownText) deliveredAnything = true;
                            const flushedBufferedText = await flushBufferedFinalTexts();
                            if (flushedBufferedText) deliveredAnything = true;
                            if (!payload.text && pendingReplySessionSourcePrefix) {
                                const sentPrefix = await sendSessionSourcePrefixOnly();
                                if (sentPrefix) deliveredAnything = true;
                            }
                            for (const f of outboundMediaItems) {
                                if (currentRunState?.isStale()) return;
                                const result = await sendQQMediaMessage({
                                    client,
                                    to: deliveryTo,
                                    mediaUrl: f.url,
                                    fileNameHint: f.name,
                                    accountId: account.accountId,
                                    replyToId: payload.replyToId || undefined,
                                    audioAsVoice: payload.audioAsVoice,
                                });
                                if (currentRunState?.isStale()) return;
                                if (result) deliveredAnything = true;
                                if (config.rateLimitMs > 0) await sleep(config.rateLimitMs);
                            }
                        }
                    };

                    let replyToBody = "";
                    let replyToSender = "";
                    if (replyMsgId && repliedMsg) {
                        replyToBody = cleanCQCodes(typeof repliedMsg.message === 'string' ? repliedMsg.message : repliedMsg.raw_message || '');
                        replyToSender = repliedMsg.sender?.nickname || repliedMsg.sender?.card || String(repliedMsg.sender?.user_id || '');
                    }

                    const replySuffix = replyToBody ? `\n\n[Replying to ${replyToSender || "unknown"}]\n${replyToBody}\n[/Replying]` : "";
                    // Body = what the user actually said (clean, session/dashboard-visible).
                    // agentBody = Body + system context blocks (model-only; never leaks
                    // <context_layers>/<history>/<system> into visible messages).
                    const cleanBody = cleanCQCodes(text) + replySuffix;
                    let agentBody = cleanBody;
                    let systemBlock = "";
                    if (config.injectGatewayMeta !== false) {
                        systemBlock += buildQQHiddenMetaBlock({
                            accountId: account.accountId,
                            userId,
                            isGroup,
                            isGuild,
                            groupId,
                            guildId,
                            channelId,
                            conversationLabel,
                            sessionLabel,
                            senderName: event.sender?.nickname || event.sender?.card || "Unknown",
                            senderRole: event.sender?.role,
                            isAdmin,
                            activeTempSlot,
                            mentionedByAt,
                            mentionedByReply,
                            keywordTriggered,
                        });
                    }
                    if (config.systemPrompt) systemBlock += `<system>${config.systemPrompt}</system>\n\n`;
                    if (historyContext) systemBlock += `<history>\n${historyContext}\n</history>\n\n`;
                    if (config.debugLayerTrace) {
                        console.log(`[QQLayerTrace] invoke buildReplyForwardContextBlock enrich=${String(config.enrichReplyForwardContext)} debug=${String(config.debugLayerTrace)} hasReply=${String(Boolean(repliedMsg))}`);
                    }
                    const layeredContext = await buildReplyForwardContextBlock({
                        client,
                        rootEvent: event,
                        repliedMsg,
                        cfg: config,
                    });
                    if (config.debugLayerTrace) {
                        console.log(`[QQLayerTrace] blockLen=${layeredContext.block.length} imageCount=${layeredContext.imageUrls.length}`);
                    }
                    if (layeredContext.block) systemBlock += layeredContext.block;
                    if (fileHints.length > 0 || audioHints.length > 0 || imageHints.length > 0) {
                        systemBlock += `<attachments>\n`;
                        for (const hint of [...fileHints, ...audioHints]) {
                            const tag = hint.kind === "video" ? "qq_video" : hint.kind === "audio" ? "qq_audio" : "qq_file";
                            const parts = [`name=${hint.name}`];
                            if (hint.url) parts.push(`url=${hint.url}`);
                            if (hint.localPath) parts.push(`local_path=${hint.localPath}`);
                            if (hint.fileId) parts.push(`file_id=${hint.fileId}`);
                            if (hint.busid) parts.push(`busid=${hint.busid}`);
                            if (hint.size !== undefined) parts.push(`size=${hint.size}`);
                            if (hint.mimeType) parts.push(`mime=${hint.mimeType}`);
                            systemBlock += `- ${tag} ${parts.join(" ")}\n`;
                        }
                        for (const imageUrl of imageHints.slice(0, 5)) {
                            systemBlock += `- qq_image url=${imageUrl}\n`;
                        }
                        systemBlock += `</attachments>\n\n`;
                    }
                    agentBody = systemBlock + cleanBody;

                    // 自适应触发的合成消息:注入判定器选中的完整上下文块(隐藏于
                    // 模型侧,Body 仍是短标记,dashboard 可见内容不刷屏)
                    const adaptiveOverride = adaptiveSynthetic ? adaptive.takeOverride(event.message_id) : null;
                    if (adaptiveOverride) {
                        agentBody = systemBlock + adaptiveOverride.contextBlock + cleanBody;
                    }

                    const inboundMediaUrls = Array.from(new Set([
                        ...extractImageUrls(event.message),
                        ...imageHints,
                        ...layeredContext.imageUrls,
                    ])).slice(0, 5);
                    const cachedInboundImages = config.cacheInboundImagesToLocal !== false
                        ? await cacheImageHintsLocally(inboundMediaUrls, imageHintMeta)
                        : { entries: inboundMediaUrls.map((url) => ({ url, type: imageHintMeta.get(url)?.mimeType ?? inferImageMimeType(url) ?? DEFAULT_QQ_IMAGE_MIME })), failures: [] as Array<{ url: string; error: string }> };
                    const attachmentMediaEntries = collectAttachmentMediaEntries([...fileHints, ...audioHints]);
                    const { media: inboundMedia, ...inboundMediaPayload } = buildInboundMediaPayloadFromEntries([
                        ...cachedInboundImages.entries,
                        ...attachmentMediaEntries,
                        // 自适应注入:judge 选中消息的真实图片(记录时已缓存到本地)
                        ...(adaptiveOverride?.mediaEntries ?? []).map((m) => ({ url: m.url, path: m.path, type: m.type })),
                    ]);
                    if (config.debugLayerTrace) {
                        const mediaPathCount = Array.isArray((inboundMediaPayload as any).MediaPaths)
                            ? (inboundMediaPayload as any).MediaPaths.length
                            : ((inboundMediaPayload as any).MediaPath ? 1 : 0);
                        const mediaUrlCount = Array.isArray((inboundMediaPayload as any).MediaUrls)
                            ? (inboundMediaPayload as any).MediaUrls.length
                            : ((inboundMediaPayload as any).MediaUrl ? 1 : 0);
                        console.log(
                            `[QQLayerTrace] inbound media urls=${inboundMediaUrls.length} attachments=${attachmentMediaEntries.length} ctxUrls=${mediaUrlCount} ctxPaths=${mediaPathCount} cacheFailures=${cachedInboundImages.failures.length}`
                        );
                        if (cachedInboundImages.failures.length > 0) {
                            console.warn(
                                `[QQLayerTrace] inbound media cache failed urls=${cachedInboundImages.failures.map((item) => `${item.url} err=${item.error}`).join(" | ")}`
                            );
                        }
                    }

                    const shouldComputeCommandAuthorized = runtime.channel.commands.shouldComputeCommandAuthorized(text, cfg);
                    const commandAuthorized = shouldComputeCommandAuthorized ? isAdmin : true;
                    const sessionEnvelope = resolveInboundSessionEnvelopeContext({
                        cfg,
                        agentId: route.agentId,
                        sessionKey: route.sessionKey,
                    });
                    const storePath = sessionEnvelope.storePath;
                    const ctxPayload = buildChannelInboundEventContext({
                        channel: "qq",
                        accountId: route.accountId,
                        provider: "qq",
                        surface: "qq",
                        messageId: event.message_id !== undefined ? String(event.message_id) : undefined,
                        timestamp: event.time * 1000,
                        from: fromId,
                        sender: {
                            id: String(userId),
                            name: event.sender?.nickname || "Unknown",
                            displayLabel: event.sender?.card || event.sender?.nickname || "Unknown",
                        },
                        conversation: {
                            kind: isGroup ? "group" : (isGuild ? "channel" : "direct"),
                            id: fromId,
                            label: conversationLabel,
                        },
                        route: {
                            agentId: route.agentId,
                            accountId: route.accountId,
                            routeSessionKey: route.sessionKey,
                        },
                        media: inboundMedia,
                        reply: {
                            to: "qq:bot",
                            originatingTo: deliveryTo,
                            ...(replyMsgId && { replyToId: String(replyMsgId) }),
                        },
                        message: {
                            rawBody: text,
                            body: cleanBody,
                            bodyForAgent: agentBody,
                        },
                        access: {
                            commands: { authorized: commandAuthorized },
                        },
                        extra: {
                            ThreadLabel: sessionLabel,
                            ...inboundMediaPayload,
                            ...(replyMsgId && { ReplyToBody: replyToBody, ReplyToSender: replyToSender }),
                        },
                    }) as any;
                    if (config.debugLayerTrace) {
                        const ctxMediaUrls = Array.isArray(ctxPayload.MediaUrls)
                            ? ctxPayload.MediaUrls
                            : (ctxPayload.MediaUrl ? [ctxPayload.MediaUrl] : []);
                        const ctxMediaPaths = Array.isArray(ctxPayload.MediaPaths)
                            ? ctxPayload.MediaPaths
                            : (ctxPayload.MediaPath ? [ctxPayload.MediaPath] : []);
                        console.log(
                            `[QQLayerTrace] session ctx media urls=${ctxMediaUrls.length} paths=${ctxMediaPaths.length} sampleUrl=${ctxMediaUrls[0] || ""} samplePath=${ctxMediaPaths[0] || ""}`
                        );
                    }

                    const executeDispatch = async (mergedCtx: any, runState: { isStale: () => boolean }) => {
                        // real interrupt: abort the in-flight model call when a newer
                        // message supersedes this run. Two triggers:
                        //  1) immediate: enqueueQQMessageForDispatch calls
                        //     q.currentAbort.abort() the moment a new message
                        //     arrives while this run is in flight;
                        //  2) lazy: stale() aborts if the epoch moved by the time
                        //     the model returns (belt-and-suspenders).
                        const abortController = new AbortController();
                        const qForAbort = sessionQueues.get(route.sessionKey);
                        if (qForAbort) qForAbort.currentAbort = abortController;
                        let wasAborted = false;
                        const stale = () => {
                            const s = runState.isStale();
                            if (s) {
                                wasAborted = true;
                                abortController.abort();
                            }
                            return s;
                        };
                        currentRunState = { isStale: stale };
                        let processingDelayTimer: ReturnType<typeof setTimeout> | null = null;
                        let typingCardActivated = false;
                        const taskKey = buildTaskKey(account.accountId, isGroup, isGuild, groupId, guildId, channelId, userId);

                        const clearProcessingTimers = () => {
                            if (processingDelayTimer) {
                                clearTimeout(processingDelayTimer);
                                processingDelayTimer = null;
                            }
                        };

                        if (config.showProcessingStatus !== false) {
                            activeTaskIds.add(taskKey);
                            const delayMs = Math.max(100, Number(config.processingStatusDelayMs ?? 500));
                            processingDelayTimer = setTimeout(() => {
                                if (isGroup) {
                                    void activateGroupTypingIndicator(
                                        client,
                                        account.accountId,
                                        groupId,
                                        (config.processingStatusText || "输入中").trim() || "输入中",
                                    ).then((fallbackActivated) => {
                                        typingCardActivated = fallbackActivated;
                                    });
                                }
                            }, delayMs);
                        }

                        const maxRetries = config.maxRetries ?? 3;
                        const retryDelayMs = config.retryDelayMs ?? 3000;

                        // Transient-dispatch flags must live OUTSIDE the big try:
                        // catch/finally clauses are sibling lexical blocks and cannot
                        // see let-declarations made inside the try body.
                        let admissionSkipped = false;
                        let transientSessionSettle = false;

                        try {
                            const matchedAgentId = route.agentId;
                            const matchedAgentConfig = ((cfg as any).agents?.list || []).find((a: any) => a.id === matchedAgentId);
                            // OpenClaw accepts either "provider/model" or
                            // { primary, fallbacks } for agent model config.
                            const normalizeModelConfig = (value: any) => {
                                if (typeof value === "string") {
                                    const primary = value.trim();
                                    return primary ? { primary, fallbacks: [] as string[] } : undefined;
                                }
                                if (!value || typeof value !== "object") {
                                    return undefined;
                                }
                                const primary = typeof value.primary === "string" ? value.primary.trim() : "";
                                const fallbacks = Array.isArray(value.fallbacks)
                                    ? value.fallbacks
                                        .map((entry: any) => (typeof entry === "string" ? entry.trim() : ""))
                                        .filter((entry: string) => Boolean(entry))
                                    : [];
                                if (!primary && fallbacks.length === 0) {
                                    return undefined;
                                }
                                return { primary, fallbacks };
                            };
                            const rawModelConfig =
                                normalizeModelConfig(matchedAgentConfig?.model) ||
                                normalizeModelConfig((cfg as any).agents?.defaults?.model) ||
                                { primary: "", fallbacks: [] as string[] };
                            const fallbacks = rawModelConfig.fallbacks;

                            const modelsToTry = [null, ...fallbacks];
                            let globalDispatchError: any = null;

                            out_loop:
                            for (let modelIndex = 0; modelIndex < modelsToTry.length; modelIndex++) {
                                const selectedFallback = modelsToTry[modelIndex];

                                const modelToTest = modelsToTry[modelIndex] || rawModelConfig.primary;
                                let currentCfg = cfg as any;
                                if (runState.isStale()) {
                                    break out_loop;
                                }

                                if (!modelToTest) {
                                    globalDispatchError = new Error("[QQ] No model resolved for this route; check agents.<id>.model or agents.defaults.model");
                                    console.error(globalDispatchError);
                                    break out_loop;
                                }

                                if (modelIndex > 0) {
                                    console.log(`[QQ] Failover triggered: Switching to fallback model ${modelToTest}`);
                                    if (config.enableErrorNotify !== false) {
                                        const notifyMsg = `⏳ 当前服务无响应，正尝试切换至备用线路 ${modelIndex}/${fallbacks.length}...`;
                                        if (isGroup) client.sendGroupMsg(groupId, notifyMsg);
                                        else if (isGuild) client.sendGuildChannelMsg(guildId, channelId, notifyMsg);
                                        else client.sendPrivateMsg(userId, notifyMsg);
                                    }
                                }

                                currentCfg = {
                                    ...(cfg as any),
                                    agents: {
                                        ...((cfg as any).agents || {}),
                                        defaults: {
                                            ...((cfg as any).agents?.defaults || {}),
                                            model: { primary: modelToTest, fallbacks: [] }
                                        },
                                        list: ((cfg as any).agents?.list || []).map((a: any) => {
                                            if (a.id === matchedAgentId) {
                                                return { ...a, model: { primary: modelToTest, fallbacks: [] } };
                                            }
                                            return a;
                                        })
                                    }
                                };

                                for (let tryCount = 0; tryCount <= maxRetries; tryCount++) {
                                    if (runState.isStale()) {
                                        break out_loop;
                                    }
                                    deliveredAnything = false;
                                    globalDispatchError = null;
                                    dispatcherError = null;
                                    errorSurfacedFinalTexts.length = 0;
                                    try {
                                        if (tryCount > 0) {
                                            console.log(`[QQ] Model request failed or returned empty. Retrying (${tryCount}/${maxRetries}) after ${retryDelayMs}ms...`);
                                            await sleep(retryDelayMs);
                                            if (runState.isStale()) {
                                                break out_loop;
                                            }
                                        }

                                        const dispatchStartTime = Date.now();
                                        let dispatchResult: any = null;
                                        try {
                                            resetBufferedFinalTexts();
                                            resetBufferedUnknownTexts();
                                            const replyCfg = buildQQReplyConfig(currentCfg as OpenClawConfig, config);
                                            dispatchResult = await runtime.channel.reply.dispatchReplyWithBufferedBlockDispatcher({
                                                ctx: mergedCtx,
                                                cfg: replyCfg,
                                                dispatcherOptions: {
                                                    deliver,
                                                    onError: (err, deliveryInfo) => {
                                                        if (deliveryInfo.kind === "final") {
                                                            dispatcherError = err;
                                                        }
                                                        console.error(`[QQ] buffered dispatch ${deliveryInfo.kind} failed: ${String(err)}`);
                                                    },
                                                },
                                                replyOptions: {
                                                    abortSignal: abortController.signal,
                                                    // ── mid-turn commentary delivery (2026-09-27, dad) ──
                                                    // completions-API 模型(k3 等)的中间轮次文本被传输层打上
                                                    // phase:"commentary" 签名,harness 在 message_end 直接抑制
                                                    // (suppressVisibleAssistantOutput),永不进入 block 管线;
                                                    // 唯一受支持出口是 {kind:"preamble",progressText} item 事件。
                                                    // 组合拳:
                                                    // - onItemEvent: 插件自渲染中间正文(仅 phase="end" 完整消息)
                                                    // - suppressDefaultToolProgressMessages: 声明"频道自管进度",
                                                    //   允许 quiet(verbose=off)模式下转发 item 事件,且不喷工具名
                                                    // - shouldDeliverCommentaryPayloads:()=>false + commentaryPayloadsEnabled:
                                                    //   插件成为 commentary 唯一 owner,关掉核心 💬 独立进度通道
                                                    //   (verbose=on 时它会把 final 重复发两次 — 2026-09-27 实锤)
                                                    commentaryPayloadsEnabled: config.commentaryPayloads !== false,
                                                    ...(config.commentaryPayloads !== false ? {
                                                        shouldDeliverCommentaryPayloads: () => false,
                                                        suppressDefaultToolProgressMessages: true,
                                                        onItemEvent: async (item: any) => {
                                                            if (item?.kind !== "preamble" || item?.phase !== "end") return;
                                                            const raw = typeof item.progressText === "string" ? item.progressText : "";
                                                            const t = cleanCommentaryProgressText(raw);
                                                            if (!t || currentRunState?.isStale()) return;
                                                            try {
                                                                const processed = await prepareOutgoingText(t);
                                                                if (currentRunState?.isStale() || !processed.trim()) return;
                                                                sawReplyContent = true;
                                                                const sent = await sendProcessedText(processed);
                                                                if (sent) deliveredAnything = true;
                                                                if (config.debugLayerTrace) {
                                                                    console.log(`[QQLayerTrace] commentary preamble sent len=${t.length} itemId=${String(item.itemId ?? "-")}`);
                                                                }
                                                            } catch (e: any) {
                                                                console.warn(`[QQ] commentary preamble send failed: ${String(e?.message ?? e)}`);
                                                            }
                                                        },
                                                    } : {}),
                                                },
                                            });
                                            if (!runState.isStale()) {
                                                console.log(`[QQ] dispatch result queuedFinal=${String(Boolean(dispatchResult?.queuedFinal))} counts=${JSON.stringify(dispatchResult?.counts || {})} session=${route.sessionKey}`);
                                            }
                                        } catch (err) {
                                            globalDispatchError = err;
                                            console.error(`[QQ] Error during buffered reply dispatch (attempt ${tryCount + 1}/${maxRetries + 1}):`, err);
                                        }
                                        const dispatchDurationMs = Date.now() - dispatchStartTime;
                                        if (runState.isStale()) {
                                            break out_loop;
                                        }

                                        globalDispatchError = globalDispatchError || dispatcherError;
                                        const errMessage = globalDispatchError ? ((globalDispatchError instanceof Error) ? globalDispatchError.message : String(globalDispatchError)) : "";
                                        if (globalDispatchError) {
                                            // If the turn errored AFTER visible reply text already reached
                                            // deliver (e.g. core "incomplete turn" verdicts discard queued
                                            // payloads and surface an error), flush what we have instead of
                                            // wiping the buffers and retrying: the retry gets deduped by the
                                            // kernel anyway, so dad loses a reply the model actually produced
                                            // (observed 2026-09-26: incomplete turn, payloads=2 → retry →
                                            // skipped:duplicate → nothing delivered).
                                            if (deliveredAnything || sawReplyContent) {
                                                const flushedUnknown = await flushBufferedUnknownTexts("error_with_visible_content");
                                                if (flushedUnknown) deliveredAnything = true;
                                                const flushedFinal = await flushBufferedFinalTexts();
                                                if (flushedFinal) deliveredAnything = true;
                                                console.warn(`[QQ] dispatch error after visible content (${errMessage.slice(0, 160)}); flushed buffered reply, skipping retry to avoid duplicates`);
                                                break out_loop;
                                            }
                                            // A harness incomplete-turn outcome must not discard an
                                            // already-produced final: the isError payload's text (captured
                                            // in deliver) is this turn's only user-facing content — send it
                                            // instead of retrying into a kernel dedupe (retry →
                                            // skipped:duplicate → 静默,2026-09-27 实锤)。仅可重试类错误
                                            // (session settling / auth·billing fast-fail / rate limit·5xx)
                                            // 保留原有 retry+failover 路径,行为不变。
                                            const lowerErrMessage = errMessage.toLowerCase();
                                            const retryClassifiedError =
                                                /changed while starting work|reply-operation-active|session file locked|SessionWriteLockTimeout|busy|concurrent modification/i.test(errMessage) ||
                                                (config.fastFailErrors || ["api key", "no api key found", "not found", "401", "unauthorized", "billing", "余额不足", "已欠费"]).some((word: string) => lowerErrMessage.includes(word.toLowerCase())) ||
                                                lowerErrMessage.includes("rate limit") || lowerErrMessage.includes("429") || lowerErrMessage.includes("overloaded") ||
                                                lowerErrMessage.includes("timed out") || lowerErrMessage.includes("timeout") ||
                                                lowerErrMessage.includes("500") || lowerErrMessage.includes("502") || lowerErrMessage.includes("503") || lowerErrMessage.includes("529");
                                            if (!retryClassifiedError && errorSurfacedFinalTexts.length > 0) {
                                                // Outbound-aware silence (dad, Oct 26): kernel does not count
                                                // out-of-band sends (script voice via gateway call → our own
                                                // outbound path) as this turn's reply, so a voice-only turn
                                                // closed with NO_REPLY surfaces "I finished the turn but no
                                                // visible reply". If WE delivered something to this exact
                                                // target during this turn, the user-visible work is done —
                                                // swallow the error bubble instead of spamming the chat.
                                                const silenceKeys = new Set<string>([isGroup ? `group:${groupId}` : isGuild ? `guild:${guildId}:${channelId}` : `dm:${userId}`]);
                                                // Synthetic turns (CLI agent call / session-bound cron announce) can reach this
                                                // branch without userId/groupId populated - parse the route key too.
                                                const routeTail = /:(direct|group):([^:]+)$/.exec(String(route?.sessionKey || ""));
                                                if (routeTail) silenceKeys.add(routeTail[1] === "direct" ? `dm:${routeTail[2]}` : `group:${routeTail[2]}`);
                                                const noVisibleReplyCopy = /did not produce a visible reply|finished the turn, but it did not/i.test(errMessage);
                                                const hadOutboundThisTurn = noVisibleReplyCopy && [...silenceKeys].some((k) => hadRecentOutbound(k, inboundReceivedAt - 2000));
                                                if (noVisibleReplyCopy) console.log(`[QQ] silence-check keys=${[...silenceKeys].join("|")} had=${hadOutboundThisTurn} since=${inboundReceivedAt} known=${[...recentOutboundDeliveries.entries()].map(([k, v]) => k + "@" + nowMs(v)).join(",")}`);
                                                if (noVisibleReplyCopy && hadOutboundThisTurn) {
                                                    errorSurfacedFinalTexts.splice(0);
                                                    deliveredAnything = true;
                                                    sawReplyContent = true;
                                                    console.log(`[QQ] no-visible-reply error suppressed: outbound delivery to ${[...silenceKeys].join("|")} observed this turn (outbound-aware silence)`);
                                                    break out_loop;
                                                }
                                                for (const surfacedText of errorSurfacedFinalTexts.splice(0)) {
                                                    if (runState.isStale()) break;
                                                    const processed = await prepareOutgoingText(surfacedText);
                                                    if (currentRunState?.isStale() || !processed.trim()) continue;
                                                    sawReplyContent = true;
                                                    const sent = await sendProcessedText(processed);
                                                    if (sent) deliveredAnything = true;
                                                }
                                                console.warn(`[QQ] error outcome (${errMessage.slice(0, 160)}) carried a surfaced final text; delivered it, skipping retry to avoid duplicate-skip silence`);
                                                break out_loop;
                                            }
                                            resetBufferedUnknownTexts();
                                            resetBufferedFinalTexts();
                                        }

                                        if (globalDispatchError) {
                                            const errMessage = (globalDispatchError instanceof Error) ? globalDispatchError.message : String(globalDispatchError);
                                            // Transient gateway-side rejections while the PREVIOUS (aborted)
                                            // turn's session is still settling ("changed while starting work",
                                            // reply-operation-active, lock contention). These can persist
                                            // far longer than maxRetries*retryDelayMs — flag for a long-tail
                                            // auto-requeue in the finally block instead of dropping the msg.
                                            if (/changed while starting work|reply-operation-active|session file locked|SessionWriteLockTimeout|busy|concurrent modification/i.test(errMessage)) {
                                                transientSessionSettle = true;
                                            }
                                            // openclaw's session write lock can leak when an aborted run's cleanup
                                            // stalls (abort settle timeout -> failover). Recover the lock so the
                                            // next dispatch is not stuck for up to maxHoldMs (default 62 min).
                                            if (errMessage.includes("session file locked") || errMessage.includes("SessionWriteLockTimeoutError")) {
                                                console.warn(`[QQ] session write lock contention detected; attempting force-recovery: ${errMessage.slice(0, 200)}`);
                                                void recoverStaleSessionLocks().then((removed) => {
                                                    if (removed.length > 0) {
                                                        console.warn(`[QQ] recovered ${removed.length} stale session lock(s); next dispatch will retry with a fresh lock`);
                                                    }
                                                });
                                            }
                                            const fastFailWords = config.fastFailErrors || ["api key", "no api key found", "not found", "401", "unauthorized", "billing", "余额不足", "已欠费"];
                                            const shouldFastFail = fastFailWords.some((word: string) => errMessage.toLowerCase().includes(word.toLowerCase()));

                                            // Handle fast skips for predictable API errors like invalid tokens
                                            // Ensure we don't accidentally skip actual rate limit errors
                                            if (shouldFastFail && !errMessage.toLowerCase().includes("rate limit") && !errMessage.toLowerCase().includes("429")) {
                                                console.log(`[QQ] Skipping retries for model due to fast-fail auth error: ${errMessage}`);
                                                tryCount = maxRetries;
                                            }
                                        }

                                        if (!globalDispatchError) {
                                            const flushedUnknownText = await flushBufferedUnknownTexts("dispatch_end");
                                            if (flushedUnknownText) deliveredAnything = true;
                                            const flushedBufferedText = await flushBufferedFinalTexts();
                                            if (flushedBufferedText) deliveredAnything = true;
                                            const shouldFallback = config.enableEmptyReplyFallback !== false && !text.trim().startsWith('/');
                                            const dispatchCounts = (dispatchResult?.counts && typeof dispatchResult.counts === "object") ? dispatchResult.counts : {};
                                            const sawDispatcherOutput = Boolean(
                                                dispatchResult?.queuedFinal ||
                                                Number(dispatchCounts.block || 0) > 0 ||
                                                Number(dispatchCounts.final || 0) > 0
                                            );
                                            // 10.6 abort-settle can ACCEPT the inbound dispatch and
                                            // return clean-but-empty (no error, no counts, no final):
                                            // the message reached nowhere. Previously this fell into
                                            // the !shouldFallback break and vanished silently (dad,
                                            // Oct 31: 3-5s apart messages aborted with no trace in
                                            // the session). Route these to the long-tail requeue.
                                            const swallowedInbound = !text.trim().startsWith("/")
                                                && !deliveredAnything && !sawReplyContent && !sawDispatcherOutput
                                                && Number(dispatchCounts.final || 0) === 0
                                                && Number(dispatchCounts.block || 0) === 0
                                                && Number(dispatchCounts.tool || 0) === 0;
                                            if (swallowedInbound) {
                                                admissionSkipped = true;
                                                console.warn(`[QQ] zero-output clean dispatch (inbound likely swallowed during abort-settle admission, dur ${Math.round(dispatchDurationMs)}ms); routing to long-tail requeue`);
                                                break out_loop;
                                            }
                                            if (deliveredAnything || sawReplyContent || sawDispatcherOutput || !shouldFallback) {
                                                break out_loop;
                                            }

                                            if (dispatchDurationMs < 1500) {
                                                // The dispatch returned instantly with ZERO output — the
                                                // gateway admission gate rejected it. Seen right after an
                                                // interruptOnNewMessage abort: "skipped:
                                                // reply-operation-active" while the aborted turn's session
                                                // is still settling (dad, Sep 03: the abort fired but the
                                                // interrupting message never got fed to the session). That
                                                // rejection is transient, so back off and retry instead of
                                                // dropping the message on the floor.
                                                admissionSkipped = true;
                                                if (tryCount >= maxRetries || runState.isStale()) {
                                                    // Long-tail requeue in the finally block handles the
                                                    // retries + user notice; just bail out of this attempt.
                                                    break out_loop;
                                                }
                                                const waitMs = retryDelayMs * (tryCount + 1);
                                                console.log(`[QQ] Dispatch skipped by gateway admission (duration ${dispatchDurationMs}ms; try ${tryCount + 1}/${maxRetries + 1}); retrying in ${waitMs}ms`);
                                                await sleep(waitMs);
                                                if (runState.isStale()) {
                                                    break out_loop;
                                                }
                                                continue;
                                            }
                                        }

                                        if (tryCount === maxRetries && !transientSessionSettle) {
                                                if (modelIndex === modelsToTry.length - 1 && !runState.isStale()) {
                                                    if (globalDispatchError) {
                                                        const errMessage = (globalDispatchError instanceof Error) ? globalDispatchError.message : String(globalDispatchError);
                                                        const notifyMsg = errMessage.trim() ? `⚠️ 服务调用失败: ${errMessage}` : "⚠️ 服务调用失败，无具体错误信息，请稍后重试。";
                                                    if (config.enableErrorNotify) deliver({ text: notifyMsg });
                                                } else {
                                                    const fallbackText = (config.emptyReplyFallbackText || "⚠️ 本轮模型返回空内容。请重试，或先执行 /newsession 后再试。").trim();
                                                    if (fallbackText) {
                                                        if (isGroup) client.sendGroupMsg(groupId, `${groupAt()}${fallbackText}`);
                                                        else if (isGuild) client.sendGuildChannelMsg(guildId, channelId, fallbackText);
                                                        else client.sendPrivateMsg(userId, fallbackText);
                                                    }
                                                }
                                            }
                                            break;
                                        }
                                    } catch (loopErr) {
                                        console.error(`[QQ] Unexpected error in dispatch loop:`, loopErr);
                                    }
                                }
                            }
                        } catch (error) {
                            console.error(`[QQ] Outer error:`, error);
                        }
                        finally {
                            resetBufferedUnknownTexts();
                            resetBufferedFinalTexts();
                            currentRunState = null;
                            abortController.abort();
                            const qFinal = sessionQueues.get(route.sessionKey);
                            if (qFinal && qFinal.currentAbort === abortController) qFinal.currentAbort = undefined;
                            clearProcessingTimers();
                            activeTaskIds.delete(taskKey);
                            if (isGroup) {
                                // 自适应触发:合成回合完成 → 状态机推进(排队的触发消息按冷却再判一次)
                                adaptive.releaseOverride(event.message_id);
                                adaptive.onTurnComplete(account.accountId, String(groupId), {
                                    delivered: deliveredAnything || sawReplyContent,
                                    synthetic: adaptiveSynthetic,
                                });
                            }
                            if (typingCardActivated && isGroup) {
                                clearGroupTypingCard(client, account.accountId, groupId, (config.processingStatusText || "输入中").trim() || "输入中");
                            }
                            // If this run was aborted (superseded by a newer message) and the
                            // gateway's abort-settle timed out, its session write lock may have
                            // leaked (failover residue). Check after a grace period so a normal
                            // run that is still legitimately holding the lock is not disturbed.
                            // recoverStaleSessionLocks only touches locks owned by this gateway
                            // process that are older than MIN_AGE_MS, so it is safe to scan all.
                            if (wasAborted && config.enableSessionLockRecovery !== false) {
                                setTimeout(() => {
                                    void hasStaleSessionLock().then((stale) => {
                                        if (stale) void recoverStaleSessionLocks();
                                    });
                                }, 15000);
                            }

                            // Long-tail requeue: when the gateway rejected this dispatch because
                            // the PREVIOUS (aborted) turn's session was still settling ("Session
                            // changed while starting work", reply-operation-active…), that settle
                            // can outlive maxRetries*retryDelayMs by minutes (observed 3+ min on
                            // Sep 03). Instead of dropping dad's interrupting message, requeue the
                            // exact same payload with growing backoff until the session accepts it.
                            if (!deliveredAnything && !runState.isStale() && (transientSessionSettle || admissionSkipped)) {
                                const requeueCount = Number((mergedCtx as any).__qqRequeueCount || 0) + 1;
                                const REQUEUE_BACKOFF_MS = [4000, 8000, 15000, 30000, 45000, 60000, 90000, 120000, 180000];
                                const REQUEUE_MAX = REQUEUE_BACKOFF_MS.length;
                                const requeueBackoffMs = REQUEUE_BACKOFF_MS[requeueCount - 1];
                                if (requeueCount <= REQUEUE_MAX && requeueBackoffMs !== undefined) {
                                    (mergedCtx as any).__qqRequeueCount = requeueCount;
                                    if (requeueCount === 1) {
                                        console.log(`[QQ] dispatch hit transient session settle; scheduling long-tail requeue (attempt 1/${REQUEUE_MAX})`);
                                        if (config.enableQueueNotify !== false) {
                                            const noticeText = "⏳ 上一轮还在收尾，这条消息会自动排队重试，不用重发。";
                                            if (isGroup) client.sendGroupMsg(groupId, `${groupAt()}${noticeText}`);
                                            else if (isGuild) client.sendGuildChannelMsg(guildId, channelId, noticeText);
                                            else client.sendPrivateMsg(userId, noticeText);
                                        }
                                    }
                                    const attempt = requeueCount;
                                    console.log(`[QQ] requeueing payload sess=${route.sessionKey} attempt=${attempt}/${REQUEUE_MAX} backoff=${requeueBackoffMs}ms`);
                                    setTimeout(() => {
                                        const s = sessionQueues.get(route.sessionKey);
                                        if (!s) {
                                            // FIX 2026-10-24 04:04: the previous dispatch finished
                                            // during the backoff window and drainSessionQueue deleted the
                                            // queue state — old code returned here and the payload died
                                            // SILENTLY (dad saw the 排队 notice and never got a reply).
                                            // Rebuild the queue state and let the payload enqueue normally.
                                            console.log(`[QQ] requeue: session queue state was gone; rebuilding sess=${route.sessionKey}`);
                                            sessionQueues.set(route.sessionKey, { pendingPayloads: [], timer: null, isProcessing: false, latestEpoch: 0, activeEpoch: 0 });
                                        }
                                        // Retry drain until the session accepts the payload. A drain
                                        // already in flight (new message arrived meanwhile) merges it.
                                        let drainTries = 0;
                                        // Dad (Oct 31): never ask the user to resend. Each drain round
                                        // gets a ~15min busy budget; on exhaustion we silently re-arm a
                                        // fresh round every 60s, up to 30 minutes total from the first
                                        // settle-rejection. Only then drop (logged; notice if opted in).
                                        const requeueFirstAt = Number((mergedCtx as any).__qqRequeueFirstAt) || Date.now();
                                        (mergedCtx as any).__qqRequeueFirstAt = requeueFirstAt;
                                        const REQUEUE_ABSOLUTE_MS = 30 * 60000;
                                        const tryDrain = () => {
                                            drainTries += 1;
                                            const st = sessionQueues.get(route.sessionKey);
                                            if (!st || drainTries > 90) {
                                                const elapsedMs = Date.now() - requeueFirstAt;
                                                if (elapsedMs < REQUEUE_ABSOLUTE_MS) {
                                                    console.warn(`[QQ] requeue drain round exhausted (reason=${!st ? "state-vanished" : "busy"}); auto re-arming in 60s (elapsed ${Math.round(elapsedMs / 60000)}min)`);
                                                    drainTries = 0;
                                                    setTimeout(tryDrain, 60000);
                                                    return;
                                                }
                                                console.warn(`[QQ] requeue gave up after ${Math.round((Date.now() - requeueFirstAt) / 60000)}min of auto-retries sess=${route.sessionKey} reason=${!st ? "state-vanished" : "busy"}`);
                                                if (config.enableQueueNotify !== false) {
                                                    const busyLostText = "⚠️ 上一轮持续忙碌超过半小时，这条消息最终没能自动补上。";
                                                    try {
                                                        if (isGroup) client.sendGroupMsg(groupId, `${groupAt()}${busyLostText}`);
                                                        else if (isGuild) client.sendGuildChannelMsg(guildId, channelId, busyLostText);
                                                        else client.sendPrivateMsg(userId, busyLostText);
                                                    } catch { /* best-effort notice */ }
                                                }
                                                return;
                                            }
                                            if (!st.isProcessing) {
                                                st.pendingPayloads.push({
                                                    ctxPayload: mergedCtx,
                                                    storePath,
                                                    executeDispatch,
                                                    runEpoch: st.latestEpoch,
                                                } as any);
                                                if (st.timer) clearTimeout(st.timer);
                                                st.timer = setTimeout(() => { st!.timer = null; void drainSessionQueue(route.sessionKey, config, () => { }); }, 0);
                                            } else {
                                                setTimeout(tryDrain, 10000);
                                            }
                                        };
                                        tryDrain();
                                    }, requeueBackoffMs);
                                } else {
                                    // Backoff ladder walked: keep hammering at the slowest step until
                                    // the 30-minute absolute budget runs out — silent, self-healing.
                                    const elapsedMs = Date.now() - (Number((mergedCtx as any).__qqRequeueFirstAt) || Date.now());
                                    (mergedCtx as any).__qqRequeueFirstAt = (mergedCtx as any).__qqRequeueFirstAt || Date.now();
                                    if (elapsedMs < 30 * 60000) {
                                        (mergedCtx as any).__qqRequeueCount = REQUEUE_MAX - 1;
                                        console.warn(`[QQ] requeue ladder walked; holding at max backoff (elapsed ${Math.round(elapsedMs / 60000)}min)`);
                                        setTimeout(() => {
                                            const stHold = sessionQueues.get(route.sessionKey) ?? { pendingPayloads: [], timer: null, isProcessing: false, latestEpoch: 0, activeEpoch: 0 } as any;
                                            sessionQueues.set(route.sessionKey, stHold);
                                            stHold.pendingPayloads.push({ ctxPayload: mergedCtx, storePath, executeDispatch, runEpoch: stHold.latestEpoch } as any);
                                            if (stHold.timer) clearTimeout(stHold.timer);
                                            stHold.timer = setTimeout(() => { stHold.timer = null; void drainSessionQueue(route.sessionKey, config, () => { }); }, 0);
                                        }, 180000);
                                    } else {
                                        console.warn(`[QQ] requeue budget exhausted after ${Math.round(elapsedMs / 60000)}min for sess=${route.sessionKey}; dropping silently`);
                                        if (config.enableQueueNotify !== false) {
                                            const lostText = "⚠️ 上一轮收尾超时，这条消息最终没能自动补上。";
                                            if (isGroup) client.sendGroupMsg(groupId, `${groupAt()}${lostText}`);
                                            else if (isGuild) client.sendGuildChannelMsg(guildId, channelId, lostText);
                                            else client.sendPrivateMsg(userId, lostText);
                                        }
                                    }
                                }
                            }
                        }
                    };

                    // 正常路径(@/关键词/命令)即将 dispatch:窗口全部标记已注入,
                    // 取消待判定(这轮对话已经进会话上下文了)
                    if (isGroup && !adaptiveSynthetic) adaptive.onNormalDispatch(account.accountId, String(groupId));

                    await enqueueQQMessageForDispatch(
                        route.sessionKey,
                        { ctxPayload, storePath, executeDispatch, runEpoch: 0 },
                        config,
                        (msg: string) => {
                            if (isGroup) client.sendGroupMsg(groupId, msg);
                            else if (isGuild) client.sendGuildChannelMsg(guildId, channelId, msg);
                            else client.sendPrivateMsg(userId, msg);
                        }
                    );
                } catch (err) {
                    console.error("[QQ] Critical error in message handler:", err);
                }
            };
            client.on("message", onMessageEvent);
            // 自适应触发的合成 inbound 入口:重入同一个消息处理器(override 已由
            // adaptive.evaluate 预先注册,按 message_id 取用),复用全部投递机器。
            // 注入前等待该群会话空闲:abort/steer 打断模式下,往进行中的正常对话
            // 里砸合成消息会打断/劣化它(10s 一轮,最多等 5 分钟,超时则照常入队合并)。
            adaptive.attachInvoker(account.accountId, async (syntheticEvent) => {
                if (isStaleGeneration()) return;
                const rt: any = getQQRuntime();
                for (let i = 0; i < 30; i++) {
                    try {
                        const liveCfg = accountConfigs.get(account.accountId) ?? config;
                        const route = rt.channel.routing.resolveAgentRoute({
                            cfg: liveCfg,
                            channel: "qq",
                            accountId: account.accountId,
                            peer: { kind: "group", id: String((syntheticEvent as any).group_id ?? "") },
                        });
                        const q = sessionQueues.get(route.sessionKey);
                        if (!q?.isProcessing) break;
                    } catch {
                        break; // 解析失败就不等了,交给消息管线的正常闸门
                    }
                    await new Promise((r) => setTimeout(r, 10000));
                    if (isStaleGeneration()) return;
                }
                await onMessageEvent(syntheticEvent);
            });

            client.connect();
            await new Promise<void>((resolve) => {
                if (ctx.abortSignal.aborted) {
                    resolve();
                    return;
                }
                ctx.abortSignal.addEventListener("abort", () => resolve(), { once: true });
            });
            try {
                // keep provider task alive until gateway abort; avoid health-monitor restart loop
            } finally {
                if (accountStartGeneration.get(account.accountId) === accountGen) {
                    accountStartGeneration.set(account.accountId, accountGen + 1);
                }
                client.disconnect();
                clients.delete(account.accountId);
                accountConfigs.delete(account.accountId);
                const setForAccount = allClientsByAccount.get(account.accountId);
                if (setForAccount) {
                    setForAccount.delete(client);
                    if (setForAccount.size === 0) {
                        allClientsByAccount.delete(account.accountId);
                    }
                }
            }
        },
        logoutAccount: async ({ accountId, cfg }) => {
            return { loggedOut: true, cleared: true };
        }
    },
    outbound: {
        sendText: async ({ to, text, accountId, replyToId }) => {
            const client = getClientForAccount(accountId || DEFAULT_ACCOUNT_ID);
            if (!client) throw new Error("QQ client not connected");
            const lastAck = await sendQQTextMessage({ client, to, text, replyToId, humanize: resolveHumanizeOpts(accountConfigs.get(accountId || DEFAULT_ACCOUNT_ID)), stripPeriod: accountConfigs.get(accountId || DEFAULT_ACCOUNT_ID)?.stripTrailingPeriod !== false });
            return {
                channel: "qq",
                messageId: resolveOutboundMessageId(lastAck),
                timestamp: Date.now(),
            };
        },
        sendMedia: async (ctx) => {
            const { to, text, mediaUrl, accountId, replyToId } = ctx;
            const extra = ctx as any;
            const client = getClientForAccount(accountId || DEFAULT_ACCOUNT_ID);
            if (!client) throw new Error("QQ client not connected");
            if (!mediaUrl) throw new Error("mediaUrl is required");
            return await sendQQMediaMessage({
                client,
                to,
                text,
                mediaUrl,
                accountId,
                replyToId,
                mediaAccess: extra.mediaAccess as QQOutboundMediaAccess | undefined,
                mediaLocalRoots: extra.mediaLocalRoots,
                mediaReadFile: extra.mediaReadFile,
                forceDocument: extra.forceDocument,
                audioAsVoice: extra.audioAsVoice,
            });
        },
        sendPayload: async (ctx) => {
            const { to, text, payload, accountId, replyToId } = ctx;
            const extra = ctx as any;
            const client = getClientForAccount(accountId || DEFAULT_ACCOUNT_ID);
            if (!client) throw new Error("QQ client not connected");
            const mediaItems = collectOutboundMediaItemsFromPayload(payload);
            const payloadText = typeof (payload as any)?.text === "string" ? (payload as any).text : text;
            const effectiveReplyToId = (payload as any)?.replyToId || replyToId;
            const effectiveAudioAsVoice = typeof (payload as any)?.audioAsVoice === "boolean" ? (payload as any).audioAsVoice : extra.audioAsVoice;

            if (mediaItems.length === 0) {
                const lastAck = await sendQQTextMessage({ client, to, text: payloadText || "", replyToId: effectiveReplyToId });
                return { channel: "qq", messageId: resolveOutboundMessageId(lastAck), timestamp: Date.now() };
            }

            let lastResult: any = null;
            for (let i = 0; i < mediaItems.length; i += 1) {
                const item = mediaItems[i];
                lastResult = await sendQQMediaMessage({
                    client,
                    to,
                    text: i === 0 ? payloadText : "",
                    mediaUrl: item.url,
                    accountId,
                    replyToId: effectiveReplyToId,
                    mediaAccess: extra.mediaAccess as QQOutboundMediaAccess | undefined,
                    mediaLocalRoots: extra.mediaLocalRoots,
                    mediaReadFile: extra.mediaReadFile,
                    fileNameHint: item.name,
                    forceDocument: extra.forceDocument,
                    audioAsVoice: effectiveAudioAsVoice,
                });
                if (i < mediaItems.length - 1) await sleep(1000);
            }
            return lastResult || { channel: "qq", messageId: resolveOutboundMessageId(), timestamp: Date.now() };
        },
        // @ts-ignore
        deleteMessage: async ({ messageId, accountId }) => {
            const client = getClientForAccount(accountId || DEFAULT_ACCOUNT_ID);
            if (!client) return { channel: "qq", success: false, error: "Client not connected" };
            try { client.deleteMsg(messageId); return { channel: "qq", success: true }; }
            catch (err) { return { channel: "qq", success: false, error: String(err) }; }
        }
    },
    messaging: {
        normalizeTarget,
        targetResolver: {
            looksLikeId: (raw, normalized) => {
                const value = String(normalized || raw || "").trim();
                return /^user:\d{5,12}$/i.test(value) || /^group:\d{5,12}$/i.test(value) || /^guild:/i.test(value);
            },
            hint: "私聊用 user:QQ号，群聊用 group:群号，频道用 guild:id:channel（不要只写纯数字）",
        }
    },
    agentPrompt: {
        messageToolHints: () => [
            "QQ 发送目标必须带类型前缀：私聊 `user:<QQ号>`，群聊 `group:<群号>`，频道 `guild:<guildId>:<channelId>`；不要只写纯数字。",
        ],
    }
};
