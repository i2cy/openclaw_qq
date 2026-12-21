import {
    describeOpenAiCompatibleVideo,
    type MediaUnderstandingProvider,
} from "openclaw/plugin-sdk/media-understanding";

export const QQ_LOCAL_VIDEO_PROVIDER_ID = "qq-local-video";
const DEFAULT_VIDEO_PROMPT = "Describe this video concisely and factually, including temporal order and visible motion.";

/**
 * OpenAI-compatible video input for an explicitly configured local/self-hosted endpoint.
 * Authentication, when present, is resolved by OpenClaw before this no-auth fallback.
 */
export const qqLocalVideoProvider: MediaUnderstandingProvider = {
    id: QQ_LOCAL_VIDEO_PROVIDER_ID,
    capabilities: ["video"],
    resolveAuth: () => ({
        kind: "none",
        source: "qq-local-video allows a local unauthenticated endpoint",
    }),
    describeVideo: async (req) => {
        const baseUrl = req.baseUrl?.trim();
        const model = req.model?.trim();
        if (!baseUrl || !model) {
            throw new Error("qq-local-video requires baseUrl and model in its tools.media.models entry");
        }
        // OpenClaw 2026.10.6 reads this runtime flag although its public type
        // exposes the setting only under request. Scope private access to the
        // explicitly configured endpoint used by this local-only provider.
        const params: Parameters<typeof describeOpenAiCompatibleVideo>[0] & { allowPrivateNetwork: boolean } = {
            ...req,
            baseUrl,
            model,
            provider: QQ_LOCAL_VIDEO_PROVIDER_ID,
            providerLabel: "QQ local OpenAI-compatible video",
            defaultBaseUrl: baseUrl,
            defaultModel: model,
            defaultPrompt: req.prompt?.trim() || DEFAULT_VIDEO_PROMPT,
            allowPrivateNetwork: true,
            request: { ...req.request, allowPrivateNetwork: true },
            // runProviderEntry injects an environment-proxy fetch. A local
            // endpoint uses the default guarded direct transport instead.
            fetchFn: undefined,
        };
        return describeOpenAiCompatibleVideo(params);
    },
};
