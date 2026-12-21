import assert from "node:assert/strict";
import test from "node:test";

import { buildInboundMediaPayloadFromEntries } from "../dist/src/channel.js";
import { qqLocalVideoProvider } from "../dist/src/local-video.js";

test("GIF keeps image/gif MIME but is classified as video; JPEG stays unchanged", () => {
    const gif = buildInboundMediaPayloadFromEntries([
        { url: "https://example.invalid/sticker", path: "/tmp/sticker.jpg", type: "image/gif" },
    ]);
    assert.deepEqual(gif.media, [{
        url: "https://example.invalid/sticker",
        path: "/tmp/sticker.jpg",
        contentType: "image/gif",
        kind: "video",
    }]);
    assert.equal(gif.MediaType, "image/gif");
    assert.deepEqual(gif.MediaPaths, ["/tmp/sticker.jpg"]);

    const jpeg = buildInboundMediaPayloadFromEntries([
        { url: "https://example.invalid/photo.jpg", path: "/tmp/photo.jpg", type: "image/jpeg" },
    ]);
    assert.deepEqual(jpeg.media, [{
        url: "https://example.invalid/photo.jpg",
        path: "/tmp/photo.jpg",
        contentType: "image/jpeg",
    }]);
    assert.equal(jpeg.MediaType, "image/jpeg");
});

test("local video provider sends original GIF bytes as video_url", async () => {
    const raw = Buffer.from("GIF89a-test-animation");
    let captured;
    const result = await qqLocalVideoProvider.describeVideo({
        buffer: raw,
        fileName: "animation.gif",
        mime: "image/gif",
        apiKey: "",
        auth: { kind: "none", source: "test" },
        baseUrl: "http://127.0.0.1:18300/v1",
        request: { allowPrivateNetwork: true },
        model: "local-video-model",
        prompt: "Describe the motion",
        timeoutMs: 1000,
        fetchFn: async (url, init) => {
            captured = { url: String(url), init };
            return new Response(JSON.stringify({
                choices: [{ message: { content: "red first, then blue" } }],
            }), { status: 200, headers: { "content-type": "application/json" } });
        },
    });

    assert.equal(result.text, "red first, then blue");
    assert.equal(captured.url, "http://127.0.0.1:18300/v1/chat/completions");
    const body = JSON.parse(captured.init.body);
    assert.equal(body.model, "local-video-model");
    const parts = body.messages[0].content;
    const video = parts.find((part) => part.type === "video_url");
    assert.ok(video, "request must contain video_url");
    assert.equal(video.video_url.url, `data:image/gif;base64,${raw.toString("base64")}`);
    assert.equal(parts.some((part) => part.type === "image_url"), false);
});
