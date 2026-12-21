# 配置参考（分组版）

> 目标：先理解“必须配什么”，再看“按需开启什么”。

## A. 必需项

- `wsUrl`：OneBot WebSocket 地址。
- 当前版本仅支持 OneBot WebSocket 接入；旧版 `transport` / `httpUrl` / `httpWebhook*` 已移除。
- `accessToken`：OneBot 访问令牌（如启用鉴权）。

## B. 基础触发与访问控制

- `requireMention`：群聊触发门槛（@ / 回复 / 关键词）。
- `keywordOnlyTrigger`：群聊是否只接受关键词触发（忽略 @ / 回复）。
- `keywordTriggers`：群聊唤醒词列表。
- `allowBareGroupCommands`：是否允许群聊裸 `/model` 这类 slash 指令直接触发（默认关闭）。
- `admins`：管理员 QQ 列表。
- `adminOnlyChat`：仅管理员可触发聊天。
- `allowedGroups`：群白名单。
- `blockedUsers`：用户黑名单。

## C. 稳定性与容错

- `maxRetries`：失败后自动重试次数（默认 `0`，关闭）。
- `retryDelayMs`：重试间隔（仅在 `maxRetries > 0` 时生效）。
- `fastFailErrors`：命中即快速切换模型/跳过等待（默认空数组，关闭）。
- `enableEmptyReplyFallback`：空回复兜底。
- `emptyReplyFallbackText`：空回复兜底文案。

## D. 并发与打断

- `queueDebounceMs`：同会话消息防抖合并窗口（默认 `0`，关闭）。
- `interruptOnNewMessage`：同会话新消息到达时的处理模式，取值 `off` / `abort` / `steer`（默认 `off`）。`abort`=中断上一轮回复并优先处理最新请求；`steer`=类似 opencode 的 steer，新消息排入队列，在当前这一轮工具调用完成后注入队列中的所有消息，让模型带着新指令继续当前任务。旧值 `true` 等价 `abort`，`false` 等价 `off`。

## E. 上下文增强

- `historyLimit`：注入群历史条数（推荐默认 0）。
- `enrichReplyForwardContext`：是否递归解析 reply/forward 并注入 `<context_layers>` 上下文块（默认关闭；不显式开启则完全不注入，避免额外 token 占用。需要引用 / 合并转发线索时手动开启）。
- `includeCurrentOutline`：层级上下文里是否额外回显当前消息概要（默认关闭；当前消息本身就是模型输入，回显会占用双倍 token）。
- `cacheInboundImagesToLocal`：是否把当前消息及 reply / forward 里的图片缓存到本地 `MediaPaths`。
- `maxReplyLayers` / `maxForwardLayers`：递归深度上限。
- `maxTotalContextChars`：注入字符预算上限。

## F. 输出与风控

- `maxMessageLength`：单条消息最大长度。
- `rateLimitMs`：多段发送间隔。
- `showProcessingStatus`：忙碌状态可视化；NapCat 下优先使用原生输入中状态，不支持时回退到群名片后缀。
- `processingStatusDelayMs`：延迟显示忙碌状态。
- `processingStatusText`：回退到群名片后缀时使用的文本。
- `blockStreaming`：是否按 assistant message 分块发送回复。
- `blockStreamingBreak`：分块发送边界（推荐 `message_end`）。
- `formatMarkdown`：Markdown 转纯文本。
- `antiRiskMode`：风控规避模式。
- `showReplySessionSource`：给回复附加来源会话标记（临时会话场景很有用）。
- `forwardLongReplyThreshold`：最终长回复自动合并转发阈值（默认 `300`，仅对 `final_answer` 生效）。
- `forwardNodeCharLimit`：合并转发时单节点字符上限（默认 `0`，表示不按长度拆节点）。
- `enableDynamicModelCatalog`：本地 `/model` 是否主动探测 provider `/models` 全量目录（默认关闭）。

## G. 多媒体与频道

- `enableTTS`：语音回复开关。
- `enableGuilds`：QQ 频道消息支持。
- `sharedMediaHostDir` / `sharedMediaContainerDir`：媒体共享路径（容器部署时常用）。

## H. 当前上下文注入补充

- 群聊 `ConversationLabel` 会优先使用真实群名，失败时才回退群号。
- 入站消息若包含 OneBot `message_id`，会同步注入 `MessageSid`。
- 开启 `injectGatewayMeta` 后，隐藏 `<qq_context>` 现会额外透传 `senderRole`。

## 推荐最小生产配置

```json
{
  "channels": {
    "qq": {
      "wsUrl": "ws://127.0.0.1:3001",
      "accessToken": "your_token",
      "requireMention": true,
      "keywordTriggers": "椰子",
      "admins": "10000001",
      "adminOnlyChat": true,
      "allowedGroups": "20000001",
      "rateLimitMs": 1000,
      "maxRetries": 0,
      "retryDelayMs": 3000,
      "fastFailErrors": [],
      "queueDebounceMs": 0,
      "injectGatewayMeta": false,
      "interruptOnNewMessage": "off",
      "allowBareGroupCommands": false,
      "blockStreaming": true,
      "blockStreamingBreak": "message_end",
      "cacheInboundImagesToLocal": true,
      "forwardLongReplyThreshold": 300,
      "forwardNodeCharLimit": 0,
      "enableDynamicModelCatalog": false
    }
  }
}
```

## GIF 动画与本地视频理解

入站 GIF 会保留原始字节和 `image/gif` MIME，但以 `kind=video` 交给 OpenClaw 的视频理解管线，避免被当作静态 `image_url` 发送。PNG、JPEG 等其他图片路径不变。

插件提供 `qq-local-video` provider，可把视频理解显式指向支持 `video_url` 的 OpenAI-compatible 本地端点。在 `~/.openclaw/openclaw.json` 的 `tools.media.models` 中加入：

```json
{
  "provider": "qq-local-video",
  "model": "DeepSeek-V4.1-Flash-1214-DERISKED",
  "capabilities": ["video"],
  "baseUrl": "http://192.168.11.104:18300/v1",
  "request": {
    "allowPrivateNetwork": true
  }
}
```

同时保持 `tools.media.video.enabled=true`。`baseUrl`、`model` 按实际端点修改；该显式条目可避免自动选择在线视频模型。模型返回的视频描述会注入当前回复上下文，动画由端点按时间抽帧理解，并非把 GIF 仅取首帧。

## 当前默认输出策略

- 过程句会按普通消息发送，不需要为了短 commentary 额外走转发。
- `final_answer` 超过 `300` 字时，默认自动改用 QQ 合并转发。
- 默认不会把同一轮长回复继续按节点长度拆开；`forwardNodeCharLimit=0` 就是“不拆节点”。
- 默认不因同会话新消息而打断当前任务；`interruptOnNewMessage` 设为 `abort` 会中断旧回复，设为 `steer` 会把新消息排队注入当前任务（工具调用完成后生效）。
- 默认不允许群聊裸 slash 指令直接触发；请用 `椰子 /model` 这类“唤醒词 + 指令”形式。
- 本地 `/model` 默认不主动探测 provider `/models` 全量目录；只在你显式开启 `enableDynamicModelCatalog=true` 时才做动态聚合。
- 默认会把识别到的入站图片缓存到本地 `MediaPaths`；如果你只想保留 URL 提示，可把 `cacheInboundImagesToLocal` 设为 `false`。

## 恢复旧体验示例

如果你更喜欢之前更激进的打断/拆分方式，可以手动配置：

```json
{
  "channels": {
    "qq": {
      "interruptOnNewMessage": "abort",
      "allowBareGroupCommands": true,
      "enableDynamicModelCatalog": true,
      "blockStreamingBreak": "text_end",
      "forwardLongReplyThreshold": 800,
      "forwardNodeCharLimit": 1000
    }
  }
}
```

## 进一步阅读

- 默认行为调整说明：查看 [2026-03-20 默认行为调整](./2026-03-20-default-behavior-update.md)。
- 完整参数与示例：查看仓库根目录 `README.md` 的配置章节。
- 部署细节：查看 [NapCat 部署说明](https://github.com/constansino/openclaw_qq/blob/main/deploy/napcat/README.md)。
