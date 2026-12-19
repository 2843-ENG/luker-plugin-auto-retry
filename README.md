# luker-plugin-auto-retry

Luker 服务器插件：当服务端出站 HTTP 请求失败时自动重新发送。

## 功能
- 在 Node `http.request` / `https.request` 层做透明重试，覆盖 Luker 的 `node-fetch` 上游请求（LLM 生成等）。
- **状态码重试**：命中白名单（默认 `429, 500-599`）或发生网络错误时，按指数退避重发并完整回放请求体。
- **响应体软失败重试**（2xx）：即使返回 200，也会检查正文——空响应体、错误 JSON（`error` 字段）、SSE `error` 事件，或模型可见正文少于 `minResponseChars`（默认 200 字）都判定为失败并重发。仅对 completion 形态响应套用字数阈值（OpenAI/Responses/Anthropic/Gemini/Ollama/Kobold/纯文本流等）；工具调用、图片、音频等结构性输出不受影响。
- 只在响应被判定为有效并放行前重试；已放行的流式响应不会被截断重发，用户主动取消的请求不会重试。
- 监听 `generation-started` / `generation-succeeded` / `generation-failed` 事件，维护运行统计。
- 配置写入插件目录 `config.json`，可通过配套前端扩展修改。

## 安装
1. 把本仓库放到 `Luker/plugins/auto-retry/`。
2. 确认 `config.yaml` 中 `enableServerPlugins: true`。
3. 重启 Luker。

## 配置
复制 `config.example.json` 为 `config.json`，或使用前端扩展「请求自动重试」面板：

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| enabled | true | 是否启用 |
| maxRetries | 2 | 最大重试次数（0-10），0 表示关闭重试 |
| baseDelayMs | 1000 | 首次重试延迟（毫秒） |
| maxDelayMs | 15000 | 重试延迟上限（毫秒） |
| statusWhitelist | `429, 500-599` | 触发重试的状态码/范围 |
| retryOnNetworkError | true | 网络错误时重试 |
| retryOnSoftFailure | true | 2xx 响应体空/错误/过短时重试 |
| minResponseChars | 200 | 模型可见正文最小字数（只计可见文本，不含思考/工具调用/空白）；低于此值视为失败，0 表示关闭字数判定 |
| respectRetryAfter | true | 遵守 `Retry-After` 响应头 |
| skipLocalhost | true | 跳过本机地址 |

## 接口
- `GET /api/plugins/auto-retry/config`
- `POST /api/plugins/auto-retry/config`（管理员）
- `GET /api/plugins/auto-retry/status`
- `POST /api/plugins/auto-retry/stats/reset`（管理员）

## 测试
在插件目录运行 `node test.mjs`，覆盖状态码重试、网络错误重试、软失败重试、字数阈值、流式缓冲释放、重试耗尽、主动取消等场景。

## 权衡
为在“正文过短”时仍能重发，流式响应在累计正文达到阈值前会先缓冲，达到阈值后一次性放行已缓冲内容并继续 pipe 后续流；首字输出会延迟到大约攒够 `minResponseChars` 字。达到阈值后的流不会再被截断重试；重试耗尽则交付最后一次 2xx 响应并计入耗尽统计。

上游在流中卡住（无新字节）不会触发重试也不会丢数据，但缓冲阶段前端会持续无输出；若经反向代理需注意代理的空闲超时（如 nginx `proxy_read_timeout`）。

## 说明
不修改 Luker 核心源码；插件退出时会恢复 `http.request` / `https.request` 并清理事件监听。
