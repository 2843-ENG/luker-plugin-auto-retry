# luker-plugin-auto-retry

Luker 服务器插件：当服务端出站 HTTP 请求失败时自动重新发送。

## 功能
- 在 Node `http.request` / `https.request` 层做透明重试，覆盖 Luker 的 `node-fetch` 上游请求（LLM 生成等）。
- HTTP 状态码命中白名单（默认 `429, 500-599`）或发生网络错误时，按指数退避重发并完整回放请求体。
- 只在收到响应头之前重试；已开始的流式响应不会被截断重发，用户主动取消的请求不会重试。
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
| maxRetries | 2 | 最大重试次数（0-10） |
| baseDelayMs | 1000 | 首次重试延迟（毫秒） |
| maxDelayMs | 15000 | 重试延迟上限（毫秒） |
| statusWhitelist | `429, 500-599` | 触发重试的状态码/范围 |
| retryOnNetworkError | true | 网络错误时重试 |
| respectRetryAfter | true | 遵守 `Retry-After` 响应头 |
| skipLocalhost | true | 跳过本机地址 |

## 接口
- `GET /api/plugins/auto-retry/config`
- `POST /api/plugins/auto-retry/config`（管理员）
- `GET /api/plugins/auto-retry/status`
- `POST /api/plugins/auto-retry/stats/reset`（管理员）

## 测试
在插件目录运行 `node test.mjs`。

## 说明
不修改 Luker 核心源码；插件退出时会恢复 `http.request` / `https.request` 并清理事件监听。
