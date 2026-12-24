# responses2chat

一个无密钥库存的 Go 协议转换与适配层，**默认以单进程双模式运行**：

- **根路径 `/v1/*`（Chat Completions 转换模式）**：对 New API 暴露 `POST /v1/responses`，转换为上游 `POST /v1/chat/completions` 并将普通 JSON 或 SSE 流转回 OpenAI Responses API 形状；`POST /v1/chat/completions` 原样逐块透传。
- **前缀路径 `/deepseek/*`（DeepSeek 原生增强模式，默认开启）**：直连 DeepSeek 官方原生 `/responses`、`/v1/chat/completions` 与 `/anthropic/v1/messages`，完整兼容 Codex CLI 的 `apply_patch` / 任意 `custom` 工具 / `namespace` / `local_shell` / `shell` / `web_search` → `deepseek_web_search`（含冲突自动降级重试）/ `previous_response_id` 与多轮 `reasoning` 续传。

```text
客户端（New API 发放的 Key）
  -> New API（鉴权、计费、渠道和真实上游 Key）
     ├─ 普通渠道 Base URL: http://127.0.0.1:8080          -> responses2chat /v1/*          -> 任意上游 /v1/chat/completions
     └─ DeepSeek 渠道 Base URL: http://127.0.0.1:8080/deepseek -> responses2chat /deepseek/v1/* -> DeepSeek 官方原生 /responses 等
```

转换行为以 OpenAI 官方文档为准：Responses 使用 typed Items，Chat
Completions 使用 messages。无法由 Chat Completions 忠实表达的字段、Item、
内容部分和工具会逐项丢弃（或开启 `bridge_tools` 后无损桥接），不会原样泄漏给上游导致 unknown-field 错误。

## 启动

要求 Go 1.26.5 或更高版本。全部配置统一放在 `config.json`，不读取任何配置类
环境变量。

首次启动时若 `config.json` 不存在，程序会把打包在二进制内的模板释放到该
路径并以 `0600` 权限退出；填写上游地址后再次启动即可：

```bash
go run ./cmd/responses2chat   # 首次运行：生成 ./config.json 后退出
vim config.json               # 设置 upstream_base_url
go run ./cmd/responses2chat   # 正式启动
```

若 `config.json` 已存在但缺少新版本引入的配置项，启动时会自动把缺失项
（含 `update` 段内的嵌套项）按模板默认值补写回文件：已有值、未知键和键
顺序均保持不变，新键追加在对应对象末尾，并在日志中列出补上的项。文件
只读时仅告警，不影响启动（缺失项等同默认值）。配置必须是常规文件且不超过
1 MiB，避免设备文件或异常大文件阻塞启动。

默认在工作目录查找 `config.json`，可用 `-config /path/to/config.json`
指定其他路径。完整配置（即模板内容，均为默认值）：

```json
{
  "listen_addr": ":8080",
  "upstream_mode": "dual",
  "upstream_base_url": "",
  "upstream_chat_completions_url": "",
  "upstream_proxy_url": "",
  "reasoning_passthrough": false,
  "retry_unsupported_params": true,
  "bridge_tools": false,
  "deepseek": {
    "path_prefix": "/deepseek",
    "upstream_base_url": "https://api.deepseek.com",
    "upstream_proxy_url": "",
    "target_model": "deepseek-flash",
    "model_map": {},
    "restore_response_model": true,
    "map_web_search": true,
    "enable_read_url": true,
    "conflict_strategy": "auto",
    "mirror_reasoning_to_summary": false,
    "default_reasoning_effort": "",
    "session_cache": {
      "enabled": true,
      "ttl": "2h",
      "max_entries": 4096
    }
  },
  "update": {
    "channel": "stable",
    "source": "github",
    "proxy_base_url": "",
    "repo": "lieyanc/responses2chat"
  }
}
```

- `upstream_mode` 可选：
  - `"dual"`（**默认**）：单进程同时开启双模式——根路径 `/v1/responses`、`/v1/chat/completions` 走 Chat Completions 转换/透传（使用顶层 `upstream_base_url` / `upstream_chat_completions_url`），前缀路径 `/deepseek/*`（由 `deepseek.path_prefix` 指定）走 DeepSeek 原生增强模式（使用 `deepseek.upstream_base_url`，默认 `https://api.deepseek.com`）。若仅需 `/deepseek/*`，顶层 `upstream_base_url` 可留空，服务仍可直接启动（根路径 `/v1/*` 会返回 `503` 提示未配置）。
  - `"chat_completions"`：仅开启根路径 Chat Completions 转换/透传模式（关闭 `/deepseek/*` 路由）。
  - `"deepseek_responses"`：根路径直接作为 DeepSeek 原生增强模式（同时兼容 `/deepseek/*` 前缀；优先使用顶层 `upstream_base_url`，留空时回退 `deepseek.upstream_base_url`）。
- `upstream_base_url` / `upstream_chat_completions_url`：根路径 `chat_completions` 模式的上游地址；后者非空时优先生效，前者会自动拼接 `/chat/completions`。
- `deepseek.path_prefix`：双模式下 DeepSeek 路由前缀，默认 `"/deepseek"`（不可为 `/` 或与 `/v1`、`/healthz` 等保留路径冲突）。
- `deepseek.upstream_base_url`：DeepSeek 上游根地址，默认 `"https://api.deepseek.com"`（末尾带 `/v1` 会自动归一化）。
- `deepseek.upstream_proxy_url`：DeepSeek 上游独立代理配置。留空 `""` 时继承顶层 `upstream_proxy_url` / 代理环境变量；设为 `"direct"` 或 `"none"` 时强制直连（例如海外 Chat 上游走代理而国内 `api.deepseek.com` 直连）；也可填独立 `http`/`https`/`socks5`/`socks5h` 代理 URL。
- `bridge_tools` 默认 `false`。在 `chat_completions` 路径设为 `true` 时，会将 `custom`（如 `apply_patch`）、内置 `apply_patch`、`local_shell`、`shell` 与 `namespace` 工具无损桥接为 Chat `function`，并在响应/SSE 流中实时还原（含 `response.custom_tool_call_input.delta`）。
- `upstream_proxy_url` 可选，为上游请求指定代理，支持 `http`、`https`、`socks5`、`socks5h`（如 `http://127.0.0.1:7890`、`socks5://127.0.0.1:1080`）。
  留空时回退到标准代理环境变量（`HTTP_PROXY`/`HTTPS_PROXY`/`NO_PROXY`）。
- `listen_addr` 留空时默认 `:8080`。
- `retry_unsupported_params` 默认开启。当上游返回 400 且错误信息形如
  ``Validation: Unsupported parameter(s): `prompt_cache_key` `` 时，
  自动从请求中移除被点名的参数并重发一次；设为 `false` 则原样透传该错误。

### 双模式与 DeepSeek 原生增强路径（默认 `/deepseek`）

默认模板即开启 `"upstream_mode": "dual"`，单进程同时对接 New API 的两类渠道：

- **普通 Chat Completions 渠道**：New API Base URL 填 `http://127.0.0.1:8080`（走 `/v1/responses` 与 `/v1/chat/completions`）
- **DeepSeek 原生增强渠道**：New API Base URL 填 `http://127.0.0.1:8080/deepseek`（走 `/deepseek/v1/responses`、`/deepseek/v1/chat/completions`、`/deepseek/v1/messages`、`/deepseek/v1/models`）

```json
{
  "listen_addr": ":8080",
  "upstream_mode": "dual",
  "upstream_base_url": "https://your-chat-upstream.example/v1",
  "upstream_proxy_url": "socks5h://127.0.0.1:1080",
  "deepseek": {
    "path_prefix": "/deepseek",
    "upstream_base_url": "https://api.deepseek.com",
    "upstream_proxy_url": "direct",
    "target_model": "deepseek-flash",
    "restore_response_model": true,
    "map_web_search": true,
    "enable_read_url": true,
    "conflict_strategy": "auto",
    "session_cache": {
      "enabled": true,
      "ttl": "2h",
      "max_entries": 4096
    }
  }
}
```

`/deepseek` 路由提供：

- **三协议路由**：`POST /deepseek/v1/responses`（及 `/deepseek/responses`）→ `/responses`、`POST /deepseek/v1/chat/completions` → `/v1/chat/completions`、`POST /deepseek/v1/messages`（及 `/deepseek/anthropic/v1/messages`）→ `/anthropic/v1/messages`（自动桥接 `Authorization: Bearer` 与 `x-api-key` 并补齐 `anthropic-version`）、`GET /deepseek/v1/models`、`GET /deepseek/healthz`。WebSocket 升级返回 `426`，`/deepseek/v1/responses/compact` 返回 `404` 供 Codex 自动回退。
- **全工具无损保留与双向桥接**：默认保留 DeepSeek 原生 `{"type":"custom","name":"apply_patch"}`；非 `apply_patch` 的 `custom` 工具、`namespace`、`local_shell`、`shell` 与内置 `{"type":"apply_patch"}` 自动无损桥接为 `function`，并在非流式与 SSE 流中实时还原。
- **联网工具映射与冲突自动重试**：将 `web_search*` 映射为 `deepseek_web_search`（可选附带 `deepseek_read_url`）。当上游因 `deepseek_web_search` 与原生 `custom` / `tool_search` 或 `strict` Schema 冲突返回 `400`/`422` 时，在向客户端输出任何字节前自动将冲突工具切换为无损 `function` 桥接（或放开 `defer_loading` / 去除 `strict`）重试，避免丢能力或报错。
- **有状态 `previous_response_id` 与多轮 `reasoning` 续传**：开启 `session_cache` 后自动缓存历史与 `instructions`，并在无状态客户端回传 `encrypted_content` 推理项时按 `item.id` 恢复 DeepSeek 原始 `reasoning_text`。
- **模型名改写与回写**：请求按 `model_map` / `target_model`（默认 `deepseek-flash`）映射，响应与 SSE 流自动回写客户端原始请求的 `model` 名。

服务不会读取任何上游 Key。New API 发给转换层的
`Authorization`、`x-api-key`、组织/项目头和其他端到端 HTTP 头会原样转发；
只移除 HTTP hop-by-hop 头并重新计算 `Content-Length`。

健康检查：`GET /healthz`。

默认资源边界：请求体、转换后的普通响应和单条流式请求累计状态均最大 32 MiB，
上游错误体最大 1 MiB；同时处理 16 个请求，超出时返回 503。服务端请求头上限为
64 KiB，并限制慢速读头、请求体读取、上游响应头等待、上游读写空闲和每次下游写入；
非流式转换请求还有 10 分钟总上限。收到 SIGINT/SIGTERM 后最多等待 30 秒排空在途
请求。Chat Completions 成功响应保持逐块透传，不为限流而整包缓冲。

若代理 URL 含凭据，请保持 `config.json` 为 `0600`；程序会在 Unix 上对更宽松的权限
给出警告。日志和 URL 校验错误不会输出 userinfo、query 或 fragment。

### Reasoning 透传（可选）

```json
{ "reasoning_passthrough": true }
```

默认关闭。开启后：

- 输入侧：`input` 中回放的 `reasoning` item（Codex/OpenCode 等客户端默认会回传上一轮的
  reasoning）会提取文本（优先 `content[].reasoning_text`，其次 `summary[].summary_text`），
  作为非标准的 `reasoning_content` 字段附加到其后紧跟的 assistant 消息上发给上游。
- 输出侧：上游响应/流式 delta 中的 `reasoning_content`（或 `reasoning`）字段会转换为
  Responses 的 `reasoning` output item（文本放入 `summary_text`），流式对应
  `response.reasoning_summary_part.added` / `response.reasoning_summary_text.delta` /
  `.done` 事件序列，客户端可以直接显示思考过程。

注意：部分上游（如 DeepSeek 官方 API）不接受请求中携带 `reasoning_content`，会返回 400；
此类上游请保持该选项关闭（关闭时 reasoning item 会被静默丢弃，上游每轮重新推理）。


## 请求转换

### 顶层字段

| Responses | Chat Completions | 行为 |
| --- | --- | --- |
| `model` | `model` | 透传 |
| `instructions` | 首条 `developer` message | 保留指令优先级 |
| `input` | `messages` | 按 Item/role/content 转换 |
| `max_output_tokens` | `max_completion_tokens` | 转换 |
| `reasoning.effort` | `reasoning_effort` | 转换；summary 丢弃 |
| `text.format` | `response_format` | `text`、`json_object`、`json_schema` |
| `text.verbosity` | `verbosity` | 转换 |
| `tools` | `tools` | 只保留 `function` |
| `tool_choice` | `tool_choice` | 字符串或指定函数形状转换 |
| `top_logprobs` | `top_logprobs` + `logprobs:true` | 转换 |
| `parallel_tool_calls`、`temperature`、`top_p`、`metadata`、`service_tier`、`prompt_cache_key`、`safety_identifier`、`user` | 同名字段 | 透传 |
| `store` | `store:false` | Responses 对象状态不可实现，显式禁用 |
| `stream:true` | `stream:true` + `stream_options.include_usage:true` | 强制请求终态 usage |
| `previous_response_id`、`conversation`、`prompt`、`background`、`context_management`、`include`、`max_tool_calls`、`truncation`、moderation/cache-only 配置 | 无忠实等价物 | 丢弃 |

### Context roles

完整处理 Responses message 支持的四种角色：

- `system` -> Chat `system`
- `developer` -> Chat `developer`
- `user` -> Chat `user`
- `assistant` -> Chat `assistant`
- `function_call_output` -> Chat `tool`，使用 `call_id` 关联

Responses 不把工具结果建模为 `role:"tool"` message，而是独立的
`function_call_output` Item，因此这里进行显式转换。

### Content parts

| Responses content | Chat content | 限制 |
| --- | --- | --- |
| `input_text` / `output_text` | `text` | 支持所有合法对应角色 |
| `refusal` | `refusal` | 仅 assistant |
| `input_image.image_url` | `image_url.url` | 仅 user；`file_id` 图片因 Chat 无等价物而丢弃 |
| `input_file.file_id` / `file_data` | `file` | 仅 user |
| `input_file.file_url` | 无 | 丢弃该 part |
| 工具输出中的文本 part | tool message 文本 part | 保留 |
| 工具输出中的图片/文件 part | 无 | 丢弃该 part |

如果一个 message 的全部 content parts 都无法表达，则丢弃整个 message；其他
同级 message 和 parts 仍会继续转换。

### Typed Items

- `message`：转换为对应 role 的 Chat message。
- `function_call`：转换为 assistant `tool_calls[]`；相邻并行函数调用会聚合到
  同一 assistant message。
- `function_call_output`：转换为 `tool` message。
- `reasoning`、`item_reference`、file/web/computer/code-interpreter/image-generation
  调用、shell/local-shell/apply-patch 调用及输出、MCP list/call/approval、custom
  tool 调用及输出，以及未来未知 Item：Chat Completions 无忠实表示，逐项丢弃。

## 响应转换

- Chat assistant 文本 -> Responses `message` + `output_text`。
- Chat refusal -> Responses `refusal` part。
- Chat `tool_calls[]` -> 独立 `function_call` output Items。
- URL annotations 和 token logprobs 在上游提供时保留。
- `prompt_tokens` / `completion_tokens` -> `input_tokens` / `output_tokens`，并保留
  cached/reasoning token details。
- `finish_reason:length` -> `status:incomplete`、
  `incomplete_details.reason:max_output_tokens`。
- `finish_reason:content_filter` -> incomplete/content_filter。
- 其他正常 finish reason -> completed。
- 非 2xx OpenAI JSON 错误保留 HTTP 状态和错误体；非 JSON 上游错误包装为标准
  `error` 对象。

## 流式转换

Chat Completions 的 `data:` chunks 会转换为带连续 `sequence_number` 的 typed
Responses SSE 事件，包括：

- `response.created` / `response.in_progress`
- `response.output_item.added` / `.done`
- `response.content_part.added` / `.done`
- `response.output_text.delta` / `.done`
- `response.refusal.delta` / `.done`
- `response.function_call_arguments.delta` / `.done`
- `response.completed` / `response.incomplete`
- `error` + `response.failed`

终态 Response 包含累计文本、函数参数和 usage。客户端断开连接时，请求 context
会取消上游请求。

## 明确不提供的状态能力

本服务是无状态透明层，不实现 Responses 的对象存储和检索。因此
`previous_response_id`、Conversations API、prompt template、后台任务以及 Hosted
Tools/MCP 的服务端 agent loop 不会被模拟。调用方需要把完整历史 Items 放入每次
`input`；可表达部分会转换为 Chat messages，不可表达部分按上面的规则丢弃。

## 验证

```bash
go test ./...
go test -race ./...
go vet ./...
```

测试同时使用 OpenAI 官方 `github.com/openai/openai-go` 客户端验证普通 Responses
调用和 typed SSE 流可以被原生 SDK 解码。

## 官方参考

- [Responses create reference](https://developers.openai.com/api/reference/resources/responses/methods/create)
- [Chat Completions create reference](https://developers.openai.com/api/reference/resources/chat/subresources/completions/methods/create)
- [Migrate to the Responses API](https://developers.openai.com/api/docs/guides/migrate-to-responses)
- [Function calling](https://developers.openai.com/api/docs/guides/function-calling)

## 自更新(OTA)

CI 在 push master 时发布滚动 `dev` prerelease，push 严格的 `vX.Y.Z` tag 时发布
正式 release。`version.json` 是带版本号、tag 和各平台 SHA256 的签名 manifest；
每个二进制还附带精确文件名的 `.sha256` 与 Ed25519 签名 `.sha256.sig`。客户端要求
manifest、checksum 与实际二进制三方一致，并拒绝未签名或旧版 manifest。

```bash
responses2chat version           # 查看当前版本
responses2chat update -check     # 仅检查是否有新版本
responses2chat update            # 下载、验签并原地替换二进制(Unix 下 PID 不变)
responses2chat update -channel dev   # 跟进 dev 滚动预发布
```

更新配置读取 `config.json` 的 `update` 段：`channel`(stable|dev)、
`source`(github|proxy)、`proxy_base_url`、`repo`(默认 `lieyanc/responses2chat`)。
命令行 `-channel`/`-source`/`-proxy-url`/`-repo` 优先于配置文件；没有
`config.json` 时按内置默认值运行。无法识别的 channel/source、非法仓库名或代理
URL 会直接报错，不会静默切换更新来源。

发布维护者注意：启用 `manifest_version: 1` 的客户端后，`dev` 和 `stable` 各自都必须
至少发布一次包含新 manifest 的桥接 release；旧 release 会被有意拒绝。发布私钥只存于
GitHub Actions 的 `UPDATE_SIGNING_KEY` secret，不能写入仓库。
