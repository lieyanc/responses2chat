# responses2chat

A lightweight, key-free Go protocol translation and adapter gateway designed to sit behind gateways such as New API. It runs in **dual mode by default** within a single process:

- **Root `/v1/*` (Chat Completions translation)**: Exposes OpenAI `POST /v1/responses`, translates requests to upstream `POST /v1/chat/completions`, and converts JSON or SSE streams back into typed Responses API payloads. `POST /v1/chat/completions` is relayed chunk-by-chunk as-is.
- **Prefix `/deepseek/*` (DeepSeek native enhanced mode)**: Connects directly to DeepSeek's native `/responses`, `/v1/chat/completions`, and `/anthropic/v1/messages` endpoints with full Codex CLI compatibility—lossless tool bridging, `web_search` mapping with conflict auto-retry, model rewriting/restoration, and bounded session/reasoning continuity.

```text
Client (New API key)
  └─ New API (auth, billing, routing, upstream keys)
       ├─ Generic upstream (Base URL: http://127.0.0.1:8080)
       │    └─ /v1/*          ─▶ Any upstream /v1/chat/completions
       └─ DeepSeek upstream (Base URL: http://127.0.0.1:8080/deepseek)
            └─ /deepseek/v1/* ─▶ DeepSeek native /responses, /v1/chat/completions, /anthropic/v1/messages
```

The gateway stores no API keys. Client `Authorization`, `x-api-key`, organization/project, and other end-to-end HTTP headers are forwarded verbatim; only hop-by-hop headers are stripped and `Content-Length` is recalculated.

---

## Quick Start

Requires **Go 1.26.5+**. All runtime settings live in `config.json` (no config environment variables are read, except standard proxy env vars when `upstream_proxy_url` is unset).

On first run, if `config.json` does not exist, the binary writes the embedded template with `0600` permissions and exits:

```bash
go run ./cmd/responses2chat   # First run: generates ./config.json and exits
vim config.json               # Configure upstream_base_url and/or deepseek settings
go run ./cmd/responses2chat   # Start server (use -config /path/to/config.json for a custom path)
```

On subsequent startups, any keys added in newer versions are automatically appended with their defaults while preserving existing values, unknown keys, and key order (read-only files log a warning and still start). Config files must be regular files `<= 1 MiB`.

### Docker

```bash
docker build -t responses2chat .
docker run --rm -p 8080:8080 -v "$PWD/config.json:/data/config.json:ro" responses2chat
```

---

## Configuration

Default `config.json` template:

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
    "disable_dsml": false,
    "mirror_reasoning_to_summary": false,
    "default_reasoning_effort": "",
    "session_cache": {
      "enabled": true,
      "ttl": "2h",
      "max_entries": 4096,
      "max_memory_bytes": 134217728,
      "max_hot_bytes": 0,
      "max_disk_bytes": 1073741824,
      "disk_dir": "."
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

### Core Options

| Key | Default | Description |
| --- | --- | --- |
| `listen_addr` | `":8080"` | HTTP bind address. |
| `upstream_mode` | `"dual"` | `"dual"` (Chat at `/v1/*` + DeepSeek at `deepseek.path_prefix`), `"chat_completions"` (Chat only), or `"deepseek_responses"` (DeepSeek at both `/` and `deepseek.path_prefix`). In `"dual"` mode, top-level `upstream_base_url` may be left empty if only `/deepseek/*` is needed (root `/v1/*` returns `503`). |
| `upstream_base_url` | `""` | Base URL for Chat Completions mode (`/chat/completions` appended automatically). In `"deepseek_responses"` mode, overrides `deepseek.upstream_base_url` when set. |
| `upstream_chat_completions_url` | `""` | Full Chat Completions endpoint URL; takes precedence over `upstream_base_url`. |
| `upstream_proxy_url` | `""` | Proxy for upstream requests (`http`, `https`, `socks5`, `socks5h`). Empty falls back to `HTTP_PROXY`/`HTTPS_PROXY`/`NO_PROXY`. |
| `reasoning_passthrough` | `false` | Bridges Responses `reasoning` items to/from non-standard `reasoning_content` (see [Reasoning Passthrough](#reasoning-passthrough)). |
| `retry_unsupported_params` | `true` | Automatically strips rejected fields and retries once when an upstream returns `400` naming unsupported parameters (e.g. ``Unsupported parameter(s): `prompt_cache_key` ``). |
| `bridge_tools` | `false` | Enables lossless `function`-tool bridging for `custom`, built-in `apply_patch`, `local_shell`, `shell`, and `namespace` tools in `chat_completions` mode (including `response.custom_tool_call_input.delta` SSE reconstruction). |

### DeepSeek Options (`deepseek.*`)

| Key | Default | Description |
| --- | --- | --- |
| `path_prefix` | `"/deepseek"` | Sub-route prefix in `dual` mode. Must start with `/` and cannot collide with reserved roots (`/v1`, `/healthz`, `/responses`, `/chat`, `/messages`, `/anthropic`, `/models`). |
| `upstream_base_url` | `"https://api.deepseek.com"` | DeepSeek origin root (trailing `/v1` is normalized automatically). |
| `upstream_proxy_url` | `""` | Dedicated DeepSeek proxy. Empty inherits `upstream_proxy_url` / env; `"direct"` or `"none"` forces a direct connection; otherwise accepts `http`/`https`/`socks5`/`socks5h`. |
| `target_model` / `model_map` | `"deepseek-flash"` / `{}` | Maps incoming model names (`model_map` first, existing `deepseek-*` names preserved, otherwise `target_model`). |
| `restore_response_model` | `true` | Restores the client's originally requested `model` in JSON and SSE responses. |
| `map_web_search` / `enable_read_url` | `true` / `true` | Maps `web_search*` tools to `deepseek_web_search` and optionally attaches `deepseek_read_url`. |
| `conflict_strategy` | `"auto"` | Handling of DeepSeek `400`/`422` conflicts (e.g. `deepseek_web_search` with native `custom` tools, `tool_search`, or `strict` schemas): `"auto"` downgrades and retries pre-stream, `"always_wrap"` pre-wraps `apply_patch` when web search is present, `"never_wrap"` disables retry. |
| `disable_dsml` | `false` | Set to `true` to preserve literal DSML markup in DeepSeek Responses, Chat Completions and Anthropic Messages, in both JSON and SSE. This disables text-to-tool recovery and DSML argument cleanup. Structured tool calls still use the normal bridge. |
| `mirror_reasoning_to_summary` | `false` | Mirrors DeepSeek reasoning output into Responses `summary_text` fields. |
| `default_reasoning_effort` | `""` | Fallback effort (`none`, `minimal`, `low`, `medium`, `high`, `xhigh`, `max`) when omitted by the client. |
| `session_cache` | Enabled, 128 MiB RAM and 1 GiB disk | [Tiered session cache](#tiered-session-cache) for `previous_response_id` and reasoning recovery. |

### Tiered Session Cache

Session snapshots and reasoning items share one memory budget and one disk budget per process. A `previous_response_id` continuation reuses the unchanged prefix of the normalized conversation and unchanged tool metadata. It encodes only the remaining items. Each message has its own block boundaries, so editing one message still allows later identical blocks to be shared. Branches retain their history after earlier response IDs expire or are evicted.

| Tier | Storage | Default behavior |
| --- | --- | --- |
| Hot | Uncompressed JSON in RAM | Keep up to 32 MiB of recent data ready for decoding. |
| Warm | LZ4 in RAM | Use the remaining memory alongside the index. Keep a raw block if compression saves less than 12.5%. |
| Cold | Zstd Fastest on disk | Compress blocks when doing so saves a slot or page. Small records share 4 KiB pages in 256 B to 2 KiB slots. |

| `deepseek.session_cache` setting | Default | Behavior |
| --- | --- | --- |
| `enabled` | `true` | Set to `false` to disable the cache. |
| `ttl` | `"2h"` | Time since the last save. Expiration runs even while idle. Reads do not extend the lifetime. |
| `max_entries` | `4096` | Maximum sessions across all tiers. The separate reasoning limit is four times this count. A reasoning ID and its synthetic `encrypted_content` token use one record. |
| `max_memory_bytes` | `134217728` | Total budget for hot and warm buffers and estimated index overhead, including records on disk. Zero selects the default. |
| `max_hot_bytes` | `0` | Limit for hot buffers **within** the memory budget. Zero selects one quarter of that budget. Larger values are capped at the total budget. |
| `max_disk_bytes` | `1073741824` | Maximum spill file size, allocated on demand in 4 KiB pages. Set to `0` for memory only. |
| `disk_dir` | `"."` | Writable directory relative to the process working directory, or an absolute path. Use a disk-backed volume. A RAM-backed `tmpfs` consumes system memory. |

Near the memory limit, one background worker moves older warm blocks to disk. It selects blocks from the cache without queuing extra copies. At the hard limit, writes may wait for spill I/O or evict the least recently used records. The gateway skips records too large to fit. If it cannot open the spill file, it logs a warning and continues with bounded memory. Read failures count as cache misses.

The temporary file can contain **unencrypted conversation data**. It is unlinked before use on Unix and deleted on close on Windows. Sessions do not survive a restart. Allow additional RAM for concurrent requests, decoded conversations, compression workspaces, responses and the Go runtime. Use a service or container memory limit to bound the whole process.

Check `GET /deepseek/healthz` (or the configured prefix) for `cached_sessions`, `cached_reasoning` and `session_cache`. In dual mode these also appear under `deepseek_responses` at `/healthz`.

- `memory_bytes` includes `hot_bytes`, `warm_bytes` and `index_bytes`. Compare it with `max_memory_bytes`.
- `disk_bytes` counts live pages. `disk_file_bytes` includes reusable space until the disk tier empties.
- `shared_bytes`, `lz4_saved_bytes` and `zstd_saved_bytes` estimate current savings in encoded payload bytes, before allocator and page rounding.
- `reused_items` counts messages linked without re-encoding. `warm_hits` is a subset of `memory_hits`. `async_spills` is a subset of `spills`. Other counters track disk hits, misses, evictions, expirations, rejections and disk errors.

---

## Endpoints

| Route | Mode | Behavior |
| --- | --- | --- |
| `GET /healthz` | All | Health and mode/cache status JSON. |
| `POST /v1/responses` | `dual`, `chat_completions` | Translates Responses API ↔ upstream Chat Completions (JSON & SSE). |
| `POST /v1/chat/completions` | `dual`, `chat_completions` | Streaming chunk-by-chunk passthrough to Chat Completions upstream. |
| `GET /deepseek/healthz` | `dual`, `deepseek_responses` | DeepSeek adapter health and session cache stats. |
| `POST /deepseek/v1/responses` (`/responses`) | `dual`, `deepseek_responses` | Native DeepSeek `/responses` adapter with tool bridging, web search conflict retry, and session cache. WebSocket upgrades return `426`. |
| `POST /deepseek/v1/responses/compact` | `dual`, `deepseek_responses` | Returns `404` so Codex falls back to local compaction. |
| `POST /deepseek/v1/chat/completions` | `dual`, `deepseek_responses` | Native DeepSeek `/v1/chat/completions` with model mapping and strict-schema retry. |
| `POST /deepseek/v1/messages` (`/anthropic/v1/messages`) | `dual`, `deepseek_responses` | Native DeepSeek `/anthropic/v1/messages` (bridges `Authorization: Bearer` ↔ `x-api-key` and supplies `anthropic-version`). |
| `GET /deepseek/v1/models` | `dual`, `deepseek_responses` | Lists configured/available DeepSeek models. |

*(In `deepseek_responses` mode, DeepSeek routes are served both at root and under `deepseek.path_prefix`.)*

### DeepSeek Enhanced Capabilities

- **Responses Lite** automatically bridges tools from `additional_tools`, including the default `functions` namespace. Redeclaring another namespace replaces its members. Client tool search results add matching tools incrementally. A per-turn `allowed_tools` choice limits both the definitions sent to DeepSeek and the tools eligible for DSML recovery.
- **Lossless tool compatibility**: Preserves DeepSeek's native `{"type":"custom","name":"apply_patch"}` while transparently bridging other `custom` tools, `namespace`, `local_shell`, `shell`, and built-in `{"type":"apply_patch"}` via `function` calls and reconstructing native tool events in JSON and SSE responses.
- **Pre-stream conflict recovery**: When `conflict_strategy: "auto"`, `400`/`422` tool or schema conflicts are downgraded incrementally (up to 2 retries: wrapping conflicting `custom` tools, disabling `tool_search`/`defer_loading`, or stripping `strict`) before emitting any bytes to the client.
- **Stateful continuity**: `session_cache` stitches `previous_response_id` turns with stored `instructions` and restores DeepSeek's original `reasoning_text` when stateless clients replay `encrypted_content` items.

---

## Chat Completions Translation (`/v1/responses`)

Translation follows OpenAI's official Responses and Chat Completions specifications. Fields, items, content parts, and tools without a faithful Chat Completions equivalent are dropped rather than leaked upstream (unless `bridge_tools` is enabled).

### Request Field Mapping

| Responses API | Chat Completions | Notes |
| --- | --- | --- |
| `model` | `model` | Passed through. |
| `instructions` | Leading `developer` message | Preserves instruction precedence. |
| `input` | `messages` | Converted by item type, role, and content part. |
| `max_output_tokens` | `max_completion_tokens` | Mapped. |
| `reasoning.effort` | `reasoning_effort` | Mapped (`summary` dropped). |
| `text.format` / `text.verbosity` | `response_format` / `verbosity` | Supports `text`, `json_object`, and `json_schema`. |
| `tools` / `tool_choice` | `tools` / `tool_choice` | Retains `function` tools (plus bridged tools when `bridge_tools: true`). |
| `top_logprobs` | `top_logprobs` + `logprobs: true` | Mapped. |
| `parallel_tool_calls`, `temperature`, `top_p`, `metadata`, `service_tier`, `prompt_cache_key`, `safety_identifier`, `user` | Same key | Passed through. |
| `store` | `store: false` | Explicitly disabled; Responses object storage is not implemented. |
| `stream: true` | `stream: true` + `stream_options.include_usage: true` | Ensures terminal usage metrics. |
| `previous_response_id`, `conversation`, `prompt`, `background`, `context_management`, `include`, `max_tool_calls`, `truncation` | — | Dropped (no stateless equivalent). |

### Roles, Content Parts, and Items

- **Roles**: `system`, `developer`, `user`, and `assistant` map 1:1; `function_call_output` items convert to `role: "tool"` messages linked by `call_id`. Adjacent `function_call` items merge into a single assistant `tool_calls[]` message.
- **Content parts**: `input_text`/`output_text` → `text`; `refusal` → `refusal` (assistant only); `input_image.image_url` → `image_url.url` (user only; `file_id` images dropped); `input_file.file_id`/`file_data` → `file` (user only; `file_url` dropped); tool outputs keep text parts and drop binary/image parts. Messages with no representable parts are dropped.
- **Unsupported items**: `item_reference`, hosted tool calls (web/file search, computer use, code interpreter, image generation), MCP items, and unknown future types are dropped. `custom`, `apply_patch`, `local_shell`, `shell`, and `namespace` tools/items are dropped unless `bridge_tools: true`.
- **Stateless boundary**: `chat_completions` mode does not store conversation objects or emulate server-side hosted tool/MCP agent loops; callers must send full conversation history in `input`.

### Reasoning Passthrough

When `"reasoning_passthrough": true` (default `false`):

- **Input**: Replayed `reasoning` items extract text (`content[].reasoning_text`, falling back to `summary[].summary_text`) and attach it as `reasoning_content` on the following assistant message.
- **Output**: Upstream `reasoning_content` (or `reasoning`) deltas/fields emit Responses `reasoning` items (`summary_text`) and `response.reasoning_summary_part.added` / `response.reasoning_summary_text.delta` / `.done` SSE events.

> Keep this disabled for upstreams that reject `reasoning_content` in requests (such as DeepSeek's API, which returns `400`).

### Responses & SSE Streaming

- **Non-streaming**: Maps assistant text → `message`/`output_text`, refusals → `refusal`, `tool_calls[]` → `function_call` items, preserving URL annotations, token logprobs, and `input_tokens`/`output_tokens` (including cached/reasoning token details). Maps `finish_reason: "length"` → `incomplete` (`max_output_tokens`), `"content_filter"` → `incomplete` (`content_filter`), and normal finishes → `completed`.
- **Streaming**: Translates Chat SSE chunks into typed Responses events with monotonic `sequence_number`: `response.created`, `response.in_progress`, `response.output_item.{added,done}`, `response.content_part.{added,done}`, `response.output_text.{delta,done}`, `response.refusal.{delta,done}`, `response.function_call_arguments.{delta,done}`, `response.{completed,incomplete,failed}`, and `error`. Client disconnects cancel the upstream context immediately.
- **Errors**: Non-2xx OpenAI JSON errors preserve HTTP status and payload; non-JSON upstream errors are wrapped into standard OpenAI `error` objects.

---

## Limits & Security

- **Payload & concurrency bounds**: 32 MiB max request body, buffered translated response, and cumulative stream state; 1 MiB max upstream error body; 16 max concurrent requests (`503` when saturated). Native `/v1/chat/completions` streams without whole-body buffering.
- **Timeouts & shutdown**: 64 KiB max HTTP headers, 10s read-header timeout, 2m request read/idle timeout, 5m upstream response-header & read-idle timeout, 30s per downstream write, 10m total cap on non-streaming translated requests, and 30s graceful drain on `SIGINT`/`SIGTERM`.
- **Hardening**: Upstream HTTP redirects are rejected (`502`); proxy credentials, queries, and fragments are redacted from logs and errors; Unix deployments warn if `config.json` permissions are wider than `0600`.

---

## Self-Update (OTA)

Releases are published by GitHub Actions: rolling `dev` prereleases on pushes to `master`, and stable releases on `vX.Y.Z` tags. Updates verify a signed `version.json` manifest (`manifest_version: 1`), exact-filename `.sha256`, and Ed25519 `.sha256.sig` signature—requiring three-way consistency and rejecting unsigned or legacy manifests.

```bash
responses2chat version                 # Print version, commit, and build time
responses2chat update -check           # Check for updates without installing
responses2chat update                  # Download, verify, and replace binary in place (same PID on Unix)
responses2chat update -channel dev     # Track rolling dev prereleases
```

Settings load from the `update` block in `config.json` (falling back to built-in defaults if absent) and can be overridden via `-channel`, `-source`, `-proxy-url`, `-repo`, and `-config`. Invalid channels, sources, repository names, or proxy URLs fail fast without silent fallback.

> **Maintainer note**: Clients enforcing `manifest_version: 1` intentionally reject older releases; both `stable` and `dev` must publish at least one v1-manifest release. Keep the Ed25519 signing private key exclusively in the `UPDATE_SIGNING_KEY` GitHub Actions secret.

---

## Testing

```bash
go test ./...
go test -race ./...
go vet ./...
```

Integration tests validate both non-streaming and SSE Responses output against the official `github.com/openai/openai-go` SDK.

## References

- [OpenAI Responses API](https://developers.openai.com/api/reference/resources/responses/methods/create)
- [OpenAI Chat Completions API](https://developers.openai.com/api/reference/resources/chat/subresources/completions/methods/create)
- [Migrate to the Responses API](https://developers.openai.com/api/docs/guides/migrate-to-responses)
- [Function Calling Guide](https://developers.openai.com/api/docs/guides/function-calling)
