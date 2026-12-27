# Bull Proxy

**One local endpoint for many LLM providers.** A small router written in Rust with a built-in dashboard: automatic fallback, free-model routing, shared chat memory and token savers. Inspired by [9router](https://github.com/decolua/9router).

![Live map: which provider is answering right now](docs/live.png)

## Features

- **`auto` models**: `auto`, `auto/fast`, `auto/cheap`, `auto/coding`, `auto/smart`, `auto/offline`
- **Routing order**: priority, round-robin, sticky, weighted, least busy, lowest latency or cheapest
- **MCP gateway**: one `/mcp` endpoint in front of several MCP servers
- **Works with your tools**: OpenAI, Claude and Responses (Codex) APIs
- **66 built-in providers**, plus your own URLs. OpenAI, Claude and Gemini upstreams are translated both ways
- **Resilient**: several keys per provider, cooldowns, hedged requests, health probes
- **Shared memory**: send `x-session-id` and any model can continue the conversation
- **Token savers**: shortens tool output (git, tests, builds, search results) before it reaches the model
- **Guardrails**: mask or block secrets, emails, card numbers and your own words in requests
- **Long chats**: summarise old turns; **semantic cache** for reworded single questions
- **Live map**, request log, usage and cost, daily limits and USD budget, response cache, key test, config export and import
- **Small**: about 6 MB binary, about 8 MiB memory in a container after a chat

## Quick start

### Docker

```sh
git clone https://github.com/fahad-ali-md/bull-proxy.git
cd bull-proxy
docker compose up -d --build
docker compose exec bullproxy bullproxy keys   # shows both keys
```

- Port 20128 already in use (for example by a source build)? Start with `BULLPROXY_PORT=20129 docker compose up -d` and use that port below.
- The `keys` command prints both keys. Docker keeps them in its own volume, not in `~/.bullproxy/`: paste the gateway key wherever an example reads `~/.bullproxy/api.key`.
- The built-in Ollama and LM Studio entries point at `localhost`, which is the container itself. For servers on your machine, add a custom provider using `http://host.docker.internal:11434/v1/chat/completions` (Ollama) or port `1234` (LM Studio).

### From source (Rust, macOS or Linux)

```sh
cargo run --release
```

Keys are created in `~/.bullproxy/` on first run.

Open <http://127.0.0.1:20128> and sign in with the **admin key**. Point your client at the proxy with the **gateway key**:

| Setting  | Value |
|----------|-------|
| Base URL | `http://127.0.0.1:20128/v1` |
| API key  | gateway key (`api.key`) |
| Model    | `auto`, or `provider/model` |

```sh
curl http://127.0.0.1:20128/v1/chat/completions \
  -H "authorization: Bearer $(cat ~/.bullproxy/api.key)" \
  -H 'content-type: application/json' \
  -d '{"model":"auto","messages":[{"role":"user","content":"Hello"}]}'
```

The dashboard's **Connect** page has ready snippets for Claude Code, Codex, Cursor and Cline.

## Providers without a key

Pollinations (anonymous, rate limited), free Kilo Gateway models, and a local Ollama or LM Studio. Add your own keys on the **Providers** page for the rest. Many built-in providers have only been checked for a reachable endpoint, not with a real key.

> **Privacy:** `auto` can send your prompt to third-party free providers. Pick a specific `provider/model` for private work.

## Endpoints

| Endpoint | Notes |
|----------|-------|
| `POST /v1/chat/completions` | OpenAI |
| `POST /v1/messages` | Claude |
| `POST /v1/messages/count_tokens` | estimate (characters / 4) |
| `POST /v1/responses` | Codex. Hosted tools are dropped, `previous_response_id` is rejected |
| `POST /v1/embeddings`, `GET /v1/models` | OpenAI |
| `POST /mcp` | MCP gateway, gateway key |
| `GET /health` | no key needed |

## How routing works

Candidates are tried in order. If there is no reply in 5 s, the next one is also called and the first answer wins (a slow request can be billed twice; hedging can be turned off in Settings). Streaming calls get 20 s to send a first event. After a cooldown, a single request probes the key again. A 429 is never retried early.

**Settings** picks the order. `auto` routes use free models unless you allow paid ones.

For your own list (for example paid first, free as backup), create a route with `POST /admin/combos` and `{"name":"smart","models":["provider/model", "..."]}`.

## Optional checks and caches

All are off until you turn them on in **Settings**.

- **Guardrails** check requests, including tool results, before they are stored or sent. Replies and MCP traffic are not filtered.
- **Summaries** send old turns as a summary and keep the originals in SQLite. Writing one is an extra, billed request.
- **Semantic cache** needs an embeddings model from one of your providers. Each question is sent to it.
- **USD budget** counts only requests with a known price.

## MCP gateway

Add servers in **Settings**, then point your MCP client at `http://127.0.0.1:20128/mcp` with the gateway key. Tools are named `server__tool`.

```sh
claude mcp add --transport http bull http://127.0.0.1:20128/mcp --header "Authorization: Bearer $(cat ~/.bullproxy/api.key)"
```

- Only tools are passed through, not resources or prompts. The `x-mcp-header` extension is not supported.
- Command (stdio) servers run programs with your user account. Add only programs you trust. They do not receive your provider keys.
- The Docker image has no Node or shell, so use HTTP servers there.

## Token savers

- **RTK** (on by default): compresses tool output. Shared memory keeps the original text.
- **Caveman, ponytail, custom prompt** (off): add instructions. Input grows, so you save only if replies get shorter.
- **Headroom** (off): calls a Headroom server you run. Fails open.
- Skip for one request with `x-token-saver: off`.

## Configuration

| Variable | Default |
|----------|---------|
| `PORT` | `20128` |
| `HOST` | `127.0.0.1` |
| `BULLPROXY_DATA` | `~/.bullproxy` |
| `BULLPROXY_PORT` | `20128` (Docker Compose, host side) |

macOS autostart: see `deploy/com.bullproxy.plist`.

## Security

- Listens on localhost only by default. Do not expose it to a network without TLS in front.
- Provider keys are stored **unencrypted** in the local SQLite file, readable by your user only.
- Left out on purpose: client impersonation, cookie-based web providers, borrowed OAuth logins and MITM.

## Development

```sh
cargo test
cargo clippy --all-targets -- -D warnings
cd web && npm install && npm run build   # then rebuild with cargo
```

`web/dist` is compiled into the binary, so Node is needed only to change the dashboard.

## License

[MIT](LICENSE). Third-party code and logos: [THIRD_PARTY.md](THIRD_PARTY.md).
