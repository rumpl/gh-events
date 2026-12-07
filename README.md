# gh-events

A standalone [SEP-3415](https://modelcontextprotocol.io/) MCP server (Streamable HTTP and stdio) that watches GitHub pull requests and pushes real-time events when CI checks, reviews, inline review comments, or PR state change.

## Features

- **Transports**:
  - **Streamable HTTP** (default, `/mcp`) with SSE push streams.
  - **stdio** (`-stdio`) with newline-delimited JSON-RPC, concurrent event subscriptions, and `notifications/cancelled` support.
- **Push events** (`io.modelcontextprotocol/events`):
  - `github.pr.ci_status` — CI check run execution status (`queued`, `in_progress`, `pending`) or conclusion changes, with check identities and links.
  - `github.pr.review` — New PR reviews (`APPROVED`, `CHANGES_REQUESTED`, `COMMENTED`).
  - `github.pr.review_comment` — New inline review comments.
  - `github.pr.state` — PR merged, closed, reopened, draft toggled, or merge conflicts (`dirty`).
- **Tool**:
  - `github_pr_status` — Fetch the current state, CI check runs, reviews, and review comments for a PR.
- **Rate-limit friendly**:
  - Shared per-PR ETag conditional requests (`If-None-Match` / `304 Not Modified`).
  - Global inter-request spacing and per-PR poll intervals.
  - Automatic backoff on `Retry-After` and low `X-RateLimit-Remaining`.
  - Multiple subscribers to the same PR share a single poll slot.
- **Clean Markdown output**:
  - Converts GitHub's mixed Markdown/HTML review and comment bodies into clean, inert Markdown (flattening `<details>/<summary>`, stripping scripts/comments/tracking images while preserving alt text and code blocks).

## Authentication

Credentials are resolved once at startup in order:

1. `GITHUB_TOKEN` environment variable
2. `GH_TOKEN` environment variable
3. `gh auth token` (GitHub CLI)

Without a token, unauthenticated GitHub API requests are used (subject to GitHub's lower rate limits and public repos only).

## Usage

### Streamable HTTP

```sh
go run .
```

Or build a binary:

```sh
go build -o gh-events .
./gh-events
```

By default the server listens on `http://127.0.0.1:8080/mcp`.

### stdio

```sh
./gh-events -stdio
```

Logs are always written to `stderr`, keeping `stdout` clean for JSON-RPC frames.

### Flags & Environment Variables

| Flag | Environment Variable | Default | Description |
| --- | --- | --- | --- |
| `-stdio` | `GH_EVENTS_STDIO` | `false` | Serve MCP over stdio instead of Streamable HTTP |
| `-addr` | `GH_EVENTS_ADDR` | `127.0.0.1:8080` | HTTP listen address (ignored with `-stdio`; use `127.0.0.1:0` for an ephemeral port) |
| `-poll-interval` | `GH_EVENTS_POLL_INTERVAL` | `30s` | Minimum interval between polls of the same PR |
| `-request-spacing` | `GH_EVENTS_REQUEST_SPACING` | `1.5s` | Minimum global delay between GitHub API requests |
| `-log-level` | `GH_EVENTS_LOG_LEVEL` | `info` | Log level (`debug`, `info`, `warn`, `error`) |

### Subscription / Tool Arguments

All events and `github_pr_status` take:

```json
{
  "owner": "docker",
  "repo": "go-chat",
  "pr_number": 89
}
```

## Development

```sh
go test -race ./...
```
