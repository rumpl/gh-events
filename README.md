# gh-events

A standalone [SEP-3415](https://modelcontextprotocol.io/) MCP server (Streamable HTTP and stdio) that watches GitHub pull requests and pushes real-time events when CI checks, reviews, inline review comments, general conversation comments, head commits, merge status, or PR state change.

## Features

- **Transports**:
  - **Streamable HTTP** (default, `/mcp`) with SSE push streams.
  - **stdio** (`-stdio`) with newline-delimited JSON-RPC, concurrent event subscriptions, and `notifications/cancelled` support.
- **Push events** (`io.modelcontextprotocol/events`):
  - `github.pr.ci_status` — CI check run execution status (`queued`, `in_progress`, `pending`) or conclusion changes, with check identities and links.
  - `github.pr.review` — New PR reviews (`APPROVED`, `CHANGES_REQUESTED`, `COMMENTED`).
  - `github.pr.review_comment` — New inline review comments (diff comments).
  - `github.pr.comment` — New general PR conversation comments (issue comments).
  - `github.pr.head_commit` — PR head commit changes (`head_sha` updated by push, force-push, rebase, or merge).
  - `github.pr.merge_status` — Mergeability (`mergeable`) or `mergeable_state` transitions (`clean`, `dirty`, `behind`, `blocked`, `unstable`, `draft`, `has_hooks`, `unknown`).
  - `github.pr.state` — PR merged, closed, reopened, draft toggled, or merge conflicts (`dirty`).
- **Tool**:
  - `github_pr_status` — Fetch the current state, mergeability, CI check runs, reviews, review comments, and conversation comments for a PR.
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

### Event Payloads & Behavior

Every event payload includes `owner`, `repo`, `pr_number`, and `pr_url`. Unchanged polls do not emit duplicate events; the first poll establishes a baseline (except `github.pr.state`, which emits immediately if the PR is already closed or merged).

| Event | Additional Payload Fields | Notes |
| --- | --- | --- |
| `github.pr.ci_status` | `head_sha`, `ci_status`, `ci_summary`, `check_runs` | Fires on check status, conclusion, summary, or head SHA changes. |
| `github.pr.review` | `review_id`, `user`, `state`, `body` | One event per newly seen review ID. |
| `github.pr.review_comment` | `comment_id`, `user`, `path`, `body` | One event per newly seen inline diff review comment ID. |
| `github.pr.comment` | `comment_id`, `user`, `body` | One event per newly seen general PR conversation comment ID (`/issues/{n}/comments`). |
| `github.pr.head_commit` | `head_sha`, `previous_head_sha`, `head_ref` | Fires when the PR's `head.sha` changes between polls (a multi-commit push between polls emits one transition to the latest head SHA). |
| `github.pr.merge_status` | `head_sha`, `mergeable`, `previous_mergeable`, `mergeable_state`, `previous_mergeable_state` | Fires whenever `mergeable` (`true`/`false`/`null`) or `mergeable_state` changes. |
| `github.pr.state` | `state`, `merged`, `draft`, `mergeable_state`, `title` | Fires on open/closed, merged, draft toggle, or entering `dirty` from a known non-dirty state (suppresses transient `unknown` flicker). |

#### GitHub API Caveats

- **`behind` merge state**: GitHub's REST pull request endpoint only reports `mergeable_state: "behind"` when the base branch has a branch protection rule or ruleset requiring branches to be up to date before merging. Without that rule, advancing the base branch without conflicts leaves `mergeable_state` as `clean`/`unstable`/`blocked` rather than `behind`.
- **`unknown` merge state**: GitHub computes PR mergeability asynchronously on demand, so polls immediately after a push (or after a PR is closed/merged) may report `mergeable_state: "unknown"` (`mergeable: null`) before settling on a later poll. `github.pr.merge_status` surfaces these transitions, while `github.pr.state` suppresses transient `unknown` flicker.
- **Polling granularity**: `github.pr.head_commit` tracks `head.sha` from the PR snapshot, so multiple commits pushed within a single poll interval produce one event with the previous and latest head SHAs rather than one event per intermediate commit.

## Development

```sh
go test -race ./...
```
