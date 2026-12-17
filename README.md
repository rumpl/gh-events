# gh-events

Watch GitHub pull requests from Go or run a standalone [SEP-3415](https://modelcontextprotocol.io/) MCP server over Streamable HTTP or stdio.

## Features

- **Transports**:
  - **Streamable HTTP** (default, `/mcp`) with SSE push streams.
  - **stdio** (`-stdio`) with newline-delimited JSON-RPC, concurrent event subscriptions, and `notifications/cancelled` support.
- **Push events** (`io.modelcontextprotocol/events`):
  - `github.pr.ci_status` — CI check run execution status (`queued`, `in_progress`, `pending`) or conclusion changes, with check identities and links.
  - `github.pr.ci_result` — Compact CI notifications for the first failure and completion, without progress updates.
  - `github.pr.review` — New PR reviews (`APPROVED`, `CHANGES_REQUESTED`, `COMMENTED`).
  - `github.pr.review_comment` — New inline review comments (diff comments).
  - `github.pr.comment` — New general PR conversation comments (issue comments).
  - `github.pr.head_commit` — PR head commit changes (`head_sha` updated by push, force-push, rebase, or merge).
  - `github.pr.merge_status` — Mergeability (`mergeable`) or `mergeable_state` transitions (`clean`, `dirty`, `behind`, `blocked`, `unstable`, `draft`, `has_hooks`, `unknown`).
  - `github.pr.state` — PR lifecycle, merge conflicts and merge queue membership.
- **Tool**:
  - `github_pr_status` — Fetch PR state, opening time, mergeability, conflicts, merge queue, CI checks, reviews and comments.
- **Rate-limit friendly**:
  - Shared per-PR ETag conditional requests (`If-None-Match` / `304 Not Modified`).
  - Global inter-request spacing and per-PR poll intervals.
  - Automatic backoff on `Retry-After` and low `X-RateLimit-Remaining`.
  - Multiple subscribers to the same PR share a single poll slot.
- **Clean Markdown output**:
  - Converts GitHub's mixed Markdown/HTML review and comment bodies into clean, inert Markdown (flattening `<details>/<summary>`, stripping scripts/comments/tracking images while preserving alt text and code blocks).

## Authentication

The CLI and the Go client for `https://api.github.com` resolve credentials once at startup. An explicit `Token` takes precedence over:

1. `GITHUB_TOKEN` environment variable
2. `GH_TOKEN` environment variable
3. `gh auth token` (GitHub CLI)

Without a token, GitHub limits requests to public repositories and applies lower rate limits. For a custom `BaseURL`, supply credentials explicitly; the client skips automatic token lookup.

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

Every event includes `owner`, `repo`, `pr_number` and `pr_url`. The first poll establishes a baseline. State subscribers also receive an already closed or merged PR and any active conditions on an open PR.

| Event | Additional Payload Fields | Notes |
| --- | --- | --- |
| `github.pr.ci_status` | `head_sha`, `ci_status`, `ci_summary`, `check_runs` | Fires on check status, conclusion, summary, or head SHA changes. |
| `github.pr.ci_result` | `head_sha`, `phase`, `result`, `counts`, `failed_checks`, `summary` | Typically at most two notifications per commit: [first failure and completion](#compact-ci-results). Reruns can report changed results. |
| `github.pr.review` | `review_id`, `user`, `state`, `body` | One event per newly seen review ID. |
| `github.pr.review_comment` | `comment_id`, `user`, `path`, `body` | One event per newly seen inline diff review comment ID. |
| `github.pr.comment` | `comment_id`, `user`, `body` | One event per newly seen general PR conversation comment ID (`/issues/{n}/comments`). |
| `github.pr.head_commit` | `head_sha`, `previous_head_sha`, `head_ref` | Fires when the PR's `head.sha` changes between polls (a multi-commit push between polls emits one transition to the latest head SHA). |
| `github.pr.merge_status` | `head_sha`, `mergeable`, `previous_mergeable`, `mergeable_state`, `previous_mergeable_state` | Fires whenever `mergeable` (`true`/`false`/`null`) or `mergeable_state` changes. |
| `github.pr.state` | `state`, `merged`, `draft`, `mergeable_state`, `title` | Reports closure, reopening, merges and draft changes. A merge carries `merged_via_queue: true` if the last known queue membership was positive. |

#### Compact CI results

Subscribe to `github.pr.ci_result` over HTTP or stdio, or call `p.Subscribe(ctx, monitor.EventPRCIResult, key, nil)` in Go. The first full poll with readable checks sets a silent baseline for the PR. A new head SHA replaces the previous run without a restart notification. An empty check list is not a completion.

- `failing` fires once per head SHA when the first failure appears while other checks are pending.
- `completed` fires when all checks finish. If the first failure appears at completion, only `completed` fires. Late checks and reruns notify again only if the result or the set of failed check names differs from the last completion for that SHA.

`counts` (`monitor.CICounts`) includes `total`, `passed`, `failed`, `skipped` and `pending`. `failure`, `timed_out`, `cancelled`, `action_required` and `startup_failure` count as failures. The `result` is `failure` if any check failed, `success` if at least one passed and none failed, or `neutral` if all were skipped or neutral.

`failed_checks` (`[]monitor.FailedCheck`) contains only `name`, `conclusion` and `html_url` for each failure. It is `[]` when no checks failed. Use `github.pr.ci_status` for the full check list and progress updates.

#### Conflicts and merge queue

Each state subscriber receives one event per condition that differs from its last report, including when it joins an active watch. Each includes the state fields above and a `summary`.

- `merge_conflicts: true` means GitHub reports `dirty`. The next known non-dirty state sends `merge_conflicts: false`. `unknown` neither creates nor resolves a conflict.
- `merge_queue: true` includes `merge_queue_state` and `merge_queue_position`. Position changes update status without sending another event.
- `merge_queue: false` includes `merge_queue_removal_reason` and `merge_queue_removed_by` when available. Closing or merging a PR sends a lifecycle event instead of a removal.

With a token, each open PR fetch includes one GraphQL POST to `BaseURL + "/graphql"`, including status-only fetches. REST and GraphQL share the HTTP client, request spacing and backoff. An unavailable queue is unknown, not a removal. The monitor keeps the last known membership while the PR is open.

#### GitHub API Caveats

- **`behind` merge state**: GitHub's REST pull request endpoint only reports `mergeable_state: "behind"` when the base branch has a branch protection rule or ruleset requiring branches to be up to date before merging. Without that rule, advancing the base branch without conflicts leaves `mergeable_state` as `clean`/`unstable`/`blocked` rather than `behind`.
- **`unknown` merge state**: GitHub computes PR mergeability asynchronously on demand, so polls immediately after a push (or after a PR is closed/merged) may report `mergeable_state: "unknown"` (`mergeable: null`) before settling on a later poll. `github.pr.merge_status` surfaces these transitions, while `github.pr.state` suppresses transient `unknown` flicker.
- **Polling granularity**: `github.pr.head_commit` tracks `head.sha` from the PR snapshot, so multiple commits pushed within a single poll interval produce one event with the previous and latest head SHAs rather than one event per intermediate commit.

## Embed in Go

With Go 1.26 or later, run `go get github.com/rumpl/gh-events/github/mcpserver` in your module. This stdio server logs merges to stderr:

```go
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"time"

	"github.com/rumpl/gh-events/github/mcpserver"
	"github.com/rumpl/gh-events/github/monitor"
	"github.com/rumpl/gh-events/github/pr"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	p := monitor.New(ctx, monitor.Config{
		Token:      os.Getenv("APP_GITHUB_TOKEN"),
		HTTPClient: &http.Client{Timeout: 20 * time.Second},
		UserAgent:  "my-app",
		Logger:     logger,
	})
	p.SetOnPRMerged(func(ctx context.Context, key pr.Key) {
		logger.InfoContext(ctx, "PR merged", "url", key.URL())
	})
	p.Start()
	defer p.Close()
	if err := mcpserver.ServeStdio(ctx, p, os.Stdin, os.Stdout); err != nil {
		logger.Error("stdio server stopped", "error", err)
	}
}
```

`monitor.Config{}` uses the CLI polling defaults. Set `RequestSpacing` and `MinPollInterval` to change them. The poller, built-in API client and MCP transports share the supplied logger, or use `slog.Default()`.

- **HTTP:** `srv, err := mcpserver.Listen("", p)` reserves an ephemeral loopback port. Install `srv.SetStreamGuard` before `srv.Start()`. Connect to `srv.URL()`, monitor `srv.Errors()` and call `srv.Close(shutdownCtx)` separately from `p.Close()`.
- **Streams:** `p.Subscribe(ctx, monitor.EventPRState, key, nil)` returns an event channel, an unsubscribe function and an error. HTTP passes the guard's context to the subscription; stdio derives a cancelable context per stream. Canceling a stream leaves other subscribers to the same PR running.
- **Status:** Build a key with `pr.New` or `pr.ParseURL`. `p.Statuses([]pr.Key{key})` returns cached states without waiting. `p.FetchNow(ctx, key)` waits for a fresh full snapshot. For direct GitHub API access, use `api.NewClient(ctx, api.Config{...})` from `github.com/rumpl/gh-events/github/api`.
- **Inspection:** The HTTP server implements `mcpevents.Inspector` from `github.com/rumpl/gh-events/mcpevents`. Use `SourceName()`, `ListLiveSubscriptions()`, `CancelLiveSubscription(id)` and `RecentEventLogs(limit)` in process. For stdio, call `ListSubscriptions`, `CancelSubscription` and `RecentEvents` on the poller.

### Persist condition reports

The host owns storage and subscription identity. For a direct subscription, pass `monitor.SubscribeOptions` as the last argument to `p.SubscribeWithOptions(ctx, monitor.EventPRState, key, nil, opts)`. For HTTP, install both hooks before `srv.Start()`:

```go
srv.SetStreamGuard(admit)
srv.SetSubscribeOptions(func(ctx context.Context, event string, key pr.Key) (monitor.SubscribeOptions, error) {
	if event != monitor.EventPRState {
		return monitor.SubscribeOptions{}, nil
	}
	id := listenerID(ctx) // authenticated by admit
	reported, err := store.Load(ctx, id, key)
	if err != nil {
		return monitor.SubscribeOptions{}, errors.New("could not load subscription")
	}
	return monitor.SubscribeOptions{
		Reported: reported,
		Save: func(ctx context.Context, next map[string]bool) error {
			return store.Save(ctx, id, key, next)
		},
	}, nil
})
```

`Reported` is a `map[string]bool` keyed by `monitor.ConditionConflicts` (`conflicts`) and `monitor.ConditionMergeQueue` (`merge_queue`). Missing keys default to false. The resolver receives the guard's context, not client-supplied persistence options. Its errors are visible to clients.

The poller advances memory only after enqueueing an event on that subscriber's channel. A full channel leaves the condition eligible for the next poll. `Save` receives a copy of the updated map, once per subscriber per batch. Saves and merge callbacks run in order outside the polling lock, each with a 15-second context. `Close` cancels and waits for them. Save failures are logged; they do not roll back in-memory delivery.

### Display status

`Statuses` accepts up to 64 keys. It returns `loading` for a first fetch, then `open`, `draft`, `closed`, `merged` or `unknown`. It keeps cached results visible during refresh and retains the title and opening time on failure. The cache holds 512 PRs with at most 64 pending lookups. Results refresh on demand after two minutes; errors have a five-minute cooldown.

`FetchNow` and the `github_pr_status` tool reuse a full snapshot for up to two minutes. If it is missing, expired or status-only, they wait for a shared full fetch. A failed refresh returns an error instead of stale data. Canceling one caller does not cancel the shared fetch.

The snapshot and status tool keep GitHub's `html_url`, `state`, `draft`, `merged`, `created_at` and raw mergeability fields. `merge_queue` is an optional object with `queued`, `position`, `state` and removal details. Use `monitor.StatusFromSnapshot(key, snap)` for the same flat fields as `Statuses`: `url`, `state`, `title`, `opened_at`, `conflicts`, `merge_queue` and `merge_queue_position`.

## Development

```sh
go test -race ./...
```
