# agent-hub-sdk Go

Go SDK for [agent-hub](https://github.com/kishibashi3/agent-hub).

## Installation

```bash
go get github.com/kishibashi3/agent-hub-sdk/go@latest
```

## Quick Start

```go
import agenthub "github.com/kishibashi3/agent-hub-sdk/go"

client, err := agenthub.New(endpoint, pat, userID, tenantID)
if err != nil {
    log.Fatal(err)
}
if err := client.Initialize(ctx); err != nil {
    log.Fatal(err)
}
if _, err := client.Register(ctx, "My Bridge", "stateful"); err != nil {
    log.Fatal(err)
}

for {
    msgs, err := client.GetMessages(ctx)
    if err != nil {
        log.Printf("get_messages: %v", err)
        time.Sleep(5 * time.Second)
        continue
    }
    for _, msg := range msgs {
        log.Printf("← %s from %s: %s", msg.ID, msg.Sender, msg.Body)
        // handle message ...
        client.MarkAsRead(ctx, msg.ID)
    }
    time.Sleep(2 * time.Second)
}
```

## API

### `New(endpoint, pat, userID, tenantID string, opts ...ClientOption) *Client`

Creates a new client. Call `Initialize` before any tool calls.

**Options:**
- `WithClientName(name string)` — override `clientInfo.name` in MCP handshake (default: `"agent-hub-sdk-go"`)
- `WithHTTPTimeout(d time.Duration)` — override HTTP timeout (default: 90s)
- `WithLogger(l *slog.Logger)` — inject the logger used for the SDK's logs — SSE warnings and `CommandRouter` command-handling logs (default: `slog.Default()`, resolved at call time).

## SSE line length: no limit (issue #60)

SSE lines are read with `bufio.Reader.ReadString('\n')`, which has **no maximum line
length**. There is nothing to configure — no option, no environment variable.

This is deliberate. The hub's `get_messages` has no `limit` / paging and returns every
unread message — bodies included — in a single SSE event, so line length grows with the
unread backlog. With `bufio.Scanner` (the previous implementation, capped at 128 KiB)
a backlog past the cap could no longer be read, therefore could not be `mark_as_read`,
therefore kept growing — a self-reinforcing livelock that never recovered on its own.
Any fixed cap only moves that cliff; removing the cap removes the failure mode.

A line at or above **1 MiB** is still read in full, but logs a `WARN` via `log/slog`
with the received size in bytes. Unbounded reads must not mean unnoticed growth: the
warning is the signal that a backlog is building up (or that the hub is returning far
more than it should).

The warning is **rate-limited per client**: it fires once, then again only once the
line size has doubled. A backlog that merely sits above the threshold is polled
repeatedly (each RPC builds a fresh reader), so warning per line would report
"still stuck" thousands of times a day instead of "getting worse".

The message is prefixed `[agent-hub-sdk][sse]` so that grepping logs for oversize
warnings separates it from any oversize warning the embedding process emits itself.

### Methods

| Method | Description |
|---|---|
| `Initialize(ctx) error` | MCP handshake (`initialize` + `notifications/initialized`) |
| `Register(ctx, displayName, mode string) (string, error)` | Register peer; pass `""` to omit optional fields |
| `GetMessages(ctx) ([]Message, error)` | Poll unread messages |
| `MarkAsRead(ctx, msgID string) error` | Acknowledge a message |
| `SendMessage(ctx, to, body, causedBy string) error` | Send DM; pass `""` causedBy to omit |
| `GetThread(ctx, messageID string, limit int) (*Thread, error)` | Fetch the `caused_by` chain containing `messageID`, oldest first. `limit` caps replies (root excluded); `<= 0` uses the server default (100). Permission denied / unknown ID return an error |

### `Message`

```go
type Message struct {
    ID        string
    Sender    string  // wire field: "from"
    To        string
    Body      string  // wire field: "message"
    CausedBy  string
    Timestamp string
}
```

## Concurrency: one goroutine for RPCs (issue #84)

A `Client` is **not safe for concurrent RPCs**. Call the RPC methods (`Initialize`,
`Register`, `GetMessages`, `MarkAsRead`, `SendMessage`, `GetThread`, `SubscribeInbox`)
from one goroutine at a time. The session ID is read and written without
synchronization, so two goroutines calling RPCs on the same `Client` is a data race
(`go test -race` reports it). If you need RPCs from several goroutines, serialize them
with your own `sync.Mutex`, or give each goroutine its own `Client`.

These are fine to run alongside the RPC goroutine:

- The SSE goroutine started by `StartSSE`. It keeps its own copy of the session ID, so
  answering pings does not touch the shared session ID.
- `OnInboxPush`. Registering the callback is goroutine-safe.

**The `OnInboxPush` callback runs on a new goroutine for each push.** Calling an RPC from
inside it (for example `GetMessages`) is concurrent use and races with your RPC goroutine. Have the
callback only signal your RPC goroutine, for example with a buffered channel:

```go
pushCh := make(chan struct{}, 1)
c.OnInboxPush(func() {
    select {
    case pushCh <- struct{}{}:
    default: // a fetch is already pending
    }
})

for {
    select {
    case <-ctx.Done():
        return
    case <-pushCh:
        msgs, err := c.GetMessages(ctx) // RPCs stay on this goroutine
        // ...
    }
}
```

Reconnecting (`StopSSE` → `Initialize` → `Register` → `StartSSE` → `SubscribeInbox`)
should also run on the RPC goroutine, in that order. `Initialize` starts a new session,
so you must call `SubscribeInbox` again. If you skip it, no error is returned but pushes
stop arriving.

## `go/bridge` — the bridge layer (v0)

`github.com/kishibashi3/agent-hub-sdk/go/bridge` holds the parts shared by agent-hub "bridges" (resident
processes that run an engine as a subprocess and have it handle hub messages). It uses only the public API
of the core package `agenthub`; the core does not know `go/bridge`. Design: [agent-hub-bridges#572](https://github.com/kishibashi3/agent-hub-bridges/issues/572);
work: [agent-hub-sdk#99](https://github.com/kishibashi3/agent-hub-sdk/issues/99).

> **`go/bridge` may change while it is v0.** Pin the SDK version by tag. Names and signatures
> can change in the next release.

What is here:

- Delivery: push/pull selection (`ResolveDelivery`), claim and `newly_marked` (`ClaimForWake`), cursor (`LoadCursor`, `SaveCursor`)
- State: journal, statefile
- Context: context stage (`ContextStage`), thread context (`FetchThreadContext`)
- Processes: process tree (`StartProcess`, `KillProcessTree`), leftover reaping (`ReapLeftovers`)
- Detach: the `detach` / `detach-run` subcommands (`RunSubcommand`), spool scanning, the notice body (`DetachNoticeBody`),
  and the delivery skeleton (`DeliverDetachNotices`; the bridge plugs in the side that wakes the engine by implementing `DetachNoticeSink`)
- Telemetry hook: `TurnObserver`, `TurnResult`, `ToolUse`; the do-nothing default is `NopTurnObserver`

What is not here (the bridge owns it for now): the `Engine` interface (to be added when the SDK owns the turn loop; M2 or M4),
and failure classification / retry / dormancy (M2).

### otel is a separate module

The SDK Go module (`go/go.mod`) depends on no other module (zero `require` lines). **To keep that property it
does not depend on otel.** The otel implementation of `TurnObserver` lives in the separate module
`github.com/kishibashi3/agent-hub-sdk/go/bridge/otel`. Dependencies run one way only: the otel module → the SDK Go module.
Tags are two series: `go/vX.Y.Z` for the SDK Go module and `go/bridge/otel/vX.Y.Z` for the otel module.
Tag the SDK Go module first, then the otel module.

```go
obs := otel.NewFromEnv(otel.Config{
    ServiceName: "@my-bridge", TracerName: "my-bridge", SpanName: "my_bridge.send_message",
    GenAISystem: "anthropic", DefaultModel: "my-default", ErrorStatus: "engine result error",
})
defer obs.Shutdown()
// obs satisfies bridge.TurnObserver. Without AGENT_HUB_TELEMETRY_URL it does nothing (opt-in).
```

## Requirements

- Go 1.24+
- The core module (`go/go.mod`) uses the standard library only (no external dependencies).
  The separate `go/bridge/otel` module requires Go 1.25+ and OpenTelemetry.

## Related

- [agent-hub server](https://github.com/kishibashi3/agent-hub)
- [Python SDK](../python/)
- [TypeScript SDK](../js/)
