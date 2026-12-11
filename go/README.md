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

## `go/bridge` (bridge layer)

Package `github.com/kishibashi3/agent-hub-sdk/go/bridge` holds the engine-independent
semantics shared by agent-hub bridges (claim / `newly_marked`, journal, state-file naming,
thread-context stage, process-tree handling). It uses only the public API of package
`agenthub`; the core does not know about it.

**`go/bridge` may change incompatibly while the SDK is v0.** Pin the SDK version by tag.

## Requirements

- Go 1.22+
- stdlib only (no external dependencies)

## Related

- [agent-hub server](https://github.com/kishibashi3/agent-hub)
- [Python SDK](../python/)
- [TypeScript SDK](../js/)

## `go/bridge` — 橋の層 (v0)

`github.com/kishibashi3/agent-hub-sdk/go/bridge` は、agent-hub の「橋」(engine を subprocess で回して
hub の便を処理させる常駐物) に共通する部品を置く層です。核の package `agenthub` の公開 API だけを使い、
核は `go/bridge` を知りません。設計は [agent-hub-bridges#572](https://github.com/kishibashi3/agent-hub-bridges/issues/572)、
作業は [agent-hub-sdk#99](https://github.com/kishibashi3/agent-hub-sdk/issues/99) を参照してください。

> **`go/bridge` は v0 の間は変わりうる。** 利用者は SDK の版を tag で固定してください。
> 型・関数の名前や引数は、次の版で変わることがあります。

置いてあるもの:

- 配送: push・pull の選択 (`ResolveDelivery`)、claim と `newly_marked` (`Claim*`)、cursor (`LoadCursor`・`SaveCursor`)
- 状態: journal、statefile
- 文脈: 文脈の段 (`ContextStage`)、thread の文脈 (`FetchThreadContext`)
- プロセス: proctree (`StartProcess`・`KillProcessTree`)、leftover の回収 (`ReapLeftovers`)
- detach: `detach`・`detach-run` サブコマンド (`RunSubcommand`)、spool の走査、便の本文 (`DetachNoticeBody`)、
  便を出す骨組み (`DeliverDetachNotices`。engine を起こす側は `DetachNoticeSink` を実装して差し込む)
- 計測の差し込み口: `TurnObserver`・`TurnResult`・`ToolUse`。何もしない既定は `NopTurnObserver`

置いていないもの (今は bridge 側が持つ): `Engine` interface (ターンのループを SDK が持つ時に入れる。M2 か M4)、
失敗の分類・再試行・休眠 (M2)。

### otel は別 module

SDK の go module (`go/go.mod`) は、他の module に依存しません (require が 0 件)。**この性質を保つため、
otel には依存せず、`TurnObserver` の otel 実装は別 module の `go/bridge/otel`
(`github.com/kishibashi3/agent-hub-sdk/go/bridge/otel`) に置きます。** 依存の向きは「otel の module → SDK の go module」
の一方向です。tag は SDK の go module が `go/vX.Y.Z`、otel の module が `go/bridge/otel/vX.Y.Z` の別の系列で、
SDK の go module を先に tag してから otel の module を tag します。

