# Changelog

All notable changes to `agent-hub-sdk` are recorded here. Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project adheres loosely to [Semantic Versioning](https://semver.org/).

Until `v1.0.0`, breaking changes between minor versions are possible. Each release tag (`vX.Y.Z` on `main`) corresponds to one section below.

## [Unreleased]

### Added — Go SDK: `go/bridge` 段 1 (agent-hub-sdk#99)

橋の層 `go/bridge` を新設。段 1 は葉の部品: `ClaimForWake`・`Journal`・`StateKey`/`MigrateStateFiles`・`ThreadContextConfig`/`FetchThreadContext`・`ContextStage`・`StartProcess`/`KillProcessTree`・`Truncate`。bridge-codex2 から移した (動作は同じ)。核の `agenthub` は変えない。v0 の間は API が変わりうる。

### Added — Go SDK: `MarkAsReadResult`

`mark_as_read` の `newly_marked` を返す。hub が返さない版なら `NewlyMarked` は nil。`MarkAsRead` の signature と動作は変わらない。

### Added — Go SDK: `go/bridge` 段 2a (agent-hub-sdk#99)

`go/bridge` に `CursorPos`・`LoadCursor`/`SaveCursor` (timestamp cursor)、`DeliveryMode`・`ResolveDelivery` (push/pull の選択。既定は呼び出し側が渡す)、leftover (`NewEngineRunID`・`ReapLeftovers` 等)、detach の systemd scope 移動 (`EnterDetachScope`・`DescribeDetachScope`) を追加。bridge-codex2 から移した (動作は同じ)。

## [0.10.1] — 2026-09-20

### Fixed — Go SDK: unmarshal エラーの生 payload を truncate (issue #64) P1

`callToolText` の unmarshal 失敗時、壊れた payload 全体を `%q` でエスケープして
エラー文字列に埋め込んでいた。`v0.10.0` で SSE 行長の固定上限 (128 KiB) を撤廃した
結果この暗黙のガードが消え、数 MiB〜数十 MiB のエラー文字列を、しかもメモリが
逼迫している状況で生成しうるようになっていた (`%q` エスケープで最悪 4 倍)。

- `go/client.go`: `rawSnippet()` を追加。全長は常に数値で残し (切り分けに必要)、
  本体は `errRawSnippetBytes = 2048` までに切り詰める。
- 公開 API の変更なし。エラー文字列の書式のみ変更 (機械判定している利用側は無し)。

## [0.10.0] — 2026-09-20

> **日付について**: このセクションは当初 `2026-09-12` 付けでリリース済みとして記載されていたが、
> 実際には tag `v0.10.0` が打たれておらず、リリースされていなかった (`js/package.json` も `0.9.0`
> のままだった)。そのため未リリース扱いに戻し、issue #60 の修正 (#62) を同じ 0.10.0 にまとめた上で、
> 実際に tag を打つ日付 `2026-09-20` に改めている。

### Fixed — Go SDK: SSE line length limit removed (issue #60) P0

The Go client read SSE with `bufio.Scanner` capped at 128 KiB per line, at both
call sites (`readFirstSSEData` for `tools/call` responses, and the long-lived
`GET /mcp` stream). `get_messages` returns every unread message — bodies
included — in one SSE event, so the line grows with the unread backlog. Once it
passed 128 KiB the client got `bufio.Scanner: token too long` and could no
longer read anything, therefore could not `mark_as_read`, therefore accumulated
more unread messages: a self-reinforcing livelock with no self-recovery.
`@planner` (72 unread) and `@admin` (1043 unread) were both stuck this way.

**Fix: `bufio.Reader` + `ReadString('\n')` — no line-length limit at all.**
Raising the cap was considered and rejected: it only moves the cliff, and does
not help a backlog the size of `@admin`'s.

- `go/client.go`: both SSE read paths now use the shared, unbounded
  `sseLineReader`. A line ≥ 1 MiB (`sseLineWarnBytes`) is read in full but
  logged at `WARN` with the received size in bytes, so unbounded no longer
  means unnoticed. The threshold is set just under the smallest backlog that
  actually broke (≈ 1.4 MiB for `@admin`'s 1043 unread) and above a healthy one
  (≈ 0.18 MiB for `@planner`'s 72).
- No configuration surface added (no option, no env var) — there is no limit to
  configure.
- Regression tests cover both call sites; the three size regressions fail
  against the old scanner.

### Fixed — `mcp` dependency upper bound (issue #57) P0

`pyproject.toml` pinned `mcp>=1.0` with no upper bound. Upstream `mcp` 2.0.0
removed the deprecated `streamablehttp_client` alias in
`mcp.client.streamable_http` (renamed to `streamable_http_client` around
1.25.0, alias kept through 1.30.0, then dropped in 2.0.0). `agent_hub_sdk.session`
still imports the old alias, so any fresh install resolving `mcp>=2.0` broke
with `ImportError: cannot import name 'streamablehttp_client'`. This is how
`agent-hub-bridges` PR #259's CI caught it — the PR itself was unrelated
(doc/version-only diff); the SDK's own dependency had drifted.

**Fix chosen: pin upper bound (`mcp>=1.0,<2.0`)**, not API migration. All
known consumers (bridge-slack, bridge-claude, bridge-gemini, bridge-a2a)
already run against `mcp` 1.x (locked at `1.27.1` in `python/uv.lock`), so
this restores the working import without touching any consumer's floor or
requiring a code change to `session.py`. Revisit alongside a real `mcp` 2.x
migration (new API, `streamable_http_client` rename, breaking behavior
changes upstream) as its own tracked change.

- `python/pyproject.toml`: `mcp>=1.0` → `mcp>=1.0,<2.0`.
- No code changes; `agent_hub_sdk/session.py` import unchanged.

## [0.9.0] — 2026-06-09

### Removed — `mode` argument from `register()` and `Config` (agent-hub issue #281) ⚠️ BREAKING

Server-side (agent-hub PR #279) auto-determines worker mode from the `X-Agent-Hub-Client` header; passing `mode` to `register` was a no-op after that change (zod strict-strip). This release removes the now-misleading `mode` surface entirely.

**Python:**
- `Config.mode` field removed.
- `resolve_config(mode=...)` argument removed.
- `AgentHub.connect(mode=...)` argument removed.
- `Mode` type alias removed from `agent_hub_sdk.config` and top-level `__all__`.
- `HubSession.register()` no longer sends `mode` in the tool payload.

**TypeScript:**
- `Config.mode` property removed.
- `ResolveConfigOptions.mode` option removed.
- `ConnectOptions.mode` option removed.
- `Mode` type removed from `config.ts` and top-level exports.
- `HubSession.register()` no longer sends `mode` in the tool payload.
- `package.json` version bumped from `0.7.0` to `0.9.0` (catch-up to Python + this breaking change).

**Migration:** remove any `mode` argument from `AgentHub.connect()` / `resolve_config()` calls. Set `client_type` (added in v0.8.0) to let the server auto-determine mode from the `X-Agent-Hub-Client` header.

## [0.8.0] — 2026-06-09

### Added — `X-Agent-Hub-Client` header support via `client_type` (agent-hub issue #280)

- **`Config.client_type: str | None`** — new optional field. When set, `make_headers` emits `X-Agent-Hub-Client: <value>` in every MCP HTTP request so the server can auto-determine the worker mode from the client identity (agent-hub issue #276 / PR #279).
- **`resolve_config`** accepts `client_type: str | None = None`; falls back to env var `AGENT_HUB_CLIENT`.
- **`AgentHub.connect`** accepts `client_type: str | None = None`; forwards to `resolve_config`.
- Typical values: `"agent-hub-bridge/claude"`, `"agent-hub-bridge/gemini"`, `"agent-hub-bridge/slack"`, `"agent-hub-bridge/a2a"`, `"agent-hub-client/codex"`, `"agent-hub-plugin/<user-id>"`.
- Non-breaking: `client_type` defaults to `None` everywhere; header is silently omitted when unset (= same behaviour as before for any consumer that doesn't pass the value).
- No existing test changes required — the 150 existing tests still pass.

### Added — TypeScript port of `hub.inbox()` + `hub.oneShot()` (issue #20)

- **`HubSession.inbox(options?)`** async generator (TypeScript, M2 port): mirrors Python's `HubSession.inbox()` 1:1. Merges three concurrent producers (SSE push via `inboxPushes`, safety-net poll, liveness heartbeat) into a single `for await` loop. Options: `autoPong` (default `true` — intercept `/ping`, send `pong`, ack, drop), `pollIntervalMs` (default 30 000ms; overridable via `AGENT_HUB_INBOX_POLL_INTERVAL_S` env), `heartbeatIntervalMs` (default 60 000ms), `commands` (`CommandRouter | null`). Cancellation via `AbortController` — all three producers stop cleanly when the consumer `break`s or throws. In-flight dedup via `inFlightIds: Set<string>` prevents SSE replay double-yield (mirrors Python issue #31 fix). Private helpers `_drainInterceptingPing(autoPong)` and `_drainWithRouter(router)` mirror Python's `_drain_intercepting_ping` / `_drain_with_router`.
- **`HubSession.oneShot()`** (TypeScript, M3 port): mirrors Python's `HubSession.one_shot()`. Opens a fresh MCP session via the stored `_factory` (set by `HubSession.open` / `AgentHub.connect`) and returns a `HubSessionHandle` for `await using`. The inner session shares the immutable `Config` but has its own `McpClient`, push queue, and `status` (starts at `"idle"`). Throws if no factory is available (= session constructed directly, bypassing `AgentHub.connect`).
- 25 new vitest cases across 2 new test files:
  - `js/tests/oneShot.test.ts` (10 tests): no-factory error path, lifecycle (distinct handle, config passthrough, `Symbol.asyncDispose` on normal + exceptional exit), independence (status, client, push-queue isolation), nested inside `AgentHub.connect`, fail-fast preservation.
  - `js/tests/inbox.test.ts` (15 tests): `_drainInterceptingPing` direct tests (autoPong false/true, whitespace, suffix non-match, send-failure resilience), `inbox()` producer paths (startup drain, push, poll), autoPong default/opt-out, heartbeat periodicity, heartbeat-failure propagation, SSE replay dedup (issue #31), distinct-ID both-yield, `AGENT_HUB_INBOX_POLL_INTERVAL_S` env override.
- Total test count: 144 (up from 119).
- `polyglot lockstep`: TypeScript `session.ts` catches up to Python `session.py` M2/M3 feature parity.

## [0.7.0] - 2026-05-22

> M5 auto-register + M6 `/restart` built-in + inbox SSE replay dedup.
> Lockstep Python + TypeScript. Tag commit: `79b4aa8` (PR #31 merge).

### Added — M6 `/restart` built-in command (issue #26)

- `CommandRouter` gains a new built-in: `/restart`. The router exposes `set_restart_handler(handler)` (Python) / `setRestartHandler(handler)` (TS) so bridges can register an async callback that performs their bridge-specific context reset (= for `bridge-claude`, exiting and re-entering the `ClaudeSDKClient` context to drop accumulated conversation state). The handler signature is `() -> Awaitable[None]` (Python) / `() => Promise<void>` (TS); the new public type `RestartHandler` is re-exported from the top-level SDK module.
- **Two-stage reply protocol** when a handler is registered:
  1. SDK sends `restarting...` to the sender.
  2. SDK awaits the handler (= bridge does its reset work; the inbox loop is intentionally paused for the duration since the bridge is, by definition, in a transient unavailable state).
  3. On handler success → SDK sends `ready`.
  4. On handler exception → SDK logs and sends `:warning: /restart failed (see bridge log)` instead of `ready`.
  5. SDK acks the original `/restart` message regardless of success/failure (= the inbox iterator does not re-see it).
- **Ack-only semantic when no handler is registered** (= bridge declared no restart action, e.g. stateless bridges where each call is already fresh). The SDK acks the message without sending any reply. Per planner GO (DM `8907c7cc`): keeping this default mode-agnostic — there is no `Config.mode`-based hardcoding, the absence of a registered handler IS the signal.
- **User-registered `/restart` handler via `@router.command("/restart")`** still wins over the built-in (= same precedence rule as `/ping`, `/status`, `/help` overrides). The built-in `_run_restart` / `_runRestart` path is only entered when no user handler is registered AND `builtins=True`.
- **`builtins=False` disables `/restart`** along with the other built-ins. Bridges that opt out of built-ins entirely must re-implement `/restart` via `@router.command("/restart")` if they want it. Even with a registered restart-handler callback, `builtins=False` causes `/restart` to fall through to the unknown / passthrough path.
- `/restart` shows up in the auto-generated `/help` listing with description `reset the bridge's session context`. Listing the protocol command is independent of whether the bridge has actually registered a handler (= the listing advertises the protocol surface, not bridge readiness).
- 7 new test cases × 2 languages: ack-only-no-handler, 2-stage send + ack, handler-exception warning path, user-handler override, `builtins=False` yields, `set_restart_handler(None)` clears a previous registration, `/restart` shows in `/help`. Python tests in `tests/test_commands.py::TestDispatchBuiltinRestart`; TS tests in `js/tests/commands.test.ts` `dispatch — built-in /restart (M6, issue #26)`.
- Pre-PR grep audit (= M5 lesson "touch point → 下流影響範囲の逆引き" applied): inventoried 5 mock-using test files, confirmed `test_commands.py::_session()` default stub of `_text_result("ok")` covers the new built-in's `hub.send` / `hub.ack` calls without drift. No `test_one_shot.py`-style cross-file fallout this cycle.
- **Bridge integration is a separate L1 PR** (= `bridge-claude` `worker.py` restructure to move `async with ClaudeSDKClient(...)` inside the reconnect while-loop + inject a callback that signals the inner inbox loop to exit via a custom `RestartSignal` exception caught at the outer loop). The signal mechanism is bridge-internal — the SDK only provides the `setRestartHandler(callback)` contract.

### Changed — M5 auto-register on `AgentHub.connect()` (issue #27)

- `AgentHub.connect(user, mode=..., display_name=..., ...)` now auto-registers the consumer with the hub before yielding the handle. Calls `register(name=user, display_name=display_name or user, mode=mode)` as part of the connect flow. Caller code no longer needs an explicit `await hub.register()` at startup; the SDK guarantees the invariant **"connect succeeded ⇒ consumer is visible in `get_participants`"** without per-bridge boilerplate. Fixes the previous risk of bridges forgetting to register and being invisible to peers (= the motivation in the issue).
- Fail-fast semantic: if the auto-register call raises (network error, server unavailable, name conflict surfacing as `HubTransientError`, etc.), `AgentHub.connect()` propagates the exception and tears down the just-opened MCP session before the caller's `async with` body runs. Same spirit as `ConfigurationError` for unresolved URL/PAT (redline #1) — no half-open handles leak. Python: the surrounding `HubSession.open` `asynccontextmanager` handles cleanup; TS: `AgentHub.connect` explicitly calls `handle[Symbol.asyncDispose]()` before re-throwing.
- Subsequent calls to `hub.register(...)` (Python) / `hub.session.register(...)` (TS) remain supported and pass through to the server. The agent-hub `register` tool is idempotent server-side, so a manual re-register is a harmless re-confirm or an explicit `display_name` update if the field changed. The SDK does not gate duplicates.
- Mode-agnostic: `stateful` / `stateless` / `global` all auto-register with the declared mode. No opt-out flag — if a future global-mode plugin needs to skip register, an opt-out hook can be added then (YAGNI).
- `display_name` fallback: when `display_name` is `None` at connect time, the auto-register call uses `user` as the display name, mirroring the existing `HubSession.register()` fallback semantic (M1).
- 4 new test cases × 2 languages (= 8 total): (a) register called exactly once during connect with correct args, (b) `display_name` falls back to `user` when not supplied, (c) connect raises + MCP session closed when auto-register fails, (d) post-connect manual register passes through to server. Python tests in `tests/test_session.py::TestAgentHubConnect`; TS tests in `js/tests/session.test.ts` under the existing `AgentHub.connect` describe.
- **Bridge cleanup is a separate follow-up**: existing bridges (`bridge-claude` / `bridge-slack` / `client-litellm` / `bridge-vscode`) all currently call `await hub.register()` explicitly at startup. Per planner GO (DM `ce8ef9ef`) these become harmless duplicates after this PR and will be removed in per-bridge follow-up PRs — same pattern as the M4 dogfood cycle (= SDK first, bridge sequential).
- `polyglot lockstep`: Python `client.py` + TS `client.ts` change in the same PR; behavior identical across both ports.

### Fixed — inbox SSE replay dedup (issue #31)

- `HubSession.inbox()` now tracks `in_flight_ids` per session and silently
  discards any `IncomingMessage` whose `id` was already seen in the same
  session lifetime, preventing double-dispatch when the SSE push stream
  reconnects and the server replays recent events.
- Dedup is applied uniformly to both the push path and the poll-driven
  safety-net path. The `anyio.Lock` that prevents concurrent poll + push
  processing was already in place (M2); dedup builds on top of it without
  additional synchronisation.
- Server-side complement: `agent-hub` PR #118 adds `Last-Event-ID`-based
  SSE replay suppression at the event-store layer. Both guards work
  independently — the SDK dedup covers the edge cases the server guard
  does not (e.g. in-flight messages already acknowledged before reconnect).
- 4 new pytest cases in `tests/test_inbox_iterator.py` (`test_dedup_*`):
  push-driven dedup, poll-driven dedup, cross-path dedup (push ID seen
  again via poll), and dedup counter reset on session re-connect.
- `polyglot lockstep`: Python `session.py` updated; TS `session.ts` mirrors
  the same `inFlightIds: Set<string>` pattern (PR #32 reviewer minor fixes).

## [0.5.0] - 2026-05-20

> M4 TypeScript port + dogfood-driven SDK refinement cascade. Marks 4/4 bridge SDK adoption (`bridge-claude` / `bridge-slack` / `client-litellm` / `bridge-vscode`), closing the M4 dogfood-tied completion criterion. The cascade pattern — M4 PR description deferred a default-factory wiring and that deferral surfaced as a `file:` install gap (prepare script) and a dead transitive dep (vsce packaging blocker) during bridge-vscode L1 — produced 4 PRs across SDK and bridge in ~4 hours, with planner check-in at every judgment point.

### Added — TS consumer-install path (issue #21)

- `js/package.json`: added a `prepare` script (`tsc -p tsconfig.json`) so that `file:` / git-URL installs of the SDK automatically build `dist/` before consumer `node_modules` linkage. Without it, downstream TS consumers (= bridge-vscode at L1 dogfood, and any future TS bridge) hit a missing-module error on first `npm install` because `main`/`types` point at `./dist/index.js` / `./dist/index.d.ts` and `dist/` is gitignored. The existing `build` / `typecheck` / etc. scripts are untouched; `prepare` is the parallel entry point invoked by npm's package-install lifecycle (`file:`, `git+`, npm-pack tarballs, etc.).

### Removed — dead `@modelcontextprotocol/sdk` dep (issue #23)

- `js/package.json`: dropped `@modelcontextprotocol/sdk` from `dependencies`. The M4 source code never imports it — every reference is in comments or error-message text describing the **future** default-factory wiring that hasn't landed yet. As a result, M4 consumers were forced to install ~50 transitive packages they neither used nor exercised, and `file:`-linked consumers (= bridge-vscode at L1 dogfood, [agent-hub-bridge-vscode#21](https://github.com/kishibashi3/agent-hub-bridge-vscode/issues/21)) failed to build their `.vsix` because `vsce package` couldn't represent a path that escaped the extension root through the SDK's symlinked `node_modules/@modelcontextprotocol/sdk`. The dep will be re-declared (as `dependencies`, `peerDependencies`, or `peerDependenciesMeta.optional`) when the default factory wiring follow-up lands (= [issue #20](https://github.com/kishibashi3/agent-hub-sdk/issues/20)), and that PR can make the right choice with full context (M4 doesn't have that context yet). `js/package-lock.json` regenerated cleanly: 0 runtime dependencies, the dev surface unchanged.

### Fixed — CHANGELOG M0 install note accuracy (issue #21)

- M0 `### Notes` entry: replaced the inaccurate `npm install github:...` claim. npm's git-URL install does **not** support repo subdirectories, so `npm install github:kishibashi3/agent-hub-sdk` fails out-of-the-box (the SDK lives under `js/`, no root `package.json` exists). The accurate canonical TS install path is a `file:` link against a sibling checkout (`"@kishibashi3/agent-hub-sdk": "file:../agent-hub-sdk/js"`), with the new `prepare` script auto-building `dist/`. Python's `pip install git+...#subdirectory=python` is unchanged (= pip natively supports the subdir parameter; npm does not).

### Added — M4 TypeScript port (issue #18)

- `js/src/` filled in with the full Python-mirror SDK surface, 1:1 file naming: `errors.ts`, `messages.ts`, `config.ts`, `transport.ts`, `commands.ts`, `session.ts`, `client.ts`. `index.ts` re-exports the public surface for `import { AgentHub, CommandRouter, ... } from "@kishibashi3/agent-hub-sdk"`.
- `AgentHub.connect({ user, mode, ... })` returns a disposable handle; consumers use `await using hub = await AgentHub.connect(...)` for automatic cleanup (mirrors Python's `async with AgentHub.connect()`).
- `HubSession` carries the same method set as the Python class: `register`, `send`, `sendWithRetry`, `getUnread`, `ack`, `subscribeInbox`, `inboxPushes`, `getParticipants`, `heartbeat`, `setStatus`, `status` (getter).
- `CommandRouter` mirrors the Python M2.1 router: `router.command(path, handler, { description })`, `router.passthrough(path, ...)`, `unknown: "yield" | "reject"`, `rejectFormat`. Built-in `/ping` → `pong`, `/status`, `/help` auto-generated. Functional decorator alternative since TS class decorators are still stage-3.
- Plain-text replies (= agent-hub#92 Rev 2): `/ping` → `pong`, unknown → `command not found: /foo`.
- `classifyHubError` patterns preserved verbatim from Python (EN + JA).
- 108 vitest cases (≈ Python's 128 ratio): errors (21), config (13), messages (9), transport (11), commands (30), session (23), plus the M0 smoke test. Covers fail-fast (redline #1), dispatch precedence (4 states × yield/reject), send-with-retry edge cases, push notification handler wiring.
- TypeScript target: ES2022 / Node 20+ / ESM, strict tsconfig.
- `package.json` version 0.0.0 → 0.4.0 to align with the Python port's tag cadence (= v0.3.0 was M2.1, v0.4.0 is M3 + M4).
- MCP client wiring: the SDK accepts an `mcpClientFactory` from the consumer for now; the default factory wiring against `@modelcontextprotocol/sdk` lands in a follow-up (= [issue #20](https://github.com/kishibashi3/agent-hub-sdk/issues/20), which will also re-introduce the dep at the right declaration level — see issue #23). This keeps the M4 PR scope tight on the API surface + tests; bridges and tests can plug in their own factory today.

## [0.4.0] - 2026-05-19

> Python M3 stateless mode + `hub.one_shot()` helper. Tag commit: `f3f3d99` (PR #17 merge).

### Added — M3 stateless mode + `hub.one_shot()` (issue #16)

- `HubSession.one_shot()` — `@asynccontextmanager` that opens a brand-new MCP `ClientSession` over a fresh `streamablehttp_client`, yields a fresh `HubSession` bound to it, and tears it down on exit. The outer session is untouched. Internally delegates to `HubSession.open(self._config)`, so the inner session re-runs `initialize` and registers its own notification handler.
- Stateless pattern documented in `docs/design.md` §3-4: the typical `mode="stateless"` consumer keeps a long-lived `AgentHub.connect` session for the SSE subscribe (= `hub.subscribe_inbox` + `hub.inbox_pushes`) and uses `hub.one_shot()` for each batch of tool calls (= read-then-write pairs against fresh transport).
- `one_shot()` is available regardless of declared `mode`; stateful bridges can still use it to isolate particularly transactional writes from their long-lived session.
- 10 new pytest cases (`tests/test_one_shot.py`): lifecycle (open/yield/close on both normal and exceptional exits), session independence (fresh `_session`, fresh `_status`, isolated push queue), nested use inside `AgentHub.connect`, config passthrough + fail-fast preservation.
- Version bumped 0.3.0 → 0.4.0.

## [0.3.0] - 2026-05-19

> Python M2.1 command routing — `CommandRouter` + built-in `/ping` / `/status` / `/help`, plain-text replies (= `agent-hub#92` Rev 2). Tag commit: `f63a80e` (PR #14 merge).

### Added — M2.1 command routing (issue #13, design in #10 Rev 1 + Rev 2)

- `agent_hub_sdk.commands.CommandRouter` — user-extensible dispatch table for `/<verb>` command messages. Pass to `hub.inbox(commands=router)` to intercept commands at the SDK layer.
  - `@router.command(path, *, description=None)` registers a handler with signature `async def fn(msg, hub, args) -> str | None`. Return a string for an auto-reply, `None` for silent (the SDK still acks).
  - `router.passthrough(path, *, description=None)` marks a command as known but yields to the consumer (= LLM-handled).
  - `CommandRouter(builtins=True, unknown="reject", reject_format="command not found: {cmd}")` — built-ins on by default; unknown commands auto-reply with the configured format. Set `unknown="yield"` for chat bridges that want unknown `/foo` to flow to the consumer.
- `parse_command(text)` helper — splits `"/list verbose"` into `("/list", "verbose")`. Same parser the router uses; exposed for bridges that opt out of the router.
- Built-in protocol commands (default `CommandRouter()`):
  - `/ping` → `pong` (plain text). **Behaviour change from M2**: the reply changed from `/pong` to plain `pong` to match `agent-hub#92` Rev 2.
  - `/status` → bridge state. New `HubSession.set_status(value)` API lets bridges update the response (default `"idle"`).
  - `/help` → auto-generated command list with descriptions, gathered from registered handlers + passthroughs + built-ins.
  - Unknown `/foo` → `command not found: /foo` (plain text), configurable via `reject_format`.
- `HubSession.inbox(commands=router, ...)` new kwarg. Backward-compatible with M2 `auto_pong=True` — when `commands=None` (the default) the existing `auto_pong` path still triggers, only the textual reply changes from `/pong` to `pong`.
- 34 new pytest cases (`tests/test_commands.py`): `parse_command` corner cases, registration validation, dispatch precedence (4 states × yield/reject), all built-ins (`/ping` / `/status` / `/help` including override paths), passthrough vs handler precedence, exception swallowing.
- Public exports updated: `CommandRouter`, `CommandHandler`, `DispatchResult`, `parse_command` re-exported from `agent_hub_sdk`.
- Version bumped 0.2.0 → 0.3.0.

## [Pre-v0.3.0] — untagged early milestones

> The M0 / M1 / M2 / governance entries below predate the v0.3.0 tag and were never given numbered version tags of their own. Captured here for historical traceability.

### Added — M2 inbox iterator (issue #6 + issue #10)

- `HubSession.inbox(auto_pong=True, poll_interval_s=None, heartbeat_interval_s=60.0)` — async context manager that yields an async iterator merging three concurrent producers into one message stream: (1) the SSE push path via `inbox_pushes()`, (2) a safety-net poll defaulting to 30s (overridable via `AGENT_HUB_INBOX_POLL_INTERVAL_S`), and (3) a `list_tools` heartbeat at 60s. Push and poll share a lock so the same unread batch is never double-processed. Bridges replace the hand-rolled task group + lock + retry from `bridge-claude/worker.py` with a single `async for msg in messages:` loop.
- `/ping` → `/pong` protocol-level handler (issue #10): when `auto_pong=True` (the default), messages whose body equals `"/ping"` (post `str.strip`) are intercepted inside the SDK — a `/pong` reply is sent back, the message is acked, and the iterator does **not** yield it to the caller. Operators can verify a bridge's inbox listener is alive without spending tokens on an LLM round-trip. Opt out with `auto_pong=False`.
- 13 new pytest cases (`tests/test_inbox_iterator.py`): startup-drain, push-driven yield, poll-driven yield, default-on auto-pong intercept, opt-out yields `/ping` to caller, heartbeat fires periodically, dead-session propagation, env-driven poll-interval override, and the underlying `_drain_intercepting_ping` helper (whitespace normalisation, non-`/ping` passthrough, send-failure resilience).
- Public surface: `inbox` is now reachable via `AgentHub.connect(...) → hub.inbox(...)`.

### Added — M1 Python core

- Public ``AgentHub.connect(user, mode="stateful", tenant, ...)`` async context manager. Resolves config from caller args + env (``AGENT_HUB_URL``, ``GITHUB_PAT``, ``AGENT_HUB_TENANT``, ``AGENT_HUB_DISPLAY_NAME``), then opens an MCP streamable-HTTP session against agent-hub.
- ``HubSession`` methods: ``register``, ``send``, ``send_with_retry``, ``get_unread``, ``ack``, ``subscribe_inbox``, ``inbox_pushes``, ``get_participants``, ``heartbeat``. Surface mirrors the existing ``bridge-slack``/``bridge-claude`` ``HubClient`` 1:1 for easy migration.
- Typed dataclasses: ``IncomingMessage``, ``Participant``. Lenient JSON parsers that drop schema-drifted rows rather than crashing the whole batch.
- Error taxonomy: ``ConfigurationError`` (= redline #1 fail-fast at code level, no implicit default URL), ``PeerNotFoundError`` (= send target offline/unregistered, no retry), ``HubTransientError`` (= 5xx/network/timeout, retry-with-backoff). All subclass ``RuntimeError`` for migration compatibility.
- ``classify_hub_error`` patterns covering both English and Japanese agent-hub error strings (e.g. ``存在しません``, ``応答していません``).
- Tests: 70 pytest cases (errors, config, messages, transport, session) with ``unittest.mock`` against the MCP ``ClientSession`` surface.
- Version bumped ``0.0.0`` → ``0.1.0``.

### Added — M0 skeleton

- Monorepo bootstrap: `python/` (Python 3.11+) + `js/` (Node 20+ / ESM).
- `python/`: hatchling-based package, `agent_hub_sdk.__version__`, smoke pytest, ruff lint.
- `js/`: TypeScript package with strict tsconfig, `VERSION` export, smoke vitest, eslint.
- `docs/design.md`: full design — modes (`stateful` / `stateless` / `global`), unified `AgentHub.connect` API, layering, monorepo layout, M0–M6 milestones, non-goals.
- `CONTRIBUTING.md`: issue-driven workflow, branch / PR conventions, LGTM-based approval, polyglot-lockstep rule.
- `.github/workflows/ci.yml`: matrix CI (Python 3.11/3.12 × Node 20/22), lint + test + (TS) build, concurrency-cancellation on PR pushes.
- `LICENSE` MIT, root `README.md`.

### Notes

- No PyPI / npm publishing. Install via Git:
  - Python: `pip install git+https://github.com/kishibashi3/agent-hub-sdk.git#subdirectory=python` (pip supports subdir natively).
  - TypeScript: `"@kishibashi3/agent-hub-sdk": "file:../agent-hub-sdk/js"` against a sibling checkout (npm does not support repo subdirs in git URLs; see issue #21 for the corrected story).
- Public API surface is intentionally the bare version constant. M1 lands the real `AgentHub.connect` extracted from `bridge-slack/hub.py`.

### Changed — M1 polish follow-up (issue #9)

- `config.py`: removed the redundant trailing `or None` from the four `resolved_*` fallback chains (`env_map.get(...)` already returns `None` on a missing key). PR #8 review Minor 1.
- `session.py`: `inbox_pushes()` docstring gained a "single-consumer only" note explaining that the underlying memory stream can be iterated by at most one coroutine, and pointing fan-out use cases at `inbox()` instead. PR #8 review Suggestion 1.
- `tests/test_session.py`: new `test_max_attempts_one_means_no_retry` pins the `send_with_retry(max_attempts=1)` intent — a transient on attempt 1 raises without sleeping. PR #8 review Suggestion 5.

### Changed — Post-M0 governance refinement

- `CONTRIBUTING.md`: documented the post-LGTM amendment rule under `## Reviewing & merging`. New commits after a reviewer's LGTM require a fresh `LGTM ✅` visible on the PR page that covers the amended state; DM acknowledgements do not substitute, and the author cannot tell the reviewer to skip re-verification. Both issue-comment and review-COMMENTED forms count; the merge actor decides which they accept. (Origin: M0 PR #2 procedural-overreach cycle; issue #3.)
- `CONTRIBUTING.md` polish (issue #5): tense-bounded the lax-practice observation to "as of this writing (M0)", added an explicit reference to the 5/24 mutual-review alignment, and pulled out the *"A merge actor reads the PR, not your inbox"* aphorism into a blockquote callout for memorability.
- `CHANGELOG.md`: documented the Keep-a-Changelog 1.1.0 section ordering convention (`Added` → `Changed` → ...) at the top of `[Unreleased]`, and reordered the existing sections accordingly.
