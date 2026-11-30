package agenthub

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	mcpSessionIDHeader = "mcp-session-id"
	jsonContentType    = "application/json"
	sseContentType     = "text/event-stream"
	mcpProtocolVersion = "2024-11-05"

	defaultClientName    = "agent-hub-sdk-go"
	defaultClientVersion = "0.1.0"

	// sseReaderBufBytes は SSE 行読み取り用 bufio.Reader の初期バッファサイズ。
	// これは上限ではない。1 行がこれを超えても ReadString が必要なだけ確保して
	// 読み切る (issue #60)。定常状態のメッセージがほぼ収まるサイズにしてあり、
	// 大きい行を読むときだけ一時的にメモリを追加で使う。
	sseReaderBufBytes = 64 * 1024

	// sseLineWarnBytes は「異常に大きい行を受け取った」と判断して WARN を出す閾値。
	//
	// 上限を撤廃した以上、行が巨大化していること自体に誰も気づかない状態になりうる
	// (issue #60 では 128 KiB の固定上限を超えた時点で読めなくなり、しかも
	// "token too long" としか出なかったため切り分けに時間がかかった)。
	// 読み出しは続行したうえで、実サイズを数値でログに残す。
	//
	// 1 MiB は観測済みの backlog から決めた分界点。二重 JSON エンコード
	// (messages 配列 → JSON → MCP content[].text → SSE data: 1 行) を踏まえると
	// 未読 1043 件 (@admin 実績 / body 1 KiB 想定) で約 1.4 MiB に達する一方、
	// 未読 72 件 (@planner 実績 / body 2 KiB 想定) は約 0.18 MiB に収まる。
	// 実機のレスポンスサイズが実測できたら、その値を根拠に置き直す。
	sseLineWarnBytes = 1 << 20 // 1 MiB

	// errRawSnippetBytes は、エラーメッセージに生 payload を埋め込むときの上限バイト数。
	//
	// 従来は bufio.Scanner の 128 KiB 固定上限が事実上のガードになっていたが、
	// #60 で上限を撤廃したため、壊れた巨大レスポンスをそのまま %q で文字列化すると
	// (エスケープで最悪 4 倍に膨らむ) 数 MiB〜数十 MiB のエラー文字列を、
	// しかもメモリが逼迫している状況で生成してしまう。
	// 切り分けには先頭だけあれば足りるので、全長は数値で別に出して本体は切り詰める。
	errRawSnippetBytes = 2048
)

// Client は agent-hub MCP エンドポイントとの接続を管理する。
//
// 実装している MCP 操作:
//   - initialize + notifications/initialized (セッション確立)
//   - tools/call: register / get_messages / mark_as_read / send_message
//   - GET /mcp SSE ストリーム: サーバー ping に自動応答 (issue #41)
//   - resources/subscribe: inbox push 購読 (issue #46)
//
// SSE 対応:
//   - tools/call の応答は JSON または text/event-stream のどちらも受け取る。
//   - StartSSE() で GET /mcp の long-lived connection を開き ping に応答する。
//   - SubscribeInbox() で inbox://@handle を購読し、push で OnInboxPush コールバックを呼ぶ。
//
// # Concurrency
//
// postRPC / tools/call は単一 goroutine からの順次呼び出しを前提とする。
// sessionID フィールドは sync なしで読み書きされるため、複数 goroutine から
// 並列に呼び出すと data race になる。bridge は 1 メッセージを逐次処理する
// 設計なので問題ないが、並列化が必要な場合は呼び出し側で sync.Mutex を使うこと。
//
// SSE goroutine (StartSSE が起動する) は sessionID を初期化時のスナップショットで
// 保持するため、main goroutine の sessionID アクセスと競合しない。
// sendPong は main goroutine と同じ httpClient を使うが、http.Client は
// 複数 goroutine から同時に使っても安全なので、main goroutine の RPC と並列に動作できる。
// inboxCallback は callbackMu で保護され、SSE goroutine からも安全に読める。
type Client struct {
	endpoint   string
	pat        string
	userID     string
	tenantID   string
	clientName string
	sessionID  string // single-goroutine 前提; 並列アクセス不可
	reqIDSeq   atomic.Int64
	httpClient *http.Client
	// sseClient は SSE ストリーム (GET /mcp) 専用クライアント (Timeout=0 = long-lived)。
	sseClient     *http.Client
	sseMu         sync.Mutex // sseCancel / sseDone を保護する
	sseCancel     context.CancelFunc
	sseDone       <-chan struct{}
	callbackMu    sync.Mutex // inboxCallback を保護する
	inboxCallback func()
	// logger は nil のとき slog.Default() を呼び出し時に解決する (WithLogger で注入可)。
	logger *slog.Logger
	// sseWarnedBytes は oversized line WARN を最後に出したときの行サイズ。
	// 0 = 未警告。RPC ごとの reader と SSE ストリームの両方から触るので atomic。
	sseWarnedBytes atomic.Int64
}

// ClientOption は Client の追加設定を行うオプション関数。
type ClientOption func(*Client)

// WithClientName は MCP initialize ハンドシェイクで送る clientInfo.name を上書きする。
// デフォルト: "agent-hub-sdk-go"。
func WithClientName(name string) ClientOption {
	return func(c *Client) { c.clientName = name }
}

// WithHTTPTimeout は HTTP クライアントのタイムアウトを上書きする。
// デフォルト: 90 秒。
func WithHTTPTimeout(d time.Duration) ClientOption {
	return func(c *Client) { c.httpClient.Timeout = d }
}

// WithLogger はこの Client がログ出力に使う *slog.Logger を注入する。
// デフォルト (未指定 / nil) は呼び出し時点の slog.Default()。
//
// library が process-global な slog.Default() に直接書くと、埋め込み側に出力先の
// 注入点が無く、テストも slog.SetDefault を書き換えるしかなくなる (issue #65)。
func WithLogger(l *slog.Logger) ClientOption {
	return func(c *Client) { c.logger = l }
}

// log はこの Client のロガーを返す。未注入なら呼び出し時点の slog.Default()。
func (c *Client) log() *slog.Logger {
	if c.logger != nil {
		return c.logger
	}
	return slog.Default()
}

// warnOversizedLine は sseLineWarnBytes を超えた行について WARN を出す。
//
// 「行ごとに 1 回」では運用上の頻度が決まらない: readFirstSSEData は RPC ごとに
// 新しい reader を作るため、未読が閾値を超えたまま滞留している間は poll のたびに
// 鳴り続ける (issue #65 S1)。前回警告時からサイズが 2 倍以上に増えたときだけ鳴らし、
// 「滞留している」ではなく「悪化している」ことだけを報告する。
//
// sseWarnedBytes は単調増加で、下方向の reset は意図的に持たない (reset 忘れではない)。
// backlog が回復してから同じ水準まで再び悪化した場合、2 回目以降は鳴らない。行単位では
// 閾値未満の行 (event: 行・空行) が毎回リセットしてしまい抑制が壊れるため、reset を入れる
// ならイベント単位の判定が必要で、本 SDK では「鳴らし過ぎない」側に倒している。
func (c *Client) warnOversizedLine(n int) {
	if n < sseLineWarnBytes {
		return
	}
	for {
		prev := c.sseWarnedBytes.Load()
		if prev != 0 && int64(n) < prev*2 {
			return // 前回警告から 2 倍未満 — 滞留しているだけなので鳴らさない
		}
		if c.sseWarnedBytes.CompareAndSwap(prev, int64(n)) {
			break
		}
	}
	c.log().Warn("[agent-hub-sdk][sse] oversized line received — reading it anyway",
		"bytes", n,
		"warn_threshold_bytes", sseLineWarnBytes,
		"hint", "get_messages returns every unread message in one response; a growing line means a growing unread backlog (issue #60). This WARN is rate-limited: it fires again only once the line size doubles.")
}

// WithTransport は httpClient / sseClient 両方の http.Transport を差し替える。
// 主にテストや CI 環境でのカスタム transport 注入用 (モック transport を共有させる場合など)。
// 本番環境では New() がそれぞれ独立した newTransport() を生成するため、
// このオプションを呼ぶ必要はない。
func WithTransport(t *http.Transport) ClientOption {
	return func(c *Client) {
		c.httpClient.Transport = t
		c.sseClient.Transport = t
	}
}

// newTransport は TCP keepalive を明示した per-client http.Transport を生成する。
// http.DefaultTransport を共有しないことで接続プールを分離し、
// ルーターに古い pooled connection を刈り取られる問題を防ぐ (issue #185)。
//
// KeepAlive: 30s — OS 側 TCP keepalive probe を 30 秒ごとに送信し NAT セッションを維持する。
// IdleConnTimeout: 55s — ルーターの NAT idle timeout (一般的に 60〜300s) より短く設定し、
// pool 内の dead connection を先回りして破棄する。
func newTransport() *http.Transport {
	dialer := &net.Dialer{
		Timeout:   30 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	return &http.Transport{
		DialContext:         dialer.DialContext,
		IdleConnTimeout:     55 * time.Second,
		TLSHandshakeTimeout: 10 * time.Second,
		MaxIdleConns:        10,
		MaxIdleConnsPerHost: 2,
	}
}

// New は新しい Client を生成する。Initialize() を呼ぶまで tools/call はできない。
//
// endpoint・pat・userID は必須パラメータ。空文字列を渡すとエラーを返す (fail-fast)。
// tenantID は省略可能 (空文字列 = default tenant)。
func New(endpoint, pat, userID, tenantID string, opts ...ClientOption) (*Client, error) {
	if endpoint == "" {
		return nil, fmt.Errorf("agenthub.New: endpoint is required")
	}
	if pat == "" {
		return nil, fmt.Errorf("agenthub.New: pat is required")
	}
	if userID == "" {
		return nil, fmt.Errorf("agenthub.New: userID is required")
	}
	c := &Client{
		endpoint:   endpoint,
		pat:        pat,
		userID:     userID,
		tenantID:   tenantID,
		clientName: defaultClientName,
		// httpClient と sseClient は接続プールを分離するため別インスタンスの Transport を使う。
		// 共有すると sseClient の長寿命接続が httpClient の MaxIdleConns 枠を消費する。
		httpClient: &http.Client{Timeout: 90 * time.Second, Transport: newTransport()},
		sseClient:  &http.Client{Timeout: 0, Transport: newTransport()}, // long-lived SSE 接続 — タイムアウト無効
	}
	for _, o := range opts {
		o(c)
	}
	return c, nil
}

// ──────────────────────────────────────────────────────────────────────── //
// セッション確立                                                           //
// ──────────────────────────────────────────────────────────────────────── //

// Initialize は MCP initialize ハンドシェイクを行い、sessionID を確立する。
// initialize → notifications/initialized の順で送信する (MCP 仕様)。
// 再接続時に古い sessionID が残っていると HTTP 400 になるため、先頭でクリアする。
func (c *Client) Initialize(ctx context.Context) error {
	c.sessionID = "" // stale session ID をクリア (issue #41)
	params := map[string]any{
		"protocolVersion": mcpProtocolVersion,
		"capabilities":    map[string]any{},
		"clientInfo": map[string]any{
			"name":    c.clientName,
			"version": defaultClientVersion,
		},
	}
	if _, err := c.postRPC(ctx, "initialize", params, false); err != nil {
		return fmt.Errorf("initialize: %w", err)
	}
	if err := c.postNotification(ctx, "notifications/initialized", nil); err != nil {
		return fmt.Errorf("notifications/initialized: %w", err)
	}
	return nil
}

// ──────────────────────────────────────────────────────────────────────── //
// tools/call ラッパー                                                      //
// ──────────────────────────────────────────────────────────────────────── //

// Register は自 peer を agent-hub に登録する。
// displayName と mode は空文字列を渡すと省略される。
func (c *Client) Register(ctx context.Context, displayName, mode string) (string, error) {
	args := map[string]any{"name": c.userID}
	if displayName != "" {
		args["display_name"] = displayName
	}
	if mode != "" {
		args["mode"] = mode
	}
	text, err := c.callToolText(ctx, "register", args)
	if err != nil {
		return "", fmt.Errorf("register: %w", err)
	}
	return text, nil
}

// GetMessages は未読メッセージ一覧を取得する。
// 未読がない場合は空スライスを返す (エラーなし)。
func (c *Client) GetMessages(ctx context.Context) ([]Message, error) {
	text, err := c.callToolText(ctx, "get_messages", nil)
	if err != nil {
		return nil, fmt.Errorf("get_messages: %w", err)
	}
	return ParseMessages(text)
}

// MarkAsRead は指定 ID のメッセージを既読にする (= ack)。
func (c *Client) MarkAsRead(ctx context.Context, msgID string) error {
	args := map[string]any{"message_id": msgID}
	if _, err := c.callToolText(ctx, "mark_as_read", args); err != nil {
		return fmt.Errorf("mark_as_read %s: %w", msgID, err)
	}
	return nil
}

// MarkResult は mark_as_read の結果。
type MarkResult struct {
	// NewlyMarked は、この呼び出しが既読を付けたなら true、既に既読だったなら false。
	// hub が返さない (newly_marked 未対応の版) なら nil。nil を false と同じに扱わないこと:
	// 古い hub と組んだときに全便を「他者が取った」と誤認して捨てる。
	NewlyMarked *bool
}

// MarkAsReadResult は MarkAsRead と同じ操作を行い、既読を付けたのがこの呼び出しかどうかを返す。
// err が非 nil のとき、hub 側で既読になったかどうかは分からない (応答だけが失われた場合がある)。
func (c *Client) MarkAsReadResult(ctx context.Context, msgID string) (MarkResult, error) {
	args := map[string]any{"message_id": msgID}
	text, err := c.callToolText(ctx, "mark_as_read", args)
	if err != nil {
		return MarkResult{}, fmt.Errorf("mark_as_read %s: %w", msgID, err)
	}
	var body struct {
		NewlyMarked *bool `json:"newly_marked"`
	}
	if err := json.Unmarshal([]byte(text), &body); err != nil {
		// 既読化は済んでいる。本文を読めないだけなので「不明」として返す。
		return MarkResult{}, nil
	}
	return MarkResult{NewlyMarked: body.NewlyMarked}, nil
}

// GetThread は messageID が属する caused_by 鎖 (スレッド) を hub の get_thread で取得する。
// messageID は鎖のどの便の ID でもよい (server が root に解決する)。
//
// limit は root を除いた返信の最大件数。0 以下なら省略し server 既定 (100) に任せる
// (server 側の上限は 500)。server は返信を古い順に limit 件取るため、
// 長い鎖では新しい側が切り落とされる。
//
// 閲覧権限なし (鎖に sender / recipient として参加していない)・存在しない ID 等の
// 失敗は error で返す。server はこれらを isError ではなく {"error": "..."} の
// テキストで返すので、ParseThread で検出する。
func (c *Client) GetThread(ctx context.Context, messageID string, limit int) (*Thread, error) {
	args := map[string]any{"message_id": messageID}
	if limit > 0 {
		args["limit"] = limit
	}
	text, err := c.callToolText(ctx, "get_thread", args)
	if err != nil {
		return nil, fmt.Errorf("get_thread %s: %w", messageID, err)
	}
	th, err := ParseThread(text)
	if err != nil {
		return nil, fmt.Errorf("get_thread %s: %w", messageID, err)
	}
	return th, nil
}

// SendMessage は指定の宛先に DM を送る。
// causedBy が空文字列の場合は省略される (因果チェーン任意)。
func (c *Client) SendMessage(ctx context.Context, to, body, causedBy string) error {
	args := map[string]any{
		"to":      to,
		"message": body,
	}
	if causedBy != "" {
		args["caused_by"] = causedBy
	}
	if _, err := c.callToolText(ctx, "send_message", args); err != nil {
		return fmt.Errorf("send_message to %s: %w", to, err)
	}
	return nil
}

// SubscribeInbox は inbox://@<handle> を resources/subscribe で購読する。
// これにより agent-hub サーバーは is_online = true に更新する。
// Initialize() → StartSSE() の後に呼ぶこと。
func (c *Client) SubscribeInbox(ctx context.Context) error {
	params := map[string]any{
		"uri": fmt.Sprintf("inbox://@%s", c.userID),
	}
	data, err := c.postRPC(ctx, "resources/subscribe", params, false)
	if err != nil {
		return fmt.Errorf("SubscribeInbox: %w", err)
	}
	var rpc rpcResponse
	if err := json.Unmarshal(data, &rpc); err != nil {
		return fmt.Errorf("SubscribeInbox: unmarshal: %w", err)
	}
	if rpc.Error != nil {
		return fmt.Errorf("SubscribeInbox: rpc error %d: %s", rpc.Error.Code, rpc.Error.Message)
	}
	return nil
}

// OnInboxPush は inbox push 受信時に呼ばれるコールバックを登録する。
// コールバックは push ごとに新しい goroutine で呼ばれる。コールバック内から
// GetMessages() などの RPC を直接呼ぶと、RPC goroutine との並行呼び出しになり
// data race になる (README「Concurrency」節参照)。コールバックではバッファ付き
// channel 等で RPC goroutine に通知だけ行い、GetMessages() は RPC goroutine 側で呼ぶこと。
// 複数回呼ぶと最後の登録で上書きされる。登録 (OnInboxPush の呼び出し) 自体は goroutine-safe。
func (c *Client) OnInboxPush(fn func()) {
	c.callbackMu.Lock()
	c.inboxCallback = fn
	c.callbackMu.Unlock()
}

// ──────────────────────────────────────────────────────────────────────── //
// 内部実装                                                                 //
// ──────────────────────────────────────────────────────────────────────── //

type rpcRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      *int64 `json:"id,omitempty"` // 通知は omit
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      *int64          `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *rpcError       `json:"error"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type toolCallParams struct {
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments,omitempty"`
}

type toolResult struct {
	Content []contentBlock `json:"content"`
	IsError bool           `json:"isError"`
}

type contentBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// rawSnippet はエラーメッセージに添える生 payload の表現を返す。
// 全長は常に数値で示し、本体は errRawSnippetBytes バイトまでに切り詰める。
func rawSnippet(data []byte) string {
	if len(data) <= errRawSnippetBytes {
		return fmt.Sprintf("raw %d bytes: %q", len(data), data)
	}
	return fmt.Sprintf("raw %d bytes, first %d: %q", len(data), errRawSnippetBytes, data[:errRawSnippetBytes])
}

// errBodySnippet は HTTP エラーレスポンスの body をエラーメッセージ用に読み出す。
//
// body は errRawSnippetBytes バイトまでしか読まない (issue #70)。前段に nginx /
// Cloud Run / LB が居る構成では 502/503 の応答が数百 KiB の HTML になることが
// あり、それを全長エラー文字列に埋めると、切り分けには何の足しにもならないまま
// メモリを食う。io.LimitReader で読み出し自体を止めるので、全長は分からない
// (分かるには全部読む必要がある) — 切り詰めた事実だけを明示する。
//
// escaping は行わない (rawSnippet の %q と異なり body をそのまま載せる) — 小さな
// エラー body をそのままの文字列として読めることを優先した意図的な選択。ただし
// バイト単位の切り詰めは rune を途中で割るので、truncate 時のみ不正な UTF-8 を落とす。
func errBodySnippet(r io.Reader) string {
	// 上限 +1 バイト読んで「上限を超えていたか」を判定する
	body, _ := io.ReadAll(io.LimitReader(r, errRawSnippetBytes+1))
	if len(body) > errRawSnippetBytes {
		return fmt.Sprintf("%s… (truncated at %d bytes)",
			strings.ToValidUTF8(strings.TrimSpace(string(body[:errRawSnippetBytes])), ""), errRawSnippetBytes)
	}
	return strings.TrimSpace(string(body))
}

func (c *Client) callToolText(ctx context.Context, name string, args map[string]any) (string, error) {
	params := toolCallParams{Name: name, Arguments: args}
	data, err := c.postRPC(ctx, "tools/call", params, false)
	if err != nil {
		return "", err
	}
	var rpc rpcResponse
	if err := json.Unmarshal(data, &rpc); err != nil {
		return "", fmt.Errorf("unmarshal rpc response: %w (%s)", err, rawSnippet(data))
	}
	if rpc.Error != nil {
		return "", fmt.Errorf("rpc error %d: %s", rpc.Error.Code, rpc.Error.Message)
	}
	if len(rpc.Result) == 0 {
		return "", fmt.Errorf("rpc result is null for tool %q (no result field in response)", name)
	}
	var result toolResult
	if err := json.Unmarshal(rpc.Result, &result); err != nil {
		return "", fmt.Errorf("unmarshal tool result: %w", err)
	}
	if result.IsError {
		return "", fmt.Errorf("tool returned isError: %s", joinText(result.Content))
	}
	return joinText(result.Content), nil
}

func (c *Client) postNotification(ctx context.Context, method string, params any) error {
	_, err := c.postRPC(ctx, method, params, true)
	return err
}

// postRPC は JSON-RPC リクエストを POST して生のレスポンスボディを返す。
// isNotification=true の場合は id を付けず、レスポンスボディは破棄する。
func (c *Client) postRPC(ctx context.Context, method string, params any, isNotification bool) ([]byte, error) {
	var id *int64
	if !isNotification {
		n := c.reqIDSeq.Add(1)
		id = &n
	}

	reqBody, err := json.Marshal(rpcRequest{
		JSONRPC: "2.0",
		ID:      id,
		Method:  method,
		Params:  params,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(reqBody))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", jsonContentType)
	req.Header.Set("Accept", jsonContentType+", "+sseContentType)
	req.Header.Set("Authorization", "Bearer "+c.pat)
	req.Header.Set("X-Participant-Id", c.userID)
	if c.tenantID != "" {
		req.Header.Set("X-Tenant-Id", c.tenantID)
	}
	if c.sessionID != "" {
		req.Header.Set(mcpSessionIDHeader, c.sessionID)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("http do: %w", err)
	}
	defer resp.Body.Close()

	if sid := resp.Header.Get(mcpSessionIDHeader); sid != "" {
		c.sessionID = sid
	}

	if isNotification {
		io.Copy(io.Discard, resp.Body) //nolint:errcheck
		return nil, nil
	}

	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, errBodySnippet(resp.Body))
	}

	ct := resp.Header.Get("Content-Type")
	if strings.HasPrefix(ct, sseContentType) {
		return c.readFirstSSEData(resp.Body)
	}
	return io.ReadAll(resp.Body)
}

// ──────────────────────────────────────────────────────────────────────── //
// SSE ストリーム (GET /mcp) — ping 自動応答                               //
// ──────────────────────────────────────────────────────────────────────── //

// pingMessage は SSE ストリーム経由で受信する JSON-RPC ping リクエスト。
// ID は int または string のどちらでもよく、pong でそのままエコーバックする。
type pingMessage struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
}

// StartSSE は GET /mcp SSE ストリームを開き、ping に自動応答する
// バックグラウンド goroutine を起動する (issue #41)。
//
// Initialize() を呼び出した後に呼ぶこと (sessionID が設定されている必要がある)。
// 既に SSE goroutine が起動中の場合は StopSSE() を先に呼ぶこと。
// ctx がキャンセルされると goroutine も終了する (StopSSE でも停止可)。
func (c *Client) StartSSE(ctx context.Context) error {
	sid := c.sessionID
	if sid == "" {
		return fmt.Errorf("StartSSE: sessionID is empty; call Initialize() first")
	}

	sseCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})

	c.sseMu.Lock()
	c.sseCancel = cancel
	c.sseDone = done
	c.sseMu.Unlock()

	go c.handleSSEStream(sseCtx, sid, done)
	return nil
}

// StopSSE は SSE goroutine をキャンセルして終了を待つ。
// StartSSE が呼ばれていない場合は no-op。
func (c *Client) StopSSE() {
	c.sseMu.Lock()
	cancel := c.sseCancel
	done := c.sseDone
	c.sseCancel = nil
	c.sseDone = nil
	c.sseMu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}

// handleSSEStream は SSE 接続を管理し、切断時に再接続するバックグラウンドループ。
// ctx がキャンセルされると即座に終了する。
func (c *Client) handleSSEStream(ctx context.Context, sid string, done chan struct{}) {
	defer close(done)
	for {
		if ctx.Err() != nil {
			return
		}
		if err := c.runSSELoop(ctx, sid); err != nil {
			if ctx.Err() != nil {
				return
			}
			// 再接続前に短時間待機する
			select {
			case <-ctx.Done():
				return
			case <-time.After(3 * time.Second):
			}
		}
	}
}

// runSSELoop は GET /mcp SSE ストリームを読み続け、ping イベントに応答する。
// 接続が切断されるか ctx がキャンセルされると返る。
func (c *Client) runSSELoop(ctx context.Context, sid string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.endpoint, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", sseContentType)
	req.Header.Set("Authorization", "Bearer "+c.pat)
	req.Header.Set("X-Participant-Id", c.userID)
	if c.tenantID != "" {
		req.Header.Set("X-Tenant-Id", c.tenantID)
	}
	req.Header.Set(mcpSessionIDHeader, sid)

	resp, err := c.sseClient.Do(req)
	if err != nil {
		return fmt.Errorf("SSE GET: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("SSE GET HTTP %d: %s", resp.StatusCode, errBodySnippet(resp.Body))
	}

	lr := newSSELineReader(resp.Body, c.warnOversizedLine)

	var dataLines []string
	// flush は溜まっている data: 行を 1 イベントとして処理する。
	// blank line での区切りだけでなく、ストリームが blank line 無しで終端した場合にも
	// 呼ぶ (issue #63)。readFirstSSEData も EOF 終端時は同じく flush するが、非 EOF エラーでは
	// 不完全な応答を呼び出し側に返さないため意図的に破棄する (ここはその点だけ作法が異なる)。
	flush := func() {
		if len(dataLines) > 0 {
			c.handleSSEEvent(ctx, sid, []byte(strings.Join(dataLines, "\n")))
			dataLines = dataLines[:0]
		}
	}
	for {
		line, readErr := lr.ReadLine()
		if readErr == nil || line != "" {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if line == "" {
				flush()
			} else if strings.HasPrefix(line, "data:") {
				dataLines = append(dataLines, strings.TrimSpace(strings.TrimPrefix(line, "data:")))
			}
		}
		if readErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// 受信済みのイベントは読み取りエラーの種類によらず捨てない。
			// 行として完結した data: を、後続の接続断だけを理由に落とすと
			// inbox 通知が 1 件無かったことになる (再送されない)。
			flush()
			if errors.Is(readErr, io.EOF) {
				return io.EOF
			}
			return fmt.Errorf("SSE read: %w", readErr)
		}
	}
}

// handleSSEEvent は 1 つの SSE データブロックを処理する。
// ping リクエストを受け取った場合は pong を返す。
// notifications/resources/updated を受信した場合は登録済みコールバックを goroutine で呼ぶ。
func (c *Client) handleSSEEvent(ctx context.Context, sid string, data []byte) {
	var msg pingMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		// 無言 return だと「イベントが届いていない」のか「届いたが解釈できなかった」のか
		// 切り分けられない。#63 で改行終端していない断片も終端時に flush するようになり、
		// ここへ流れ込む入力の発生源が増えたため切り分け用の 1 行を残す (issue #79)。
		// 壊れた payload 自体が巨大な場合があるので rawSnippet で全長 + 先頭
		// errRawSnippetBytes バイトに切り詰める (#68 と同じ方針)。
		c.log().Debug("[agent-hub-sdk][sse] dropped an event that is not valid JSON",
			"error", err,
			"payload", rawSnippet(data))
		return
	}
	switch msg.Method {
	case "ping":
		c.sendPong(ctx, sid, msg.ID)
	case "notifications/resources/updated":
		c.callbackMu.Lock()
		fn := c.inboxCallback
		c.callbackMu.Unlock()
		if fn != nil {
			go fn()
		}
	}
}

// sendPong は ping に対して pong (JSON-RPC result: {}) を POST で返す。
// sessionID はパラメータ sid で受け取り c.sessionID を読まない (data race 回避)。
// 8 秒タイムアウトを設定して PING_TIMEOUT_MS (10 秒) 内に応答できるようにする。
func (c *Client) sendPong(ctx context.Context, sid string, id json.RawMessage) {
	pongCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()

	type pongPayload struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Result  json.RawMessage `json:"result"`
	}
	body, err := json.Marshal(pongPayload{
		JSONRPC: "2.0",
		ID:      id,
		Result:  json.RawMessage(`{}`),
	})
	if err != nil {
		return
	}

	req, err := http.NewRequestWithContext(pongCtx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", jsonContentType)
	req.Header.Set("Accept", jsonContentType+", "+sseContentType)
	req.Header.Set("Authorization", "Bearer "+c.pat)
	req.Header.Set("X-Participant-Id", c.userID)
	if c.tenantID != "" {
		req.Header.Set("X-Tenant-Id", c.tenantID)
	}
	req.Header.Set(mcpSessionIDHeader, sid)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body) //nolint:errcheck
}

// ──────────────────────────────────────────────────────────────────────── //

// sseLineReader は SSE ストリームを行単位で読む。
//
// bufio.Scanner ではなく bufio.Reader + ReadString('\n') を使うのは、
// Scanner が「1 行の最大長」を持ち、超えると ErrTooLong ("token too long") で
// 打ち切るため (issue #60)。agent-hub の get_messages は未読を全件・body 込みで
// 1 イベントに詰めて返すので、行長は未読件数に比例して無制限に伸びる。
// 一度上限を超えると読めない → mark_as_read できない → 未読が増える →
// さらに読めない、という自己強化する livelock になり自然回復しない。
// ReadString は上限を持たず必要なだけ確保して読み切るので、この失敗モード自体が消える。
type sseLineReader struct {
	br *bufio.Reader
	// onOversize は sseLineWarnBytes 以上の行を読んだときに実サイズで呼ばれる。
	// nil 可 (その場合は何もしない)。
	onOversize func(n int)
}

func newSSELineReader(r io.Reader, onOversize func(n int)) *sseLineReader {
	return &sseLineReader{br: bufio.NewReaderSize(r, sseReaderBufBytes), onOversize: onOversize}
}

// ReadLine は次の 1 行を行末の改行を除いて返す。
//
// 行長に上限はない。sseLineWarnBytes を超えた行は onOversize に実サイズを通知したうえで
// そのまま返す (読み出しは続行する)。
// ストリーム終端では最後の断片 (改行で終わっていない行) を返しつつ io.EOF を返すため、
// 呼び出し側は「err != nil でも line が空でなければ処理する」こと。
func (lr *sseLineReader) ReadLine() (string, error) {
	line, err := lr.br.ReadString('\n')
	if n := len(line); n >= sseLineWarnBytes && lr.onOversize != nil {
		lr.onOversize(n)
	}
	line = strings.TrimSuffix(line, "\n")
	line = strings.TrimSuffix(line, "\r")
	return line, err
}

// readFirstSSEData は SSE ストリームから最初のイベントの data を返す。
// agent-hub の tools/call は 1 件のレスポンスしか送らないのでこれで十分。
func (c *Client) readFirstSSEData(r io.Reader) ([]byte, error) {
	lr := newSSELineReader(r, c.warnOversizedLine)

	var dataLines []string
	inEvent := false

	for {
		line, readErr := lr.ReadLine()
		if readErr == nil || line != "" {
			switch {
			case line == "":
				if inEvent && len(dataLines) > 0 {
					return []byte(strings.Join(dataLines, "\n")), nil
				}
				dataLines = dataLines[:0]
				inEvent = false
			case strings.HasPrefix(line, "event:"):
				inEvent = true
			case strings.HasPrefix(line, "data:"):
				inEvent = true
				dataLines = append(dataLines, strings.TrimSpace(strings.TrimPrefix(line, "data:")))
			}
		}
		if readErr != nil {
			if !errors.Is(readErr, io.EOF) {
				return nil, fmt.Errorf("SSE read: %w", readErr)
			}
			break
		}
	}
	if len(dataLines) > 0 {
		return []byte(strings.Join(dataLines, "\n")), nil
	}
	return nil, io.EOF
}

func joinText(blocks []contentBlock) string {
	var parts []string
	for _, b := range blocks {
		if b.Type == "text" && b.Text != "" {
			parts = append(parts, b.Text)
		}
	}
	return strings.Join(parts, "\n")
}
