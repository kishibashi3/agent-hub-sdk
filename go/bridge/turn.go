// turn.go — ターンの計測の差し込み口 (sdk#99、bridges#572)
//
// bridge は 1 ターン (便 1 通を engine に流す) の前後で TurnObserver を呼ぶ。otel の実装は
// go/bridge/otel に置く。ターンのループを SDK が持つ前なので、呼ぶのは bridge 側で、
// SDK が置くのは型と何もしない既定だけ。
//
// tool の span はターンが終わった後に TurnResult.ToolUses からまとめて出す (live には出さない)。
// live に出したくなったら、別の interface として足し、型アサーションで確かめる。
//
// go/bridge は v0 の間は変わりうる。
package bridge

import (
	"context"
	"time"

	agenthub "github.com/kishibashi3/agent-hub-sdk/go"
)

// ToolUse は tool 呼び出し 1 件の記録 (child span 用)。end まで観測できたものだけを入れる。
//
// Args は計測にそのまま出る (otel では tool.args.* 属性)。bridge は、本文・token などの秘匿値を
// 除いた (sanitize 済みの) 許可した key の値だけを入れること。SDK は加工しない。
type ToolUse struct {
	Name    string
	Args    map[string]string
	Start   time.Time // tool の開始を読んだ時刻 (無ければ End と同じ)
	End     time.Time // tool の終了を読んだ時刻
	IsError bool
}

// TurnResult はターン 1 回の計測に要る項目。engine 固有の値は持たない。
type TurnResult struct {
	// UsageKnown は token 数が分かっているか。false なら token 数 3 種は意味を持たない。
	// TotalCostUSD は別で、nil なら不明 (UsageKnown が false でも cost だけ分かるターンがある)。
	UsageKnown           bool
	InputTokens          int
	OutputTokens         int
	CacheReadInputTokens int
	TotalCostUSD         *float64
	IsError              bool
	// Model は実際に応答したモデル名。分からなければ ""。
	Model string
	// SessionID は engine の session / thread の ID。分からなければ ""。
	SessionID string
	ToolUses  []ToolUse
}

// TurnObserver はターンの前後を計測に渡す口。
//
// TurnStarted は engine を呼ぶ前に呼ぶ。返した context を engine の呼び出しと TurnFinished に使う
// (span の親子を保つため)。TurnFinished は engine が返った後に必ず 1 回呼ぶ。err は engine の
// 呼び出しの結果 (nil でも r.IsError は立ちうる)。
type TurnObserver interface {
	TurnStarted(ctx context.Context, msg agenthub.Message) context.Context
	TurnFinished(ctx context.Context, msg agenthub.Message, r TurnResult, err error)
}

// NopTurnObserver は何もしない TurnObserver。計測を使わない bridge の既定。
type NopTurnObserver struct{}

func (NopTurnObserver) TurnStarted(ctx context.Context, _ agenthub.Message) context.Context {
	return ctx
}

func (NopTurnObserver) TurnFinished(context.Context, agenthub.Message, TurnResult, error) {}

var _ TurnObserver = NopTurnObserver{}
