package bridge

import (
	"context"
	"testing"

	agenthub "github.com/kishibashi3/agent-hub-sdk/go"
)

type ctxKey struct{}

type recordingObserver struct {
	started, finished int
	last              TurnResult
}

func (o *recordingObserver) TurnStarted(ctx context.Context, _ agenthub.Message) context.Context {
	o.started++
	return context.WithValue(ctx, ctxKey{}, "span")
}

func (o *recordingObserver) TurnFinished(ctx context.Context, _ agenthub.Message, r TurnResult, _ error) {
	o.finished++
	o.last = r
	if ctx.Value(ctxKey{}) != "span" {
		panic("TurnFinished must receive the context returned by TurnStarted")
	}
}

func TestNopTurnObserver_PassesContextThrough(t *testing.T) {
	var o TurnObserver = NopTurnObserver{}
	ctx := context.WithValue(context.Background(), ctxKey{}, "x")
	if got := o.TurnStarted(ctx, agenthub.Message{ID: "m"}); got != ctx {
		t.Error("NopTurnObserver must return the same context")
	}
	o.TurnFinished(ctx, agenthub.Message{ID: "m"}, TurnResult{}, nil) // 何も起きない
}

// observer の契約: TurnStarted が返した context を TurnFinished に渡せる。
func TestTurnObserver_ContractExample(t *testing.T) {
	o := &recordingObserver{}
	msg := agenthub.Message{ID: "m"}
	ctx := o.TurnStarted(context.Background(), msg)
	o.TurnFinished(ctx, msg, TurnResult{UsageKnown: true, InputTokens: 3, ToolUses: []ToolUse{{Name: "t"}}}, nil)
	if o.started != 1 || o.finished != 1 || o.last.InputTokens != 3 || len(o.last.ToolUses) != 1 {
		t.Errorf("observer = %+v", o)
	}
}
