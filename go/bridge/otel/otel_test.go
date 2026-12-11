package otel

import (
	"context"
	"errors"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	agenthub "github.com/kishibashi3/agent-hub-sdk/go"
	"github.com/kishibashi3/agent-hub-sdk/go/bridge"
)

const testMsgID = "11111111-2222-3333-4444-555555555555"

func testConfig() Config {
	return Config{
		ServiceName: "@test", TracerName: "bridge-test", SpanName: "bridge_test.send_message",
		GenAISystem: "openai", DefaultModel: "test-default", ErrorStatus: "test result error",
	}
}

func newTestObserver(t *testing.T) (*Observer, *tracetest.InMemoryExporter) {
	t.Helper()
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	o := NewWithTracerProvider(tp, testConfig())
	t.Cleanup(o.Shutdown)
	return o, exp
}

func attrMap(s tracetest.SpanStub) map[string]any {
	m := map[string]any{}
	for _, a := range s.Attributes {
		m[string(a.Key)] = a.Value.AsInterface()
	}
	return m
}

func TestObserver_RootAndToolSpans(t *testing.T) {
	o, exp := newTestObserver(t)
	cost := 0.5
	start := time.Now().Add(-2 * time.Second)
	o.TurnFinished(context.Background(), agenthub.Message{ID: testMsgID}, bridge.TurnResult{
		UsageKnown: true, InputTokens: 10, OutputTokens: 20, CacheReadInputTokens: 3, TotalCostUSD: &cost,
		ToolUses: []bridge.ToolUse{{Name: "shell", Args: map[string]string{"cmd": "ls"}, Start: start, End: start.Add(time.Second)}},
	}, nil)
	spans := exp.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("spans = %d, want 2", len(spans))
	}
	var root, tool tracetest.SpanStub
	for _, s := range spans {
		switch s.Name {
		case "bridge_test.send_message":
			root = s
		case "tool.shell":
			tool = s
		}
	}
	a := attrMap(root)
	if a["gen_ai.request.model"] != "test-default" || a["gen_ai.system"] != "openai" || a["gen_ai.usage.input_tokens"] != int64(10) || a["gen_ai.usage.cost_usd"] != 0.5 {
		t.Errorf("root attrs = %v", a)
	}
	if _, ok := a["gen_ai.response.model"]; ok {
		t.Errorf("response.model must be absent when TurnResult.Model is empty: %v", a)
	}
	if root.Parent.TraceID().String() != "11111111222233334444555555555555" || root.Parent.SpanID().String() != "1111111122223333" {
		t.Errorf("parent = %v", root.Parent)
	}
	if tool.Parent.SpanID() != root.SpanContext.SpanID() {
		t.Error("tool span must be a child of root")
	}
	ta := attrMap(tool)
	if ta["tool.name"] != "shell" || ta["tool.args.cmd"] != "ls" || ta["duration_ms"] != int64(1000) {
		t.Errorf("tool attrs = %v", ta)
	}
}

func TestObserver_ModelResolutionAndUsageUnknown(t *testing.T) {
	o, exp := newTestObserver(t)
	cost := 1.25
	o.cfg.RequestModel = "req-model"
	// usage 不明でも cost だけは出る。応答モデルがあれば request.model にも response.model にも乗る。
	o.TurnFinished(context.Background(), agenthub.Message{ID: testMsgID}, bridge.TurnResult{
		UsageKnown: false, TotalCostUSD: &cost, Model: "real-model", IsError: true,
	}, nil)
	root := exp.GetSpans()[0]
	a := attrMap(root)
	if a["gen_ai.request.model"] != "real-model" || a["gen_ai.response.model"] != "real-model" {
		t.Errorf("attrs = %v", a)
	}
	if _, ok := a["gen_ai.usage.input_tokens"]; ok {
		t.Errorf("token attrs must be absent when usage unknown: %v", a)
	}
	if a["gen_ai.usage.cost_usd"] != 1.25 {
		t.Errorf("cost must be kept when usage unknown: %v", a)
	}
	if root.Status.Code.String() != "Error" || root.Status.Description != "test result error" {
		t.Errorf("status = %+v", root.Status)
	}
}

func TestObserver_InvalidMessageID_NoSpan_NoPanic(t *testing.T) {
	o, exp := newTestObserver(t)
	o.TurnFinished(context.Background(), agenthub.Message{ID: "not-a-uuid"}, bridge.TurnResult{}, nil)
	if n := len(exp.GetSpans()); n != 0 {
		t.Errorf("spans = %d, want 0", n)
	}
}

func TestObserver_Disabled_IsNoop(t *testing.T) {
	t.Setenv(TelemetryURLEnv, "")
	o := NewFromEnv(testConfig())
	ctx := context.Background()
	if got := o.TurnStarted(ctx, agenthub.Message{ID: testMsgID}); got != ctx {
		t.Error("TurnStarted must return the same context")
	}
	o.TurnFinished(ctx, agenthub.Message{ID: testMsgID}, bridge.TurnResult{}, nil) // 何も起きない
	o.Shutdown()
	var nilObs *Observer
	nilObs.TurnFinished(ctx, agenthub.Message{ID: testMsgID}, bridge.TurnResult{}, nil)
	nilObs.Shutdown()
}

// engine の呼び出しが失敗したターン (err != nil) は、IsError が立っていなくても Error status になる。
func TestObserver_TurnError_IsErrorStatus(t *testing.T) {
	o, exp := newTestObserver(t)
	o.TurnFinished(context.Background(), agenthub.Message{ID: testMsgID}, bridge.TurnResult{}, errors.New("engine crashed"))
	root := exp.GetSpans()[0]
	if root.Status.Code.String() != "Error" || root.Status.Description != "test result error" {
		t.Errorf("status = %+v", root.Status)
	}
	exp.Reset()
	o.TurnFinished(context.Background(), agenthub.Message{ID: testMsgID}, bridge.TurnResult{}, nil)
	if got := exp.GetSpans()[0].Status.Code.String(); got != "Ok" {
		t.Errorf("status without error = %s", got)
	}
}
