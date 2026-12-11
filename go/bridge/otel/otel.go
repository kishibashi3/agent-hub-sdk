// Package otel は go/bridge の TurnObserver の OpenTelemetry 実装 (別 module)。
//
// SDK の go module は他の module に依存しない (require 0 件) ので、otel への依存はこの module に閉じる。
// 依存の向きは「この module → SDK の go module」の一方向。
//
// 1 ターンが終わったとき (TurnFinished) に、便の ID (msg.ID) を親 span の ID に写した root span
// "<SpanName>" と、tool ごとの child span "tool.<name>" を出す。tool の span はターンが終わった後に
// 読んだ時刻を指定して出す (live には出さない)。AGENT_HUB_TELEMETRY_URL 未設定なら何も出さない (opt-in)。
//
// go/bridge は v0 の間は変わりうる。
package otel

import (
	"context"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"

	agenthub "github.com/kishibashi3/agent-hub-sdk/go"
	"github.com/kishibashi3/agent-hub-sdk/go/bridge"
)

// TelemetryURLEnv は OTLP の送り先を指す env の名前。未設定なら計測は無効 (opt-in)。
const TelemetryURLEnv = "AGENT_HUB_TELEMETRY_URL"

// ShutdownTimeout は Shutdown が flush を待つ上限。span は best-effort なので、送り先が応答しないときは
// 取りこぼしても停止を優先する (bridges#411)。
const ShutdownTimeout = 3 * time.Second

// Config は bridge ごとに変わる値。
type Config struct {
	// ServiceName は resource の service.name (例: "@bridge-claude2")。
	ServiceName string
	// TracerName は tracer の名前 (例: "bridge-codex2")。
	TracerName string
	// SpanName は root span の名前 (例: "bridge_codex2.send_message")。
	SpanName string
	// GenAISystem は gen_ai.system の値 (例: "openai"・"anthropic")。
	GenAISystem string
	// RequestModel は要求したモデル名。モデル名は TurnResult.Model (実応答モデル) を最優先し、
	// それが空なら RequestModel、それも空なら DefaultModel を使う。
	RequestModel string
	// DefaultModel はどちらも空のときのモデル名 (例: "codex-default")。
	DefaultModel string
	// ErrorStatus は IsError のターンの span status の説明 (例: "codex result error")。
	ErrorStatus string
}

// Observer は bridge.TurnObserver を満たす。無効 (送り先未設定) のときは何もしない。
type Observer struct {
	cfg    Config
	tracer trace.Tracer
	tp     *sdktrace.TracerProvider
}

var _ bridge.TurnObserver = (*Observer)(nil)

// NewFromEnv は AGENT_HUB_TELEMETRY_URL を見て Observer を作る。未設定・作れなかったときは
// 無効の Observer (何もしない) を返す。返した Observer は呼び出し側が Shutdown する。
func NewFromEnv(cfg Config) *Observer {
	url := os.Getenv(TelemetryURLEnv)
	if url == "" {
		slog.Debug("[telemetry] " + TelemetryURLEnv + " not set — OTLP disabled (opt-in)")
		return &Observer{cfg: cfg}
	}
	endpoint := strings.TrimRight(url, "/")
	exp, err := otlptracehttp.New(context.Background(),
		otlptracehttp.WithEndpointURL(endpoint+"/v1/traces"),
	)
	if err != nil {
		slog.Warn("[telemetry] failed to create OTLP exporter — telemetry disabled", "err", err)
		return &Observer{cfg: cfg}
	}
	res, err := resource.New(context.Background(),
		resource.WithAttributes(semconv.ServiceName(cfg.ServiceName)),
	)
	if err != nil {
		res = resource.Default()
	}
	tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exp), sdktrace.WithResource(res))
	slog.Info("[telemetry] OTLP span emit enabled", "endpoint", endpoint, "service", cfg.ServiceName)
	return NewWithTracerProvider(tp, cfg)
}

// NewWithTracerProvider は tp の tracer で span を出す Observer を作る (テスト・独自の exporter 用)。
// Shutdown で tp を止める。
func NewWithTracerProvider(tp *sdktrace.TracerProvider, cfg Config) *Observer {
	return &Observer{cfg: cfg, tp: tp, tracer: tp.Tracer(cfg.TracerName)}
}

// Shutdown は TracerProvider を止め、バッファ内の span を ShutdownTimeout まで flush する。
func (o *Observer) Shutdown() {
	if o == nil || o.tp == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), ShutdownTimeout)
	defer cancel()
	if err := o.tp.Shutdown(ctx); err != nil {
		slog.Warn("[telemetry] TracerProvider shutdown error", "err", err)
	}
}

// TurnStarted は何もしない (span はターンが終わってから出す)。
func (o *Observer) TurnStarted(ctx context.Context, _ agenthub.Message) context.Context {
	return ctx
}

// TurnFinished は root span と tool の child span を出す。失敗しても bridge は止めない。
//
// tool span の `tool.args.*` には r.ToolUses[].Args をそのまま出す。呼び出し側 (bridge) が、
// 本文・token などの秘匿値を除いた (sanitize 済みの) 値だけを渡すこと。この package は加工しない。
func (o *Observer) TurnFinished(_ context.Context, msg agenthub.Message, r bridge.TurnResult, turnErr error) {
	if o == nil || o.tracer == nil {
		return
	}
	defer func() {
		if rec := recover(); rec != nil {
			slog.Warn("[telemetry] emit span panic (non-fatal)", "recover", rec)
		}
	}()
	traceID, err := uuidToTraceID(msg.ID)
	if err != nil {
		slog.Warn("[telemetry] invalid message ID for traceID", "err", err)
		return
	}
	parentSpanID, err := uuidToSpanID(msg.ID)
	if err != nil {
		slog.Warn("[telemetry] invalid message ID for spanID", "err", err)
		return
	}
	// 便の ID を phantom parent にして、caused_by の鎖を親子関係として見せる。
	parentCtx := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     parentSpanID,
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	})
	ctx := trace.ContextWithRemoteSpanContext(context.Background(), parentCtx)

	model := firstNonEmpty(r.Model, o.cfg.RequestModel, o.cfg.DefaultModel)
	rootCtx, span := o.tracer.Start(ctx, o.cfg.SpanName)
	defer span.End()

	attrs := []attribute.KeyValue{
		attribute.String("message.id", msg.ID),
		attribute.String("gen_ai.system", o.cfg.GenAISystem),
		attribute.String("gen_ai.request.model", model),
	}
	if r.UsageKnown {
		attrs = append(attrs,
			attribute.Int("gen_ai.usage.input_tokens", r.InputTokens),
			attribute.Int("gen_ai.usage.output_tokens", r.OutputTokens),
			attribute.Int("gen_ai.usage.cache_read.input_tokens", r.CacheReadInputTokens),
		)
	}
	if r.Model != "" {
		attrs = append(attrs, attribute.String("gen_ai.response.model", r.Model))
	}
	// cost は UsageKnown と独立 (token 数が無くても cost だけ分かるターンがある)。
	if r.TotalCostUSD != nil {
		attrs = append(attrs, attribute.Float64("gen_ai.usage.cost_usd", *r.TotalCostUSD))
	}
	span.SetAttributes(attrs...)
	// engine の呼び出し自体が失敗したターン (turnErr != nil) も、r.IsError と同じく Error にする。
	if r.IsError || turnErr != nil {
		span.SetStatus(codes.Error, o.cfg.ErrorStatus)
	} else {
		span.SetStatus(codes.Ok, "")
	}
	o.emitToolSpans(rootCtx, msg.ID, r.ToolUses)

	slog.Debug("[telemetry] span emitted",
		"caused_by", msg.ID, "model", model, "usage_known", r.UsageKnown,
		"input_tokens", r.InputTokens, "output_tokens", r.OutputTokens,
		"cache_read_tokens", r.CacheReadInputTokens, "tools", len(r.ToolUses), "is_error", r.IsError)
}

func (o *Observer) emitToolSpans(ctx context.Context, msgID string, tools []bridge.ToolUse) {
	for _, tu := range tools {
		_, child := o.tracer.Start(ctx, "tool."+tu.Name, trace.WithTimestamp(tu.Start))
		attrs := []attribute.KeyValue{
			attribute.String("message.id", msgID),
			attribute.String("tool.name", tu.Name),
			attribute.Int64("duration_ms", max(0, tu.End.Sub(tu.Start).Milliseconds())),
		}
		for k, v := range tu.Args {
			attrs = append(attrs, attribute.String("tool.args."+k, v))
		}
		child.SetAttributes(attrs...)
		if tu.IsError {
			child.SetStatus(codes.Error, "tool result error")
		} else {
			child.SetStatus(codes.Ok, "")
		}
		child.End(trace.WithTimestamp(tu.End))
	}
}

func firstNonEmpty(ss ...string) string {
	for _, s := range ss {
		if s != "" {
			return s
		}
	}
	return ""
}

func uuidToTraceID(uuidStr string) (trace.TraceID, error) {
	h := strings.ReplaceAll(uuidStr, "-", "")
	if len(h) != 32 {
		return trace.TraceID{}, fmt.Errorf("invalid UUID hex length (%d): %q", len(h), uuidStr)
	}
	b, err := hex.DecodeString(h)
	if err != nil {
		return trace.TraceID{}, fmt.Errorf("UUID hex decode: %w", err)
	}
	var id trace.TraceID
	copy(id[:], b)
	return id, nil
}

func uuidToSpanID(uuidStr string) (trace.SpanID, error) {
	h := strings.ReplaceAll(uuidStr, "-", "")
	if len(h) != 32 {
		return trace.SpanID{}, fmt.Errorf("invalid UUID hex length (%d): %q", len(h), uuidStr)
	}
	b, err := hex.DecodeString(h[:16])
	if err != nil {
		return trace.SpanID{}, fmt.Errorf("UUID spanID hex decode: %w", err)
	}
	var id trace.SpanID
	copy(id[:], b)
	return id, nil
}
