// contextstage.go — 文脈の段を選ぶ env (issue #339、epic #338 段 1)
//
// 役を claude2 ⇄ codex2 で載せ替えても文脈の単位が同じになるよう、両 bridge で同じ env 名・
// 同じ値で段を選ぶ。
//
//	none  段 1: 継続しない (既定)。1 便ごとに `codex exec` で新しいセッションを始める
//	last  旧挙動 (deprecated): `codex exec resume --last` で全員の便を 1 本のセッションに積む。
//	      別の送り主・別の仕事の作業が混ざる。段階的 deprecation のため env で残し、
//	      起動時に warning を 1 行出す
//	thread 段 2 (issue #340): none と同じく 1 便ごとに新しいセッションを始め、同じ鎖 (caused_by) の
//	      前の便を hub の get_thread で引いて prompt に添える (threadctx.go)
//
// env を変えて再起動するだけで切り替わる (rebuild 不要)。知らない値は起動エラーにする。
// 黙って段 1 にすると、後続の段の値を指定したつもりで段 1 が動くサイレント縮退になるため。
package bridge

import (
	"fmt"
	"log/slog"
	"os"
)

// ContextStageEnv は文脈の段を選ぶ env 名 (bridge-claude2 と同じ)。
const ContextStageEnv = "AGENT_HUB_CONTEXT_STAGE"

// ContextStage は文脈の段。値は bridge-claude2 と揃える。
type ContextStage string

const (
	// ContextStageNone は段 1 (継続しない)。既定値。
	ContextStageNone ContextStage = "none"
	// ContextStageLast は旧挙動 (resume --last)。deprecated。
	ContextStageLast ContextStage = "last"
	// ContextStageThread は段 2 (同じ鎖の前の便を hub から引いて添える、issue #340、threadctx.go)。
	ContextStageThread ContextStage = "thread"
	// ContextStageRoot は段 3 (鎖の root ごとに engine セッションを resume する、issue #341)。
	ContextStageRoot ContextStage = "root"
)

// DefaultContextStage は env 未指定時の段。
const DefaultContextStage = ContextStageNone

// ResolveContextStage は AGENT_HUB_CONTEXT_STAGE env を解決する。未指定・空なら既定値。
func ResolveContextStage() (ContextStage, error) {
	v := os.Getenv(ContextStageEnv)
	if v == "" {
		return DefaultContextStage, nil
	}
	switch s := ContextStage(v); s {
	case ContextStageNone, ContextStageLast, ContextStageThread, ContextStageRoot:
		return s, nil
	default:
		return "", fmt.Errorf("%s %q: must be one of %q, %q, %q, %q", ContextStageEnv, v,
			ContextStageNone, ContextStageLast, ContextStageThread, ContextStageRoot)
	}
}

// LogContextStage は選ばれた段を起動ログに 1 行出す。last のときは deprecation warning を 1 行足す。
func LogContextStage(stage ContextStage, threadCfg ThreadContextConfig) {
	if stage == ContextStageLast {
		slog.Warn("context stage: "+string(ContextStageLast)+" (engine resume-last) is deprecated — "+
			"all senders share one engine session; unset "+ContextStageEnv+" or set it to "+
			string(ContextStageNone)+" (issue #339)",
			"env", ContextStageEnv)
	}
	slog.Info("context stage selected", "stage", string(stage), "env", ContextStageEnv)
	if stage == ContextStageThread || stage == ContextStageRoot {
		LogThreadContextConfig(threadCfg)
	}
}
