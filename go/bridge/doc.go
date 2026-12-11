// Package bridge は agent-hub の「橋」(エンジンを subprocess で回して hub の便を処理させる常駐物) に
// 共通する意味論を置く層。核の package agenthub の公開 API だけを使い、核はこの package を知らない。
//
// 安定性: v0 の間は API が変わりうる。利用者は SDK の版を tag で固定すること。
//
// 設計は kishibashi3/agent-hub-bridges#572 の「判断 2 > 前提」、作業は agent-hub-sdk#99 を参照。
package bridge
