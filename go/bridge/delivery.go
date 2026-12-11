// delivery.go — 便の受け取り方 (push / pull) の選択 (codex2 issue #562 の移設)
//
// push (既定): bridge が便を取り、claim (既読) して、本文を prompt に埋めてエンジンに渡す。
// pull: bridge は起こすだけ。便の本文は載せず、席 (内側のエンジン) が get_messages で引く。
// 起こす文面 (wake prompt) は橋ごとに差し替える (ecosystem の規約を橋の利用者に強いない)。
package bridge

import (
	"fmt"
	"os"
)

// DeliveryMode は便の受け取り方。
type DeliveryMode string

const (
	DeliveryPush DeliveryMode = "push"
	DeliveryPull DeliveryMode = "pull"
)

// DeliveryEnv は --delivery を指定しなかったときに見る env。
const DeliveryEnv = "AGENT_HUB_DELIVERY"

// ResolveDelivery は --delivery を解決する。
// 優先順位: フラグ (指定したとき) > AGENT_HUB_DELIVERY env > defaultMode。
// 知らない値はエラー (黙って既定にしない)。
func ResolveDelivery(flagSet bool, flagVal string, defaultMode DeliveryMode) (DeliveryMode, error) {
	raw := flagVal
	src := "-delivery"
	if !flagSet {
		raw = os.Getenv(DeliveryEnv)
		src = DeliveryEnv
		if raw == "" {
			return defaultMode, nil
		}
	}
	switch DeliveryMode(raw) {
	case DeliveryPush, DeliveryPull:
		return DeliveryMode(raw), nil
	}
	return "", fmt.Errorf("%s %q: must be push or pull", src, raw)
}
