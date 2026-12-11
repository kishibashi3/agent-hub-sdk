// claim.go — pull で便を起こす前の claim (codex2 #562 / review #567 Critical 1 の移設)
//
// pull では席が get_messages で未読をまとめて引き、古い便は対応せず既読にしてよい。
// bridge は 1 回の get_messages の一覧を順に起こすので、席が先に既読にした便を
// そのまま起こすと、捨てた便が「必ず対応」で戻ってきて二重に処理される。
// そこで起こす前に mark_as_read の newly_marked を見て、false (自分より先に誰かが既読にした) なら起こさない。
//
// 取りこぼし側に倒さない: newly_marked を返さない古い hub、mark_as_read のエラー
// (応答だけ失われた場合を含む) は従来どおり起こす。
package bridge

import (
	"context"
	"log/slog"

	agenthub "github.com/kishibashi3/agent-hub-sdk/go"
)

// MarkReader は ClaimForWake が使う mark_as_read の口 (*agenthub.Client が満たす)。
type MarkReader interface {
	MarkAsRead(ctx context.Context, msgID string) error
	MarkAsReadResult(ctx context.Context, msgID string) (agenthub.MarkResult, error)
}

// ClaimForWake は msg を既読にし、起こしてよいかを返す。pull=false (push) では従来どおり既読にして常に true。
func ClaimForWake(ctx context.Context, client MarkReader, pull bool, msg agenthub.Message, logPrefix string) bool {
	if !pull {
		if err := client.MarkAsRead(ctx, msg.ID); err != nil {
			slog.Warn(logPrefix+": pre-process mark_as_read failed; cursor will guard on retry",
				"msg_id", msg.ID, "err", err)
		}
		return true
	}
	res, err := client.MarkAsReadResult(ctx, msg.ID)
	if err != nil {
		slog.Warn(logPrefix+": pull claim (mark_as_read) failed; claim owner unknown, waking anyway",
			"msg_id", msg.ID, "err", err)
		return true
	}
	if res.NewlyMarked != nil && !*res.NewlyMarked {
		slog.Info(logPrefix+": skipping message already marked as read (taken by the seat or another reader)",
			"msg_id", msg.ID, "from", msg.Sender)
		return false
	}
	return true
}
