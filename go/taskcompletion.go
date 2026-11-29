package agenthub

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"
)

// uuidv4Pattern は UUID v4 形式 (8-4-4-4-12 の hex、version=4) にマッチする正規表現。
// RFC 4122: xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx
// y は [89ab] のいずれか (variant bits)。
var uuidv4Pattern = regexp.MustCompile(`(?i)^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

// completionMarkerPattern は出力内の完了マーカー "TASK_COMPLETION_UUID:" に続く UUID を抽出する正規表現。
// マーカーの後に空白を許容し、UUID を抽出する。
var completionMarkerPattern = regexp.MustCompile(`(?i)TASK_COMPLETION_UUID:\s*([0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12})`)

// GenerateTaskUUID は UUID v4 を生成して文字列として返す。
// UUID v4 は crypto/rand を使用してランダムに生成される。
// エラーが発生した場合は panic する (crypto/rand が失敗する状況は致命的なため)。
func GenerateTaskUUID() string {
	// 16 バイトのランダムデータを生成
	var uuid [16]byte
	if _, err := rand.Read(uuid[:]); err != nil {
		panic(fmt.Sprintf("failed to generate random UUID: %v", err))
	}

	// UUID v4 のバージョンとバリアントビットを設定
	// version 4: uuid[6] の上位 4 ビットを 0100 に設定
	uuid[6] = (uuid[6] & 0x0f) | 0x40
	// variant: uuid[8] の上位 2 ビットを 10 に設定
	uuid[8] = (uuid[8] & 0x3f) | 0x80

	// 8-4-4-4-12 形式の文字列に変換
	return fmt.Sprintf("%s-%s-%s-%s-%s",
		hex.EncodeToString(uuid[0:4]),
		hex.EncodeToString(uuid[4:6]),
		hex.EncodeToString(uuid[6:8]),
		hex.EncodeToString(uuid[8:10]),
		hex.EncodeToString(uuid[10:16]),
	)
}

// ValidateUUIDv4 は文字列が UUID v4 形式に合致するかを検証する。
// 形式: xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx (y は [89ab])
// 大文字・小文字を区別しない。
func ValidateUUIDv4(s string) bool {
	return uuidv4Pattern.MatchString(s)
}

// ExtractCompletionUUID は出力文字列から完了マーカー "TASK_COMPLETION_UUID:" に続く UUID を抽出する。
// マーカーが見つかり、有効な UUID v4 が抽出できた場合は (uuid, true) を返す。
// 見つからない場合や形式が不正な場合は ("", false) を返す。
//
// 複数のマーカーがある場合は最初に見つかったものを返す。
func ExtractCompletionUUID(output string) (string, bool) {
	matches := completionMarkerPattern.FindStringSubmatch(output)
	if len(matches) < 2 {
		return "", false
	}

	uuid := strings.ToLower(matches[1])
	if !ValidateUUIDv4(uuid) {
		return "", false
	}

	return uuid, true
}
