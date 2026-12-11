package bridge

import "unicode/utf8"

// Truncate は s を n バイト以内に切り、切ったときは末尾に "..." を付ける。
// UTF-8 の文字境界まで戻して切るので、多バイト文字の途中では切らない。
func Truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && n < len(s) && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + "..."
}
