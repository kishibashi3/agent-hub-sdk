package bridge

// detach の spool の走査・印・見届け役の生死判定のテスト (bridges#397・#422・#466・#475)。
// codex2 の detach_notice_test.go のうち、便の文面に依存しない部分を移したもの。

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// detachAndWait は detach で command を流し、便が出せる状態になるまで待って返す。
func detachAndWait(t *testing.T, dir string, args ...string) DetachNotice {
	t.Helper()
	var out, errOut strings.Builder
	if code := runDetach(args, &out, &errOut, DetachOptions{}); code != 0 {
		t.Fatalf("runDetach code=%d stderr=%s", code, errOut.String())
	}
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if ns := PendingDetachNotices(dir, time.Now()); len(ns) > 0 {
			if len(ns) != 1 {
				t.Fatalf("pending = %d, want 1", len(ns))
			}
			return ns[0]
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("detached command did not finish in time")
	return DetachNotice{}
}

// 走行中は便を出さず、終わったら出す。印を付けたら二度と出さない。
func TestPendingDetachNotices_RunningThenNotified(t *testing.T) {
	dir := setDetachEnv(t)
	gate := filepath.Join(t.TempDir(), "gate")
	var out, errOut strings.Builder
	if code := runDetach([]string{"--", fmt.Sprintf("while [ ! -e '%s' ]; do sleep 0.05; done", gate)}, &out, &errOut, DetachOptions{}); code != 0 {
		t.Fatalf("runDetach: %s", errOut.String())
	}
	time.Sleep(300 * time.Millisecond)
	if ns := PendingDetachNotices(dir, time.Now()); len(ns) != 0 {
		t.Fatalf("running job must not be pending, got %+v", ns)
	}
	if err := os.WriteFile(gate, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	var n DetachNotice
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if ns := PendingDetachNotices(dir, time.Now()); len(ns) == 1 {
			n = ns[0]
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if n.Result == nil {
		t.Fatal("finished job must be pending")
	}
	if err := MarkDetachNotified(dir, n.Record.ID); err != nil {
		t.Fatal(err)
	}
	if ns := PendingDetachNotices(dir, time.Now()); len(ns) != 0 {
		t.Fatalf("notified job must not be pending again, got %d", len(ns))
	}
}

// 見届け役が終了の記録を書かずに消えたら「消えた」として便を出す。
func TestPendingDetachNotices_LostSupervisor(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	dead := 1 << 30 // pid_max (最大 4194304) を超える = 存在しない pid
	recs := []DetachRecord{
		{ID: "a-dead", Argv: []string{"x"}, Session: "@s", StartedAt: now.UTC().Format(time.RFC3339Nano), SupervisorPID: dead},
		{ID: "b-nopid-old", Argv: []string{"x"}, Session: "@s", StartedAt: now.Add(-time.Hour).UTC().Format(time.RFC3339Nano)},
		{ID: "c-nopid-new", Argv: []string{"x"}, Session: "@s", StartedAt: now.UTC().Format(time.RFC3339Nano)},
		{ID: "d-alive", Argv: []string{"x"}, Session: "@s", StartedAt: now.UTC().Format(time.RFC3339Nano), SupervisorPID: os.Getpid()},
	}
	st, ok := readStartTime(os.Getpid())
	if !ok {
		t.Fatal("readStartTime(self) failed")
	}
	recs[3].SupervisorStart = st
	recs = append(recs, DetachRecord{ID: "e-reused", Argv: []string{"x"}, Session: "@s",
		StartedAt: now.UTC().Format(time.RFC3339Nano), SupervisorPID: os.Getpid(), SupervisorStart: st + 1})
	for _, r := range recs {
		if err := writeJSONFile(filepath.Join(dir, r.ID+".json"), r); err != nil {
			t.Fatal(err)
		}
	}
	ns := PendingDetachNotices(dir, now)
	var got []string
	for _, n := range ns {
		if n.Result != nil || n.Lost == "" {
			t.Errorf("%s: want lost, got %+v", n.Record.ID, n)
		}
		got = append(got, n.Record.ID)
	}
	if strings.Join(got, ",") != "a-dead,b-nopid-old,e-reused" {
		t.Errorf("lost = %v", got)
	}
	if body := DetachNoticeBody(ns[0], now, dir); !strings.Contains(body, "result: LOST") {
		t.Errorf("body:\n%s", body)
	}
}

// 便は処理を流したときの依頼主に宛てて codex を起こし、prompt に結果と元の依頼を載せる。

// 印は排他作成。既に印があれば (別の bridge が先に取った) ErrExist になり、便を出さない。
func TestMarkDetachNotified_Exclusive(t *testing.T) {
	dir := setDetachEnv(t)
	n := detachAndWait(t, dir, "--", "true")
	if err := MarkDetachNotified(dir, n.Record.ID); err != nil {
		t.Fatal(err)
	}
	if err := MarkDetachNotified(dir, n.Record.ID); !errors.Is(err, os.ErrExist) {
		t.Errorf("second mark err = %v, want ErrExist", err)
	}
}

// 開始時刻を取れなかった record でも、pid が見届け役以外に再利用されていれば「消えた」。
func TestSupervisorLost_StartZeroPidReused(t *testing.T) {
	rec := DetachRecord{ID: "x", SupervisorPID: os.Getpid(), StartedAt: time.Now().UTC().Format(time.RFC3339Nano)}
	if lost := supervisorLost(rec, time.Now()); lost == "" {
		t.Error("pid reused by a non-supervisor process: want lost")
	}
}

// 開始時刻が 0 でも、本物の見届け役が走っていれば走行中のまま。
func TestSupervisorLost_StartZeroRealSupervisorRunning(t *testing.T) {
	dir := setDetachEnv(t)
	gate := filepath.Join(t.TempDir(), "gate")
	rec := startDetach(t, dir, "--", "while [ ! -e '"+gate+"' ]; do sleep 0.05; done")

	// 見届け役の exec が完了していることを待つ (kill(pid, 0) では exec 前の子プロセスでも成功するため不十分)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if isDetachSupervisor(rec.SupervisorPID, rec.ID) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !isDetachSupervisor(rec.SupervisorPID, rec.ID) {
		t.Fatalf("supervisor did not start")
	}

	rec.SupervisorStart = 0
	if lost := supervisorLost(rec, time.Now()); lost != "" {
		t.Errorf("real supervisor running: want running, got %q", lost)
	}

	// 見届け役を終了させる
	_ = os.WriteFile(gate, nil, 0o600)

	// 見届け役が終わるのを待つ
	waitDone(t, dir, rec)
}

// #475: 期限切れ後でも必ず 1 回は cmdline を読み直す。
func TestSupervisorLost_ExpiredDeadlineStillReadsCmdline(t *testing.T) {
	rec := DetachRecord{
		ID:              "test-id",
		SupervisorPID:   os.Getpid(), // test process 自身の pid（readStartTime が成功する）
		SupervisorStart: 0,           // StartZero の枝をテスト
		StartedAt:       time.Now().UTC().Format(time.RFC3339Nano),
	}

	// mock: 1 回目は false（見届け役ではない）、2 回目以降は true（見届け役）を返す
	calls := 0
	mockIsDetachSupervisor := func(pid int, id string) bool {
		calls++
		// 1 回目の呼び出し時に時間を進める（期限切れをシミュレート）
		if calls == 1 {
			time.Sleep(110 * time.Millisecond)
			return false
		}
		return true
	}

	// mock を差し替え
	orig := isDetachSupervisorFunc
	isDetachSupervisorFunc = mockIsDetachSupervisor
	t.Cleanup(func() { isDetachSupervisorFunc = orig })

	// 期限切れ後でも 2 回目の呼び出しで正しく判定される
	lost := supervisorLost(rec, time.Now())
	if lost != "" {
		t.Errorf("期限切れ後でも見届け役が走っていれば running: got %q", lost)
	}
	if calls != 2 {
		t.Errorf("isDetachSupervisor 呼び出し回数 = %d, want 2", calls)
	}
}

// #475: ずっと外れる場合は「消えた」を返す（無限に待たない）。
func TestSupervisorLost_AlwaysFalseReturnsLost(t *testing.T) {
	rec := DetachRecord{
		ID:              "test-id",
		SupervisorPID:   os.Getpid(),
		SupervisorStart: 0,
		StartedAt:       time.Now().UTC().Format(time.RFC3339Nano),
	}

	// mock: 常に false を返す
	mockIsDetachSupervisor := func(pid int, id string) bool {
		return false
	}

	orig := isDetachSupervisorFunc
	isDetachSupervisorFunc = mockIsDetachSupervisor
	t.Cleanup(func() { isDetachSupervisorFunc = orig })

	start := time.Now()
	lost := supervisorLost(rec, time.Now())
	elapsed := time.Since(start)

	// 無限に待たず、上限で打ち切る
	if lost == "" {
		t.Error("ずっと外れる場合は lost を返す")
	}
	// 上限 100ms + 許容誤差
	if elapsed > 150*time.Millisecond {
		t.Errorf("待ち時間 = %v, want ≤150ms", elapsed)
	}
}
