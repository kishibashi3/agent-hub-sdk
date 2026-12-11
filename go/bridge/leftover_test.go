package bridge

import (
	"bytes"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func startMarked(t *testing.T, runID, script string) int {
	t.Helper()
	cmd := exec.Command("sh", "-c", script)
	cmd.Env = EnvWithout(os.Environ(), EngineRunEnv)
	if runID != "" {
		cmd.Env = append(cmd.Env, EngineRunEnvEntry(runID))
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { _ = cmd.Wait() }()
	pid := cmd.Process.Pid
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
	return pid
}

func leftoverPIDs(procs []leftoverProc) map[int]bool {
	m := map[int]bool{}
	for _, p := range procs {
		m[p.PID] = true
	}
	return m
}

func alive(pid int) bool {
	return syscall.Kill(pid, 0) == nil && !isZombie(pid)
}

func TestFindLeftovers_OnlyThisRunsMark(t *testing.T) {
	run := NewEngineRunID("me")
	other := NewEngineRunID("me")                            // 同じ bridge の別の便
	otherBridge := fmt.Sprintf("me-%d-zzz-1", os.Getpid()+1) // 別の bridge
	mine := startMarked(t, run, "exec sleep 30")
	pOther := startMarked(t, other, "exec sleep 30")
	pOtherBridge := startMarked(t, otherBridge, "exec sleep 30")
	pPrefix := startMarked(t, run+"0", "exec sleep 30") // 連番 1 と 10 のような前方一致
	pNone := startMarked(t, "", "exec sleep 30")

	got := leftoverPIDs(findLeftovers(run))
	if !got[mine] {
		t.Errorf("own-run process %d not found: %v", mine, got)
	}
	for name, pid := range map[string]int{"other run": pOther, "other bridge": pOtherBridge, "prefix": pPrefix, "unmarked": pNone} {
		if got[pid] {
			t.Errorf("%s process %d must not be a target", name, pid)
		}
	}
	if len(got) != 1 {
		t.Errorf("targets = %v, want only %d", got, mine)
	}
}

func TestNewEngineRunID_Unique(t *testing.T) {
	a, b := NewEngineRunID("p"), NewEngineRunID("p")
	if a == b {
		t.Fatalf("run IDs must differ: %q", a)
	}
	if !strings.HasPrefix(a, "p-"+strconv.Itoa(os.Getpid())+"-") {
		t.Errorf("run ID %q should carry participant and bridge pid", a)
	}
}

func TestReapLeftovers_LogOnly_DoesNotStop(t *testing.T) {
	logs := captureLeftoverLogs(t)
	run := NewEngineRunID("me")
	pid := startMarked(t, run, "exec sleep 30")

	ReapLeftovers(run, false)

	if !alive(pid) {
		t.Fatalf("process %d was stopped with --reap-leftovers off", pid)
	}
	out := logs.String()
	if !strings.Contains(out, "not stopped") || !strings.Contains(out, strconv.Itoa(pid)+"(sleep)") {
		t.Errorf("log should name the leftover: %s", out)
	}
}

func TestReapLeftovers_Kill_StopsAndEscalates(t *testing.T) {
	orig := reapLeftoverGrace
	reapLeftoverGrace = 300 * time.Millisecond
	t.Cleanup(func() { reapLeftoverGrace = orig })
	logs := captureLeftoverLogs(t)
	run := NewEngineRunID("me")
	polite := startMarked(t, run, "exec sleep 30")
	stubborn := startMarked(t, run, "trap '' TERM; while :; do sleep 0.05; done")
	other := startMarked(t, NewEngineRunID("me"), "exec sleep 30")

	ReapLeftovers(run, true)

	waitLeftoverGone(t, polite, 2*time.Second)
	waitLeftoverGone(t, stubborn, 2*time.Second)
	if !alive(other) {
		t.Errorf("other run's process %d was stopped", other)
	}
	out := logs.String()
	if !strings.Contains(out, "stopped processes") || !strings.Contains(out, "sigkilled="+strconv.Itoa(stubborn)) {
		t.Errorf("log should list stopped and SIGKILLed processes: %s", out)
	}
}

// ── テスト用の helper (bridge-claude2 では他のテストのものを使う) ───────── //

type leftoverLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *leftoverLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *leftoverLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func captureLeftoverLogs(t *testing.T) *leftoverLogBuffer {
	t.Helper()
	var buf leftoverLogBuffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &buf
}

func waitLeftoverPID(t *testing.T, path string) int {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if data, err := os.ReadFile(path); err == nil {
			if pid, err := strconv.Atoi(strings.TrimSpace(string(data))); err == nil {
				return pid
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("child pid not written to %s", path)
	return 0
}

func waitLeftoverGone(t *testing.T, pid int, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if !alive(pid) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	_ = syscall.Kill(pid, syscall.SIGKILL)
	t.Fatalf("process %d still alive", pid)
}

func requireLeftoverSetsid(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("setsid"); err != nil {
		t.Skip("setsid not available")
	}
}

// ── runner の経路 ─────────────────────────────────────────────────────── //

func TestCollectLeftovers_ChildMidExec(t *testing.T) {
	for _, tc := range []struct {
		name  string
		first func(full []byte) []byte
	}{
		{"empty", func([]byte) []byte { return nil }},
		{"truncated", func(full []byte) []byte {
			if i := bytes.LastIndex(full, []byte(EngineRunEnv)); i >= 0 {
				return full[:i]
			}
			return full // 印の無い読みは、そのままで印が見えない
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := NewEngineRunID("midexec")
			pid := startMarked(t, run, "exec sleep 30")
			reads := 0 // findLeftovers は同期的に読むので lock は要らない
			orig := readProcEnviron
			t.Cleanup(func() { readProcEnviron = orig })
			readProcEnviron = func(p int) ([]byte, error) {
				b, err := orig(p)
				if p != pid || err != nil {
					return b, err
				}
				if reads++; reads == 1 {
					return tc.first(b), nil
				}
				return b, nil
			}
			waitExecMarked(t, pid, "sleep", run)

			if got := leftoverPIDs(findLeftovers(run)); got[pid] {
				t.Fatalf("setup: the first scan should miss %d", pid)
			}
			reads = 0
			if got := leftoverPIDs(collectLeftovers(run)); !got[pid] || len(got) != 1 {
				t.Fatalf("collectLeftovers = %v, want only %d", got, pid)
			}
		})
	}
}

func waitExecMarked(t *testing.T, pid int, comm, run string) {
	t.Helper()
	want := []byte(EngineRunEnvEntry(run))
	dir := filepath.Join("/proc", strconv.Itoa(pid))
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if c, err := os.ReadFile(filepath.Join(dir, "comm")); err == nil && strings.TrimSpace(string(c)) == comm {
			if b, err := os.ReadFile(filepath.Join(dir, "environ")); err == nil && hasEnvEntry(b, want) {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("exec of %d to %s with mark not visible", pid, comm)
}
