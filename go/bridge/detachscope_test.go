package bridge

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestScopeLimits(t *testing.T) {
	dir := t.TempDir()
	write := func(name, v string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if got := scopeLimits(dir); got != nil {
		t.Errorf("no files: %v", got)
	}
	write("memory.max", "max\n")
	write("cpu.max", "max 100000\n")
	if got := scopeLimits(dir); got != nil {
		t.Errorf("unlimited: %v", got)
	}
	write("memory.max", "2147483648\n")
	write("cpu.max", "200000 100000\n")
	want := [][]string{{"MemoryMax", "t", "2147483648"}, {"CPUQuotaPerSecUSec", "t", "2000000"}}
	if got := scopeLimits(dir); !reflect.DeepEqual(got, want) {
		t.Errorf("got %v want %v", got, want)
	}
}

func TestReadCgroupPath(t *testing.T) {
	p := filepath.Join(t.TempDir(), "cgroup")
	_ = os.WriteFile(p, []byte("1:name=x:/a\n0::/system.slice/b.service\n"), 0o600)
	if got, err := readCgroupPath(p); err != nil || got != "/system.slice/b.service" {
		t.Errorf("got %q, %v", got, err)
	}
	_ = os.WriteFile(p, []byte("1:name=x:/a\n"), 0o600)
	if _, err := readCgroupPath(p); err == nil {
		t.Error("cgroup v1 should be an error")
	}
}

func TestDescribeDetachScope_StopCommand(t *testing.T) {
	for _, tc := range []struct{ env, want string }{
		{"", fmt.Sprintf("/run/user/%d", os.Getuid())},
		{"/custom/run", "/custom/run"},
	} {
		t.Setenv("XDG_RUNTIME_DIR", tc.env)
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintln(w, "ok")
		w.Close()
		got := DescribeDetachScope(r, "x1")
		r.Close()
		want := "unit: agent-hub-detach-x1.scope (stop with: XDG_RUNTIME_DIR=" + tc.want +
			" systemctl --user stop agent-hub-detach-x1.scope)\n"
		if got != want {
			t.Errorf("env %q: got %q want %q", tc.env, got, want)
		}
	}
}
