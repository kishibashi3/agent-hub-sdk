// detach.go — ターンを越えて走らせる処理を切り離し、終わったら記録を残す (bridges#397・#395)
//
// 橋の層 (go/bridge) の detach の前半: `detach` / `detach-run` サブコマンドと、記録の置き場 (spool)
// の読み書き。engine を終わらせても残したい処理を、見届け役 (`detach-run`) を setsid で起動して
// 切り離し、終わったら終了の記録を残す。便を作って engine を起こす側 (配送) は含めない。
//
// spool のファイル (id ごと):
//
//	<id>.json      開始の記録 (DetachRecord)。detach が書く
//	<id>.log       処理の stdout / stderr (見届け役自身のエラーもここ)
//	<id>.done.json 終了の記録 (DetachResult)。見届け役が書く
//	<id>.notified  便を出した印 (空ファイル)。排他作成 (O_EXCL) で付けるので、respawn で
//	               新旧の bridge が重なっても便を出すのは片方だけ
//
// go/bridge は v0 の間は変わりうる。
package bridge

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// DetachOptions は bridge ごとに変わる値。
type DetachOptions struct {
	// EngineName は usage のエラー文に出す bridge の名前 (例: "bridge-codex2")。空なら "bridge"。
	EngineName string
}

func (o DetachOptions) engineName() string {
	if o.EngineName == "" {
		return "bridge"
	}
	return o.EngineName
}

// codex に渡す env の名前 (bridge-claude2 と同じ名前、issue #397)。
const (
	DetachBinEnv      = "AGENT_HUB_BRIDGE_BIN"
	DetachDirEnv      = "AGENT_HUB_DETACH_DIR"
	DetachSessionEnv  = "AGENT_HUB_DETACH_SESSION"
	DetachCausedByEnv = "AGENT_HUB_DETACH_CAUSED_BY"
)

// detachStartGrace は開始の記録に見届け役の pid がまだ無いときに、待ってやる時間。
// これを過ぎても pid が無ければ、detach が見届け役を起動する前に死んだとみなす。
var detachStartGrace = 30 * time.Second

// DetachLogTailBytes は便に載せる出力の末尾の上限。
const DetachLogTailBytes = 2000

// DetachRecord は開始の記録。
type DetachRecord struct {
	ID              string   `json:"id"`
	Name            string   `json:"name,omitempty"`
	Argv            []string `json:"argv"`
	Cwd             string   `json:"cwd"`
	Session         string   `json:"session"`
	CausedBy        string   `json:"caused_by,omitempty"`
	StartedAt       string   `json:"started_at"`
	LogPath         string   `json:"log_path"`
	SupervisorPID   int      `json:"supervisor_pid,omitempty"`
	SupervisorStart uint64   `json:"supervisor_start,omitempty"` // /proc/<pid>/stat の starttime (pid 再利用の判定用)
}

// DetachResult は終了の記録。
type DetachResult struct {
	ExitCode int    `json:"exit_code"`        // シグナルで終わったときは -1
	Signal   string `json:"signal,omitempty"` // シグナルで終わったときのシグナル名
	Error    string `json:"error,omitempty"`  // 起動できなかったとき等
	EndedAt  string `json:"ended_at"`
}

// ──────────────────────────────────────────────────────────────────────── //
// サブコマンド (codex のツールから呼ばれる側)                               //
// ──────────────────────────────────────────────────────────────────────── //

// RunSubcommand は os.Args[1] がサブコマンドならそれを実行して終了コードを返す。
// サブコマンドでなければ ok=false。
func RunSubcommand(args []string, opts DetachOptions) (code int, ok bool) {
	if len(args) < 1 {
		return 0, false
	}
	switch args[0] {
	case "detach":
		return runDetach(args[1:], os.Stdout, os.Stderr, opts), true
	case "detach-run":
		return runDetachSupervisor(args[1:]), true
	}
	return 0, false
}

const detachUsage = `usage: "$AGENT_HUB_BRIDGE_BIN" detach [-name <label>] -- <command>

ターンが終わった後も走らせたい処理を切り離して起動し、すぐ戻ります。
処理が終わると (終了コードによらず) 終了コード・経過時間・出力の末尾を載せた便が
この依頼主に届きます (issue #397)。
<command> が 1 つの文字列なら bash -c で実行し、2 つ以上なら argv としてそのまま実行します。
`

// runDetach は `detach` サブコマンド。見届け役を setsid で起動し、id と出力先を表示して戻る。
func runDetach(args []string, stdout, stderr io.Writer, opts DetachOptions) int {
	fs := flag.NewFlagSet("detach", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { fmt.Fprint(stderr, detachUsage) }
	name := fs.String("name", "", "label shown in the notice (optional)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	argv := fs.Args()
	if len(argv) == 0 || (len(argv) == 1 && strings.TrimSpace(argv[0]) == "") {
		fs.Usage()
		return 2
	}
	dir := os.Getenv(DetachDirEnv)
	if dir == "" {
		fmt.Fprintf(stderr, "detach: %s is not set (run this from a %s session)\n", DetachDirEnv, opts.engineName())
		return 2
	}
	session := os.Getenv(DetachSessionEnv)
	if session == "" {
		fmt.Fprintf(stderr, "detach: %s is not set (run this while handling a message)\n", DetachSessionEnv)
		return 2
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		fmt.Fprintf(stderr, "detach: create spool dir: %v\n", err)
		return 1
	}
	cwd, _ := os.Getwd()
	// #549: 記録の読み書きは dir のロックの下で行う。重複の判定と記録の作成の間に、
	// 同じ処理を起動する別の detach が割り込んで、同じ処理が重ねて走るのを防ぐ。
	unlock, err := lockDetachDir(dir)
	if err != nil {
		fmt.Fprintf(stderr, "detach: lock spool dir: %v\n", err)
		return 1
	}
	defer unlock()
	// #549: 同じ依頼主・同じ cwd・同じコマンドの処理が走行中なら、新しく起動せず、それに合流する
	// (結果の便は今回の依頼に宛て直す)。拒否 (非 0) にはしない: 席が失敗と取って別の形で再起動するのを避ける。
	if dup := findRunningDuplicate(dir, session, cwd, argv, time.Now()); dup != nil {
		if cb := os.Getenv(DetachCausedByEnv); cb != "" && dup.CausedBy != cb {
			dup.CausedBy = cb
			if err := writeJSONFile(filepath.Join(dir, dup.ID+".json"), dup); err != nil {
				fmt.Fprintf(stderr, "detach: re-point existing record: %v\n", err)
			}
		}
		fmt.Fprintf(stdout, "detached: id=%s pid=%d (already running — the same command in the same cwd; not started again)\noutput: %s\n"+
			"When it ends (any exit code), a notice with the exit code and the tail of the output "+
			"will arrive in this session. Do not wait for it in this turn.\n",
			dup.ID, dup.SupervisorPID, dup.LogPath)
		return 0
	}
	id := newDetachID(time.Now())
	rec := DetachRecord{
		ID:        id,
		Name:      *name,
		Argv:      argv,
		Cwd:       cwd,
		Session:   session,
		CausedBy:  os.Getenv(DetachCausedByEnv),
		StartedAt: time.Now().UTC().Format(time.RFC3339Nano),
		LogPath:   filepath.Join(dir, id+".log"),
	}
	if err := writeJSONFile(filepath.Join(dir, id+".json"), rec); err != nil {
		fmt.Fprintf(stderr, "detach: write record: %v\n", err)
		return 1
	}

	exe, err := os.Executable()
	if err != nil {
		fmt.Fprintf(stderr, "detach: resolve own executable: %v\n", err)
		return 1
	}
	logFile, err := os.OpenFile(rec.LogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		fmt.Fprintf(stderr, "detach: open log: %v\n", err)
		return 1
	}
	defer logFile.Close()
	sup := exec.Command(exe, "detach-run", filepath.Join(dir, id+".json"))
	sup.Dir = cwd
	sup.Stdin = nil // /dev/null
	sup.Stdout = logFile
	sup.Stderr = logFile
	// 別セッションにして codex のプロセスグループ・ツールのシェルの片付けから外す。
	sup.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	// issue #377: 便ごとの印を外す。ターンを越える処理の正規の経路なので、便の終わりに止めさせない。
	sup.Env = EnvWithout(os.Environ(), EngineRunEnv)
	// issue #502: 見届け役が別の unit に移った結果を受け取る pipe。
	readyR, readyW, err := os.Pipe()
	if err != nil {
		fmt.Fprintf(stderr, "detach: create pipe: %v\n", err)
		return 1
	}
	defer readyR.Close()
	sup.ExtraFiles = []*os.File{readyW} // 子では fd 3
	sup.Env = append(EnvWithout(sup.Env, DetachReadyFDEnv), DetachReadyFDEnv+"=3")
	err = sup.Start()
	readyW.Close()
	if err != nil {
		fmt.Fprintf(stderr, "detach: start supervisor: %v\n", err)
		// 記録は残っている。pid が無いまま detachStartGrace を過ぎると、bridge が「起動できなかった」として便を出す。
		return 1
	}
	rec.SupervisorPID = sup.Process.Pid
	rec.SupervisorStart, _ = readStartTime(rec.SupervisorPID)
	if err := writeJSONFile(filepath.Join(dir, id+".json"), rec); err != nil {
		fmt.Fprintf(stderr, "detach: update record: %v\n", err)
	}
	_ = sup.Process.Release()
	scope := DescribeDetachScope(readyR, id)

	fmt.Fprintf(stdout, "detached: id=%s pid=%d\noutput: %s\n%s"+
		"When it ends (any exit code), a notice with the exit code and the tail of the output "+
		"will arrive in this session. Do not wait for it in this turn.\n",
		id, rec.SupervisorPID, rec.LogPath, scope)
	return 0
}

// runDetachSupervisor は `detach-run <record>`。処理を起動して終わるまで待ち、終了の記録を書く。
// stdout / stderr は detach が処理の出力先につないでいる。
func runDetachSupervisor(args []string) int {
	if len(args) != 1 {
		fmt.Fprintln(os.Stderr, "detach-run: usage: detach-run <record.json>")
		return 2
	}
	recPath := args[0]
	donePath := strings.TrimSuffix(recPath, ".json") + ".done.json"
	var rec DetachRecord
	if err := readJSONFile(recPath, &rec); err != nil {
		fmt.Fprintf(os.Stderr, "[detach-run] read record: %v\n", err)
		_ = writeJSONFile(donePath, DetachResult{ExitCode: -1, Error: "read record: " + err.Error(),
			EndedAt: time.Now().UTC().Format(time.RFC3339Nano)})
		return 1
	}
	// 処理を起動する前に bridge の cgroup から出る (issue #502)。
	EnterDetachScope(rec.ID)
	res := runDetachedCommand(rec)
	if err := writeJSONFile(donePath, res); err != nil {
		fmt.Fprintf(os.Stderr, "[detach-run] write result: %v\n", err)
		return 1
	}
	return 0
}

// runDetachedCommand は rec の処理を起動して終わるまで待ち、結果を返す。
func runDetachedCommand(rec DetachRecord) DetachResult {
	argv := rec.Argv
	if len(argv) == 1 {
		argv = []string{"/bin/bash", "-c", argv[0]}
	}
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Dir = rec.Cwd
	cmd.Stdin = nil
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	err := cmd.Run()
	res := DetachResult{EndedAt: time.Now().UTC().Format(time.RFC3339Nano)}
	if err == nil {
		return res
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		if ws, ok := exitErr.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			res.ExitCode = -1
			res.Signal = ws.Signal().String()
			return res
		}
		res.ExitCode = exitErr.ExitCode()
		return res
	}
	res.ExitCode = -1
	res.Error = err.Error()
	fmt.Fprintf(os.Stderr, "[detach-run] %v\n", err)
	return res
}

// ──────────────────────────────────────────────────────────────────────── //
// bridge 側: spool を見て、終わった処理の便を作る                           //
// ──────────────────────────────────────────────────────────────────────── //

// DetachNotice は便 1 通ぶん。
type DetachNotice struct {
	Record DetachRecord
	Result *DetachResult // nil = 見届け役ごと消えた (終了の記録なし)
	Lost   string        // Result が nil のときの理由
	// Running は走行中 (ScanUnnotifiedDetaches だけが立てる。便は出さない。#549)。
	Running bool
}

// PendingDetachNotices は dir にある、終わったのにまだ便を出していない処理を古い順に返す。
func PendingDetachNotices(dir string, now time.Time) []DetachNotice {
	var out []DetachNotice
	for _, n := range ScanUnnotifiedDetaches(dir, now) {
		if !n.Running {
			out = append(out, n)
		}
	}
	return out
}

// ScanUnnotifiedDetaches は dir にある、まだ便を出していない処理を古い順に返す。
// 終わった・消えたものに加えて、走行中のものも Running=true で返す (#549)。
func ScanUnnotifiedDetaches(dir string, now time.Time) []DetachNotice {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			slog.Warn("detach: read spool dir failed", "dir", dir, "err", err)
		}
		return nil
	}
	var out []DetachNotice
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".json") || strings.HasSuffix(name, ".done.json") {
			continue
		}
		id := strings.TrimSuffix(name, ".json")
		if detachFileExists(filepath.Join(dir, id+".notified")) {
			continue
		}
		var rec DetachRecord
		if err := readJSONFile(filepath.Join(dir, name), &rec); err != nil {
			slog.Warn("detach: unreadable record, skipping", "file", name, "err", err)
			continue
		}
		// 印 (<id>.notified) はファイル名の id で判定するので、以降もファイル名の id を使う。
		// 中身の id が欠けている・違うと、印が別名で書かれて便が毎 tick 出続ける (PR #401 レビュー Minor 1)。
		if rec.ID != id {
			slog.Warn("detach: record id differs from file name, using file name", "file", name, "record_id", rec.ID)
			rec.ID = id
		}
		var res DetachResult
		if err := readJSONFile(filepath.Join(dir, id+".done.json"), &res); err == nil {
			out = append(out, DetachNotice{Record: rec, Result: &res})
			continue
		}
		// 終了の記録が無い: 見届け役が生きていれば走行中。消えていれば「消えた」として届ける。
		if lost := supervisorLost(rec, now); lost != "" {
			// 見届け役が終了の記録を書いた直後かもしれないので読み直す
			if err := readJSONFile(filepath.Join(dir, id+".done.json"), &res); err == nil {
				out = append(out, DetachNotice{Record: rec, Result: &res})
				continue
			}
			out = append(out, DetachNotice{Record: rec, Lost: lost})
			continue
		}
		out = append(out, DetachNotice{Record: rec, Running: true})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Record.ID < out[j].Record.ID })
	return out
}

// isDetachSupervisorFunc は supervisorLost 内で呼ばれる関数。テストコードで差し替え可能。
var isDetachSupervisorFunc = isDetachSupervisor

// supervisorLost は見届け役が終了の記録を書かずに消えていれば理由を返す。走行中なら "".
func supervisorLost(rec DetachRecord, now time.Time) string {
	if rec.SupervisorPID <= 0 {
		started, err := time.Parse(time.RFC3339Nano, rec.StartedAt)
		if err != nil || now.Sub(started) > detachStartGrace {
			return "見届け役 (detach-run) を起動できなかった"
		}
		return ""
	}
	st, ok := readStartTime(rec.SupervisorPID)
	if !ok {
		return "見届け役 (detach-run) が終了の記録を書かずに消えた (kill・OOM・再起動など)"
	}
	if rec.SupervisorStart != 0 && st != rec.SupervisorStart {
		return "見届け役 (detach-run) が終了の記録を書かずに消えた (pid は別のプロセスが再利用)"
	}
	if rec.SupervisorStart == 0 {
		// 開始時刻を取れなかった record は、その pid のコマンドラインが自分の見届け役かで判定する。
		// 判定しないと、pid が再利用されたとき「走行中」のまま便が出ない (#422)。
		// exec の途中で cmdline が空または親の argv のままの場合があるため、上限つきで待つ (#466)。
		// deadline は time.Now() 基準 (引数 now 基準だと、前の record 処理で時間が過ぎると
		// 後の record は 1 回読みに戻る)。
		// 期限切れ後でも必ず 1 回は読み直す (#475)。
		deadline := time.Now().Add(100 * time.Millisecond)
		for {
			expired := !time.Now().Before(deadline)
			if isDetachSupervisorFunc(rec.SupervisorPID, rec.ID) {
				return ""
			}
			if expired {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		return "見届け役 (detach-run) が終了の記録を書かずに消えた (pid は別のプロセスが再利用)"
	}
	return ""
}

// isDetachSupervisor は pid のプロセスが id の見届け役 (`detach-run <dir>/<id>.json`) かを返す。
func isDetachSupervisor(pid int, id string) bool {
	procPath := filepath.Join("/proc", strconv.Itoa(pid), "cmdline")
	var data []byte
	var err error
	// /proc/<pid>/cmdline 読み取りの race condition 対策: 失敗時に短時間 retry (#466)
	for attempt := 0; attempt < 3; attempt++ {
		data, err = os.ReadFile(procPath)
		if err == nil {
			break
		}
		if attempt < 2 {
			time.Sleep(1 * time.Millisecond)
		}
	}
	if err != nil {
		return false
	}
	args := strings.Split(strings.TrimRight(string(data), "\x00"), "\x00")
	return len(args) == 3 && args[1] == "detach-run" && filepath.Base(args[2]) == id+".json"
}

// MarkDetachNotified は便を出した印を排他作成で付ける。既に印があれば (別の bridge が先に
// 付けた) os.ErrExist を返す (#422: respawn で新旧の bridge が重なっても二重に出さない)。
func MarkDetachNotified(dir, id string) error {
	f, err := os.OpenFile(filepath.Join(dir, id+".notified"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	return f.Close()
}

// UnmarkDetachNotified は印を外す (停止で便を出せなかったとき、後で出し直すため)。
func UnmarkDetachNotified(dir, id string) {
	_ = os.Remove(filepath.Join(dir, id+".notified"))
}

// ──────────────────────────────────────────────────────────────────────── //
// ファイル・/proc のユーティリティ                                          //
// ──────────────────────────────────────────────────────────────────────── //

// lockDetachDir は dir の detach の記録を読み書きするためのロックを取る (#549)。
// 返した関数でロックを外す。
func lockDetachDir(dir string) (func(), error) {
	f, err := os.OpenFile(filepath.Join(dir, ".lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		f.Close()
		return nil, err
	}
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		f.Close()
	}, nil
}

// findRunningDuplicate は dir に、同じ依頼主 (session)・cwd・argv で走行中の処理があれば返す (#549)。
// argv は文字列として完全一致で比べる (正規化はしない。空白だけ違うコマンドは別の処理とみなす)。
func findRunningDuplicate(dir, session, cwd string, argv []string, now time.Time) *DetachRecord {
	for _, n := range ScanUnnotifiedDetaches(dir, now) {
		r := n.Record
		if !n.Running || r.SupervisorPID <= 0 || r.Session != session || r.Cwd != cwd || len(r.Argv) != len(argv) {
			continue
		}
		same := true
		for i := range argv {
			if r.Argv[i] != argv[i] {
				same = false
				break
			}
		}
		if same {
			rec := r
			return &rec
		}
	}
	return nil
}

// newDetachID は時刻順に並ぶ一意な id を返す。
func newDetachID(now time.Time) string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return now.UTC().Format("20060102T150405.000Z") + "-" + hex.EncodeToString(b)
}

// writeJSONFile は v を path に atomic に書く (tmp → rename)。
func writeJSONFile(path string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func readJSONFile(path string, v any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, v)
}

func detachFileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// ReadTail は path の末尾 max バイトを返す (先頭の途中の行は落とす)。
func ReadTail(path string, max int64) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return ""
	}
	off := st.Size() - max
	if off < 0 {
		off = 0
	}
	buf := make([]byte, st.Size()-off)
	if _, err := f.ReadAt(buf, off); err != nil && !errors.Is(err, io.EOF) {
		return ""
	}
	s := string(buf)
	if off > 0 {
		// 先頭の途中の行を落とすのは、その後に何か残るときだけ。窓の中の唯一の改行が末尾に
		// あると落とした後が空になり、出力の末尾が丸ごと消える (#422)。
		if i := strings.IndexByte(s, '\n'); i >= 0 && strings.TrimRight(s[i+1:], "\n") != "" {
			s = s[i+1:]
		}
	}
	return strings.ToValidUTF8(strings.TrimRight(s, "\n"), "")
}

// ProcessGroupAlive は pgid のプロセスグループにまだプロセスが居るかを返す。
func ProcessGroupAlive(pgid int) bool {
	return syscall.Kill(-pgid, 0) == nil
}

// readStartTime は /proc/<pid>/stat の starttime (22 番目) を返す。プロセスが無ければ ok=false。
// zombie (終わって reap 待ち) も「無い」として扱う。
func readStartTime(pid int) (uint64, bool) {
	data, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "stat"))
	if err != nil {
		return 0, false
	}
	s := string(data)
	i := strings.LastIndexByte(s, ')')
	if i < 0 {
		return 0, false
	}
	fields := strings.Fields(s[i+1:])
	// fields[0] は state (3 番目)。starttime は 22 番目 = fields[19]
	if len(fields) < 20 || fields[0] == "Z" || fields[0] == "X" {
		return 0, false
	}
	v, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}
