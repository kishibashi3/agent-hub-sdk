// statefile.go — 記録ファイル・ディレクトリ (journal / detach spool / engine home) の名前と旧名からの移行
// (codex2 issue #436 の移設)
//
// 記録ファイル・ディレクトリはこれまで user 名だけで名前を決めていたため、同じ HOME で同名の bridge を
// 別 tenant で動かすと互いの記録を読み書きしてしまう。tenant を指定したときは `<tenant>__<user>` を使う。
//
// 移行: tenant 付きのものがまだなく旧名のものがあれば、新しい名前に copy/rename し、旧ファイルは
// `<旧名>.pre-tenant` として残す (不具合時に戻せるように)。
package bridge

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
)

// StateKeySep は記録ファイル・ディレクトリ名で tenant と user をつなぐ区切り。
const StateKeySep = "__"

// preTenantSuffix は移行元の旧ファイル・ディレクトリに付ける suffix。
const preTenantSuffix = ".pre-tenant"

// StateKey は記録ファイル・ディレクトリ名に使うキーを返す。tenant 未指定なら user のみ。
func StateKey(tenant, user string) string {
	if tenant == "" {
		return user
	}
	return tenant + StateKeySep + user
}

// ValidateTenantForFileName は tenant がファイル・ディレクトリ名の一部として使えるかを確認する。
func ValidateTenantForFileName(tenant string) error {
	if tenant == "." || tenant == ".." || strings.ContainsAny(tenant, `/\`) || strings.ContainsRune(tenant, 0) {
		return fmt.Errorf("invalid tenant %q: must not contain path separators", tenant)
	}
	return nil
}

// MigrateStateFiles は旧名 (user のみ) の記録ファイル・ディレクトリを tenant 付きの名前へ移す。
// tenant 未指定なら何もしない。失敗しても止めない (WARN のみ)。
//
//   - journal ファイル: <journalDir>/<user>.journal → <tenant>__<user>.journal
//   - detach spool ディレクトリ: <journalDir>/detached/<user>/ → <tenant>__<user>/
//   - engine home ディレクトリ: <engineHomeDir の親>/<user>/ → <tenant>__<user>/
//     (engineHomeDir は tenant 付きの新しい名前の側。engine home が無い橋は "" を渡す)
func MigrateStateFiles(tenant, user, journalDir, engineHomeDir string) {
	if tenant == "" {
		return
	}
	oldKey, newKey := user, StateKey(tenant, user)

	migrateStateFile(filepath.Join(journalDir, oldKey+".journal"), filepath.Join(journalDir, newKey+".journal"))
	migrateStateDir(filepath.Join(journalDir, "detached", oldKey), filepath.Join(journalDir, "detached", newKey))

	if engineHomeDir != "" {
		parent := filepath.Dir(engineHomeDir)
		migrateStateDir(filepath.Join(parent, oldKey), filepath.Join(parent, newKey))
	}
}

// migrateStateFile は oldPath を newPath に copy し、oldPath を oldPath+".pre-tenant" に退避する。
// newPath が既にあれば移行済みとみなして何もしない。
func migrateStateFile(oldPath, newPath string) {
	if _, err := os.Stat(oldPath); err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			slog.Warn("state: failed to stat legacy file", "path", oldPath, "err", err)
		}
		return
	}
	if _, err := os.Stat(newPath); err == nil {
		slog.Debug("state: legacy file ignored (tenant-scoped file already exists)",
			"legacy", oldPath, "path", newPath)
		return
	}
	if err := copyFileAtomic(oldPath, newPath); err != nil {
		slog.Warn("state: failed to copy legacy file", "from", oldPath, "to", newPath, "err", err)
		return
	}
	backup := oldPath + preTenantSuffix
	if err := os.Rename(oldPath, backup); err != nil {
		slog.Warn("state: failed to keep legacy file as backup", "from", oldPath, "to", backup, "err", err)
	}
	slog.Info("state: migrated legacy file", "from", oldPath, "to", newPath, "backup", backup)
}

// migrateStateDir は oldDir を newDir に rename し、oldDir を oldDir+".pre-tenant" に退避する。
// newDir が既にあれば移行済みとみなして何もしない。
// ディレクトリごと移すため、copy ではなく rename を使う（高速・原子性あり）。
func migrateStateDir(oldDir, newDir string) {
	if _, err := os.Stat(oldDir); err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			slog.Warn("state: failed to stat legacy directory", "path", oldDir, "err", err)
		}
		return
	}
	if _, err := os.Stat(newDir); err == nil {
		slog.Debug("state: legacy directory ignored (tenant-scoped directory already exists)",
			"legacy", oldDir, "path", newDir)
		return
	}
	// ディレクトリは rename で移す（copy より高速・原子性あり）
	if err := os.Rename(oldDir, newDir); err != nil {
		slog.Warn("state: failed to rename legacy directory", "from", oldDir, "to", newDir, "err", err)
		return
	}
	// 移行後の位置に backup として元の名前+".pre-tenant" の symlink を作る（戻しやすいように）
	backup := oldDir + preTenantSuffix
	if err := os.Symlink(filepath.Base(newDir), backup); err != nil {
		slog.Warn("state: failed to create backup symlink for directory", "link", backup, "target", newDir, "err", err)
	}
	slog.Info("state: migrated legacy directory", "from", oldDir, "to", newDir, "backup_symlink", backup)
}

// copyFileAtomic は src を dst に copy する (tmpfile + fsync + rename、パーミッションは src に合わせる)。
func copyFileAtomic(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	info, err := in.Stat()
	if err != nil {
		return err
	}
	tmpPath := dst + fmt.Sprintf(".%d.tmp", os.Getpid())
	out, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, info.Mode().Perm())
	if err != nil {
		return err
	}
	_, err = io.Copy(out, in)
	if err == nil {
		err = out.Sync()
	}
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmpPath, dst)
	}
	if err != nil {
		os.Remove(tmpPath)
	}
	return err
}
