package market

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

const historyWorkspace = "gotrade-market-history-v25"
const historyLockFile = "owner.lock"
const historyPartFile = "archive.zip.part"

type historyLease struct {
	root    *os.Root
	lock    *os.File
	orphans int
	owned   bool
}

// Only the dedicated child directory and exactly one reserved regular
// scratch filename are managed. Never recursively delete arbitrary paths.
func openHistoryLease(parent string) (l *historyLease, err error) {
	if err = os.MkdirAll(parent, 0700); err != nil {
		return nil, err
	}
	dir := filepath.Join(parent, historyWorkspace)
	if err = os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("history workspace is not a regular directory")
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	l = &historyLease{root: root}
	defer func() {
		if err != nil {
			if l.lock != nil {
				_ = l.lock.Close()
			}
			_ = root.Close()
			l = nil
		}
	}()
	if info, err = root.Lstat(historyLockFile); err == nil {
		if !info.Mode().IsRegular() || info.Size() != 0 {
			return l, fmt.Errorf("invalid history lock file")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return l, err
	} else {
		if _, e := root.Lstat(historyPartFile); e == nil {
			return l, fmt.Errorf("refusing scratch without owned lock sentinel")
		} else if !errors.Is(e, os.ErrNotExist) {
			return l, e
		}
	}
	l.lock, err = root.OpenFile(historyLockFile, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return l, err
	}
	if err = lockHistoryFile(l.lock); err != nil {
		return l, fmt.Errorf("%w: history workspace busy or lock unavailable: %v", domain.ErrNotReady, err)
	}
	// Ensure the held inode/handle still matches the named regular lock.
	info, err = root.Lstat(historyLockFile)
	if err != nil {
		return l, err
	}
	fi, err := l.lock.Stat()
	if err != nil {
		return l, err
	}
	if !info.Mode().IsRegular() || !os.SameFile(info, fi) {
		return l, fmt.Errorf("history lock identity mismatch")
	}
	d, err := root.Open(".")
	if err != nil {
		return l, err
	}
	names, readErr := d.Readdirnames(3)
	closeErr := d.Close()
	if readErr != nil && readErr != io.EOF {
		return l, readErr
	}
	if closeErr != nil {
		return l, closeErr
	}
	for _, name := range names {
		if name != historyLockFile && name != historyPartFile {
			return l, fmt.Errorf("unexpected file in dedicated history workspace: %s", name)
		}
	}
	if len(names) > 2 {
		return l, fmt.Errorf("unexpected history workspace contents")
	}
	if info, err = root.Lstat(historyPartFile); err == nil {
		if !info.Mode().IsRegular() {
			return l, fmt.Errorf("refusing non-regular history orphan")
		}
		if err = root.Remove(historyPartFile); err != nil {
			return l, err
		}
		l.orphans++
	} else if !errors.Is(err, os.ErrNotExist) {
		return l, err
	}
	return l, nil
}
func (l *historyLease) create() (*os.File, error) {
	if l.owned {
		return nil, fmt.Errorf("history scratch already active")
	}
	f, err := l.root.OpenFile(historyPartFile, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err == nil {
		l.owned = true
	}
	return f, err
}
func (l *historyLease) clean() error {
	if !l.owned {
		return nil
	}
	info, err := l.root.Lstat(historyPartFile)
	if errors.Is(err, os.ErrNotExist) {
		l.owned = false
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("refusing non-regular history scratch")
	}
	if err = l.root.Remove(historyPartFile); err != nil {
		return err
	}
	l.owned = false
	return nil
}
func (l *historyLease) close() error {
	// Close releases the OS lock. It remains held until scratch cleanup.
	return errors.Join(l.clean(), l.lock.Close(), l.root.Close())
}

// CleanupHistoryTemp performs orphan recovery without opening a network
// connection. It refuses to touch an active workspace or arbitrary files.
func CleanupHistoryTemp(parent string) (int, error) {
	if parent == "" {
		return 0, fmt.Errorf("empty history parent")
	}
	l, err := openHistoryLease(parent)
	if err != nil {
		return 0, err
	}
	return l.orphans, l.close()
}
