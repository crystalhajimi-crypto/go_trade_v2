package market

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

// NetworkLease serializes explicit M02 diagnostic network commands sharing
// the same cache directory. It is NOT an IP-wide limiter, a persistent
// cooldown, or a lock on M01 or on package-level API consumers.
type NetworkLease struct{ file *os.File }

const networkWorkspace = "gotrade-market-network-v26"

// AcquireNetworkLease creates only an empty sentinel and never deletes files.
// Keep the sentinel in place: deleting a held lock can defeat serialization.
func AcquireNetworkLease(parent string) (*NetworkLease, error) {
	if parent == "" {
		return nil, fmt.Errorf("empty network lease parent")
	}
	if err := os.MkdirAll(parent, 0700); err != nil {
		return nil, err
	}
	dir := filepath.Join(parent, networkWorkspace)
	if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("invalid M02 network workspace")
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	const name = "owner.lock"
	if info, err = root.Lstat(name); err == nil {
		if !info.Mode().IsRegular() || info.Size() != 0 {
			return nil, fmt.Errorf("invalid M02 network sentinel")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	f, err := root.OpenFile(name, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	ok := false
	defer func() {
		if !ok {
			_ = f.Close()
		}
	}()
	if err := lockHistoryFile(f); err != nil {
		return nil, fmt.Errorf("%w: M02 diagnostic network lease busy or unavailable: %v", domain.ErrNotReady, err)
	}
	info, err = root.Lstat(name)
	if err != nil {
		return nil, err
	}
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() != 0 || !os.SameFile(info, fi) {
		return nil, fmt.Errorf("M02 network sentinel identity mismatch")
	}
	ok = true
	return &NetworkLease{file: f}, nil
}

// Close releases the OS lock. The caller owns this handle; do not call Close
// concurrently. The file stays empty and present for the next process.
func (l *NetworkLease) Close() error {
	if l == nil || l.file == nil {
		return nil
	}
	f := l.file
	l.file = nil
	return f.Close()
}
