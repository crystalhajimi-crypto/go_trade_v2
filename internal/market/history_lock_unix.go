//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

package market

import (
	"os"
	"syscall"
)

func lockHistoryFile(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
}
