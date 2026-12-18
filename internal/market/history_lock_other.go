//go:build !linux && !darwin && !freebsd && !netbsd && !openbsd && !dragonfly && !windows

package market

import (
	"fmt"
	"os"
)

func lockHistoryFile(*os.File) error {
	return fmt.Errorf("history workspace locking not supported on this platform")
}
