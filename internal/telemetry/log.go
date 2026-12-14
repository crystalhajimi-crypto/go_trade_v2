package telemetry

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
)

// FileLog owns a bounded JSON-lines log sink: current file plus one previous
// generation. Single process/owner per path; audit evidence lives in SQLite.
type FileLog struct {
	mu     sync.Mutex
	path   string
	file   *os.File
	size   int64
	max    int64
	closed bool
}

func Open(path string, maxBytes int64) (*FileLog, error) {
	if path == "" || maxBytes < 1024 || maxBytes > 1<<30 {
		return nil, fmt.Errorf("invalid log configuration")
	}
	p, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	l := &FileLog{path: p, max: maxBytes}
	if err := l.open(); err != nil {
		return nil, err
	}
	if l.size > l.max {
		l.file.Close()
		return nil, fmt.Errorf("existing log exceeds budget")
	}
	if st, err := os.Stat(p + ".1"); err == nil {
		if st.Size() > l.max || !st.Mode().IsRegular() {
			l.file.Close()
			return nil, fmt.Errorf("previous log exceeds budget or is not regular")
		}
	} else if !os.IsNotExist(err) {
		l.file.Close()
		return nil, err
	}
	return l, nil
}

func (l *FileLog) open() error {
	f, err := os.OpenFile(l.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return err
	}
	l.file, l.size = f, st.Size()
	return nil
}

func (l *FileLog) rotate() error {
	if err := l.file.Close(); err != nil {
		l.closed = true
		return err
	}
	l.closed = true
	if err := os.Remove(l.path + ".1"); err != nil && !os.IsNotExist(err) {
		return err
	}
	if err := os.Rename(l.path, l.path+".1"); err != nil {
		return err
	}
	if err := l.open(); err != nil {
		return err
	}
	l.closed = false
	return nil
}

func (l *FileLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, os.ErrClosed
	}
	if int64(len(p)) > l.max {
		return 0, fmt.Errorf("log record exceeds budget")
	}
	if l.size+int64(len(p)) > l.max {
		if err := l.rotate(); err != nil {
			return 0, err
		}
	}
	n, err := l.file.Write(p)
	l.size += int64(n)
	return n, err
}

func (l *FileLog) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	return l.file.Close()
}

// Logger returns a structured logger. Callers must supply non-secret metadata.
// slog is best-effort; durable state changes must use transactional audit events.
func (l *FileLog) Logger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(l, nil))
}
