package pipeline

import (
	"bytes"
	"compress/flate"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	_ "modernc.org/sqlite"
)

const archiveDDLHash = "d656a83e50b5c0e0ce9a21305af30526b77f654b3a8e9f5cfaf3e0ab65cbdf86"
const runtimeDDLHash = "fe8f0d896d650eeb0b6d9158a4d4d9f8e474520e0ea456b716bcae3388c220e0"

type Input struct {
	Kind     string `json:"kind"`
	SHA256   string `json:"sha256"`
	Bytes    int64  `json:"bytes"`
	Lineage  string `json:"lineage"`
	ImportID string `json:"import_id"`
}

type snapshot struct {
	Input
	path     string
	db       *sql.DB
	seedHash string
}

func staticFile(path string) (string, error) {
	if path == "" {
		return "", fmt.Errorf("snapshot path required")
	}
	p, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	p, err = filepath.EvalSymlinks(p)
	if err != nil {
		return "", err
	}
	i, err := os.Stat(p)
	if err != nil {
		return "", err
	}
	if !i.Mode().IsRegular() {
		return "", fmt.Errorf("not a regular snapshot")
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		if _, err := os.Lstat(p + suffix); err == nil || !os.IsNotExist(err) {
			return "", fmt.Errorf("SQLite sidecar present or inaccessible; use an independent clean snapshot")
		}
	}
	return p, nil
}

func fingerprint(ctx context.Context, path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	buf := make([]byte, 1<<20)
	var n int64
	for {
		if err := ctx.Err(); err != nil {
			return "", n, err
		}
		x, e := f.Read(buf)
		n += int64(x)
		if _, err = h.Write(buf[:x]); err != nil {
			return "", n, err
		}
		if e == io.EOF {
			break
		}
		if e != nil {
			return "", n, e
		}
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

func uri(path, query string) string {
	p := filepath.ToSlash(path)
	if runtime.GOOS == "windows" && !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return (&url.URL{Scheme: "file", Path: p, RawQuery: query}).String()
}

func checkDB(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, "PRAGMA quick_check")
	if err != nil {
		return err
	}
	n := 0
	for rows.Next() {
		var status string
		if e := rows.Scan(&status); e != nil {
			rows.Close()
			return e
		}
		if status != "ok" {
			rows.Close()
			return fmt.Errorf("SQLite quick_check failed")
		}
		n++
	}
	e := rows.Err()
	rows.Close()
	if e != nil {
		return e
	}
	if n != 1 {
		return fmt.Errorf("SQLite quick_check incomplete")
	}
	rows, err = db.QueryContext(ctx, "PRAGMA foreign_key_check")
	if err != nil {
		return err
	}
	defer rows.Close()
	if rows.Next() {
		return fmt.Errorf("SQLite foreign_key_check failed")
	}
	return rows.Err()
}

func openSnapshot(ctx context.Context, path, kind string) (*snapshot, error) {
	p, err := staticFile(path)
	if err != nil {
		return nil, err
	}
	hash, size, err := fingerprint(ctx, p)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", uri(p, "mode=ro&immutable=1&_pragma=query_only(1)&_pragma=trusted_schema(0)"))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	s := &snapshot{Input: Input{Kind: kind, SHA256: hash, Bytes: size}, path: p, db: db}
	ok := false
	defer func() {
		if !ok {
			db.Close()
		}
	}()
	var app, version int
	if err = db.QueryRowContext(ctx, "PRAGMA application_id").Scan(&app); err != nil {
		return nil, err
	}
	if err = db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return nil, err
	}
	if app != 0x47545632 || version != 1 {
		return nil, fmt.Errorf("unsupported M01 public SQLite format")
	}
	var v int
	var ddl string
	switch kind {
	case "archive":
		if err = db.QueryRowContext(ctx, "SELECT version,ddl_hash,lineage FROM m01_business_meta WHERE id=1").Scan(&v, &ddl, &s.Lineage); err != nil {
			return nil, err
		}
		if v != 2 || ddl != archiveDDLHash {
			return nil, fmt.Errorf("requires verified compact format 2")
		}
		var imports, complete int
		if err = db.QueryRowContext(ctx, "SELECT count(*),coalesce(sum(complete),0) FROM m01_business_import").Scan(&imports, &complete); err != nil {
			return nil, err
		}
		if imports != 1 || complete != 1 {
			return nil, fmt.Errorf("requires exactly one completed archive import")
		}
		if err = db.QueryRowContext(ctx, "SELECT id FROM m01_business_import WHERE complete=1").Scan(&s.ImportID); err != nil {
			return nil, err
		}
	case "runtime":
		if err = db.QueryRowContext(ctx, "SELECT version,ddl_hash,lineage,seed_import,seed_hash FROM m01_runtime_meta WHERE id=1").Scan(&v, &ddl, &s.Lineage, &s.ImportID, &s.seedHash); err != nil {
			return nil, err
		}
		if v != 2 || ddl != runtimeDDLHash {
			return nil, fmt.Errorf("requires M01 runtime v2 schema")
		}
	default:
		return nil, fmt.Errorf("unknown snapshot kind")
	}
	if s.Lineage == "" || s.ImportID == "" {
		return nil, fmt.Errorf("missing snapshot lineage")
	}
	if err = checkDB(ctx, db); err != nil {
		return nil, err
	}
	ok = true
	return s, nil
}

func (s *snapshot) unchanged(ctx context.Context) error {
	if _, e := staticFile(s.path); e != nil {
		return e
	}
	h, n, e := fingerprint(ctx, s.path)
	if e != nil {
		return e
	}
	if h != s.SHA256 || n != s.Bytes {
		return fmt.Errorf("input snapshot changed")
	}
	return nil
}

func unpack(raw []byte) ([]byte, error) {
	if !bytes.HasPrefix(raw, []byte{0, 'M', 'Z', 2}) {
		if len(raw) > maxPayload {
			return nil, fmt.Errorf("archive evidence oversized")
		}
		return raw, nil
	}
	reader := bytes.NewReader(raw[4:])
	z := flate.NewReader(reader)
	defer z.Close()
	v, err := io.ReadAll(io.LimitReader(z, maxPayload+1))
	if err != nil || len(v) > maxPayload || reader.Len() != 0 {
		return nil, fmt.Errorf("invalid compressed evidence")
	}
	return v, nil
}
