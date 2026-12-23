package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
)

func digestQueries(ctx context.Context, q queryer, queries []string) (string, error) {
	h := sha256.New()
	for _, query := range queries {
		if err := hashRow(h, []any{query}); err != nil {
			return "", err
		}
		rows, err := q.QueryContext(ctx, query)
		if err != nil {
			return "", err
		}
		cols, err := rows.Columns()
		if err != nil {
			rows.Close()
			return "", err
		}
		v := make([]any, len(cols))
		ptr := make([]any, len(cols))
		for i := range ptr {
			ptr[i] = &v[i]
		}
		for rows.Next() {
			if err = rows.Scan(ptr...); err != nil {
				rows.Close()
				return "", err
			}
			if err = hashRow(h, v); err != nil {
				rows.Close()
				return "", err
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return "", err
		}
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
