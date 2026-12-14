package storage

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

// AppendAudit writes structured, bounded metadata in the caller transaction.
// Only non-secret identifiers and action codes may be passed, never raw payloads,
// credentials, URLs or arbitrary remote error text.
func AppendAudit(ctx context.Context, tx *sql.Tx, occurredAtMS int64, actor, action, subject string) error {
	for _, s := range []string{actor, action, subject} {
		if s == "" || len(s) > 256 || strings.TrimSpace(s) != s || strings.ContainsAny(s, "\x00\r\n") {
			return fmt.Errorf("invalid audit metadata")
		}
	}
	_, err := tx.ExecContext(ctx, "INSERT INTO audit_event(occurred_at_ms,actor,action,subject) VALUES(?,?,?,?)", occurredAtMS, actor, action, subject)
	return err
}

type AuditEvent struct {
	ID, OccurredAtMS       int64
	Actor, Action, Subject string
}

// AuditAfter provides bounded pagination by stable sequence ID.
func (d *DB) AuditAfter(ctx context.Context, after int64, limit int) ([]AuditEvent, error) {
	if after < 0 || limit < 1 || limit > 1000 {
		return nil, fmt.Errorf("invalid audit page")
	}
	var result []AuditEvent
	err := d.Query(ctx, func(c *sql.Conn) error {
		rows, err := c.QueryContext(ctx, "SELECT id,occurred_at_ms,actor,action,subject FROM audit_event WHERE id>? ORDER BY id LIMIT ?", after, limit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var e AuditEvent
			if err := rows.Scan(&e.ID, &e.OccurredAtMS, &e.Actor, &e.Action, &e.Subject); err != nil {
				return err
			}
			result = append(result, e)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}
