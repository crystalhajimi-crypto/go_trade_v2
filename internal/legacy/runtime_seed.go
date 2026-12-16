package legacy

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
)

// RuntimeSeed is a reference to an already verified offline identity/proof.
// It contains no current acquisition authorization.
type RuntimeSeed struct {
	StableID string
	Proof    HistoricalProof
}

type RuntimeSeeds struct {
	SHA256   string
	ImportID string
	Lineage  string
	Items    []RuntimeSeed
}

// ReadRuntimeSeeds never writes the compact evidence DB. The caller must use
// the independently reconciled format-2 file, not an intermediate import.
func ReadRuntimeSeeds(ctx context.Context, path string) (RuntimeSeeds, error) {
	var out RuntimeSeeds
	err := inspect(ctx, path, func(db *sql.DB, hash string, _ int64) error {
		out.SHA256 = hash
		var version, imports, complete int
		var ddl string
		if err := db.QueryRowContext(ctx, "SELECT version,ddl_hash,lineage FROM m01_business_meta WHERE id=1").Scan(&version, &ddl, &out.Lineage); err != nil {
			return err
		}
		if version != 2 || ddl != archiveHash([]byte(businessDDL)) || out.Lineage == "" {
			return fmt.Errorf("runtime seed requires compact evidence format 2")
		}
		if err := db.QueryRowContext(ctx, "SELECT count(*) FROM m01_business_import").Scan(&imports); err != nil {
			return err
		}
		if imports != 1 {
			return fmt.Errorf("runtime seed requires one verified snapshot")
		}
		if err := db.QueryRowContext(ctx, "SELECT id,complete FROM m01_business_import").Scan(&out.ImportID, &complete); err != nil {
			return err
		}
		if complete != 1 {
			return fmt.Errorf("incomplete evidence import")
		}
		rows, err := db.QueryContext(ctx, `SELECT s.stable_id,p.source,p.source_id,p.state,p.proof
FROM m01_historical_proof p JOIN m01_source_identity s USING(source,source_id)
WHERE p.import_id=? ORDER BY p.source,p.source_id`, out.ImportID)
		if err != nil {
			return err
		}
		var proofs []HistoricalProof
		for rows.Next() {
			if len(out.Items) >= 100000 {
				rows.Close()
				return fmt.Errorf("runtime seed exceeds 100000 identities; review capacity before importing")
			}
			var item RuntimeSeed
			var source, id, state string
			var raw []byte
			if err := rows.Scan(&item.StableID, &source, &id, &state, &raw); err != nil {
				rows.Close()
				return err
			}
			if err := json.Unmarshal(raw, &item.Proof); err != nil {
				rows.Close()
				return err
			}
			key, _ := json.Marshal(struct{ Source, ID string }{source, id})
			if item.StableID != archiveHash(key) || item.Proof.Source != source || item.Proof.SourceID != id || item.Proof.State != state {
				rows.Close()
				return fmt.Errorf("runtime seed identity/proof conflict")
			}
			if err := validateProof(item.Proof); err != nil {
				rows.Close()
				return err
			}
			proofs = append(proofs, item.Proof)
			out.Items = append(out.Items, item)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		var identities int
		if err := db.QueryRowContext(ctx, "SELECT count(*) FROM m01_source_identity").Scan(&identities); err != nil {
			return err
		}
		if identities != len(out.Items) {
			return fmt.Errorf("runtime seed identity coverage mismatch")
		}
		return checkProofLinks(ctx, db, out.ImportID, proofs)
	})
	return out, err
}
