package db

import (
	"io/fs"
	"testing"
	"testing/fstest"
)

const fetchExchangesMigration = "0009_fetch_exchanges.sql"

// baseMigrations is the migrations directory as it was at cad4ee3e: every
// embedded migration before the fetch exchanges.
func baseMigrations(t *testing.T) fstest.MapFS {
	t.Helper()
	out := fstest.MapFS{}
	names, err := fs.Glob(migrationsFS(), "*.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		if name >= fetchExchangesMigration {
			continue
		}
		content, err := fs.ReadFile(migrationsFS(), name)
		if err != nil {
			t.Fatal(err)
		}
		out[name] = &fstest.MapFile{Data: content}
	}
	if len(out) != 8 {
		t.Fatalf("%d migrations before %s, want the 8 of cad4ee3e", len(out), fetchExchangesMigration)
	}
	return out
}

func assertFetchExchangeTables(t *testing.T, d *DB) {
	t.Helper()
	for _, table := range []string{"fetch_exchanges", "finding_fetch_exchanges"} {
		var exists bool
		if err := d.QueryRow(`SELECT to_regclass($1) IS NOT NULL`, table).Scan(&exists); err != nil {
			t.Fatal(err)
		}
		if !exists {
			t.Fatalf("table %s missing", table)
		}
	}
}

// TestFetchExchangesMigrationApplies: 0009 applies on an empty database and on
// one at cad4ee3e's schema with data in it, which it keeps.
func TestFetchExchangesMigrationApplies(t *testing.T) {
	t.Run("empty database", func(t *testing.T) {
		dsn := scratchDSN(t, "fetch_fresh")
		d, err := Open(dsn)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer d.Close()
		assertEmbeddedApplied(t, d)
		assertFetchExchangeTables(t, d)
	})
	t.Run("database at cad4ee3e", func(t *testing.T) {
		dsn := scratchDSN(t, "fetch_base")
		d, err := openWithMigrations(dsn, baseMigrations(t))
		if err != nil {
			t.Fatalf("Open at the base schema: %v", err)
		}
		var exists bool
		if err := d.QueryRow(`SELECT to_regclass('fetch_exchanges') IS NOT NULL`).Scan(&exists); err != nil || exists {
			t.Fatalf("fetch_exchanges at the base schema: %v %v", exists, err)
		}
		task, err := d.CreateTask("before the migration", "fixture", nil, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := d.Exec(`INSERT INTO findings(task_id, vulnclass, summary) VALUES($1, 'OLD', 'kept')`, task.ID); err != nil {
			t.Fatal(err)
		}
		d.Close()
		d, err = Open(dsn)
		if err != nil {
			t.Fatalf("Open with 0009: %v", err)
		}
		defer d.Close()
		applied := assertEmbeddedApplied(t, d)
		assertFetchExchangeTables(t, d)
		var kept int
		if err := d.QueryRow(`SELECT count(*) FROM findings WHERE task_id=$1 AND summary='kept'`, task.ID).Scan(&kept); err != nil || kept != 1 {
			t.Fatalf("kept findings %d err %v", kept, err)
		}
		d.Close()
		assertReopenIsNoop(t, dsn, applied)
	})
}
