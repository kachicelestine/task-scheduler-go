// Package pgtest gives each test a PostgreSQL schema of its own.
//
// Tests that need a database call DSN, which creates a fresh schema on the
// server named by TEST_DATABASE_URL and returns a connection string whose
// search_path points at it. Tests in different packages, and parallel tests
// in one package, therefore never see each other's rows, and nothing has to
// be truncated between them. Without TEST_DATABASE_URL the test is skipped,
// so `go test ./...` still passes on a machine with no database.
package pgtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// EnvVar names the server the tests use. Any database on it will do; each
// test works in a schema it creates and drops.
const EnvVar = "TEST_DATABASE_URL"

// DSN returns a connection string for a new, empty schema, and drops the
// schema when the test ends. It skips the test if EnvVar is unset.
func DSN(t testing.TB) string {
	t.Helper()

	base := os.Getenv(EnvVar)
	if base == "" {
		t.Skipf("set %s to run the PostgreSQL tests", EnvVar)
	}

	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	schema := "test_" + hex.EncodeToString(b[:])

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatalf("connect to %s: %v", EnvVar, err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatalf("create schema: %v", err)
	}

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		conn, err := pgx.Connect(ctx, base)
		if err != nil {
			t.Logf("drop schema %s: %v", schema, err)
			return
		}
		defer conn.Close(ctx)
		if _, err := conn.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Logf("drop schema %s: %v", schema, err)
		}
	})

	u, err := url.Parse(base)
	if err != nil {
		t.Fatalf("parse %s: %v", EnvVar, err)
	}
	q := u.Query()
	q.Set("search_path", schema) // pgx sends unknown parameters as run-time settings
	u.RawQuery = q.Encode()
	return u.String()
}
