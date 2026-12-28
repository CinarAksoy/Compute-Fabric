package store

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

//go:embed 001.sql
var migration string

//go:embed 002.sql
var gpuMigration string

//go:embed 003.sql
var checkpointMigration string

const lockID int64 = 60824101

type Store struct {
	pool           *pgxpool.Pool
	evaluationTime func(context.Context, pgx.Tx) (time.Time, error)
}

func Open(ctx context.Context, dsn string) (*Store, error) {
	if dsn == "" {
		return nil, errors.New("database configuration required")
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid database configuration")
	}
	config.MaxConns = 8
	config.ConnConfig.ConnectTimeout = 5 * time.Second
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, errors.New("database pool initialization failed")
	}
	s := &Store{pool: pool, evaluationTime: databaseTime}
	if err = pool.Ping(ctx); err != nil {
		s.Close()
		return nil, errors.New("database unreachable")
	}
	if err = s.migrate(ctx); err != nil {
		s.Close()
		return nil, fmt.Errorf("schema initialization failed: %w", err)
	}
	return s, nil
}

func (s *Store) Close() { s.pool.Close() }

func (s *Store) migrate(ctx context.Context) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", lockID); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, "CREATE TABLE IF NOT EXISTS fabric_schema (version integer PRIMARY KEY)"); err != nil {
		return err
	}
	var version int
	err = tx.QueryRow(ctx, "SELECT COALESCE(max(version),0) FROM fabric_schema").Scan(&version)
	if err != nil {
		return err
	}
	switch version {
	case 0:
		if _, err = tx.Exec(ctx, migration); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, "INSERT INTO fabric_schema VALUES (1)"); err != nil {
			return err
		}
		fallthrough
	case 1:
		if _, err = tx.Exec(ctx, gpuMigration); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, "INSERT INTO fabric_schema VALUES (2)"); err != nil {
			return err
		}
		fallthrough
	case 2:
		if _, err = tx.Exec(ctx, checkpointMigration); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, "INSERT INTO fabric_schema VALUES (3)"); err != nil {
			return err
		}
	case 3:
	default:
		return errors.New("unsupported schema version")
	}
	return tx.Commit(ctx)
}

// Every state operation holds the same transaction-scoped database lock.
// No state is read or mutated before it is acquired. PostgreSQL supplies time
// after acquisition, so waiting requests cannot use a stale decision instant.
func (s *Store) transaction(ctx context.Context, fn func(pgx.Tx, time.Time) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	if _, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", lockID); err != nil {
		return err
	}
	now, err := s.evaluationTime(ctx, tx)
	if err != nil {
		return err
	}
	now = now.UTC()
	if err = reconcile(ctx, tx, now); err != nil {
		return err
	}
	err = fn(tx, now)
	// Contract-level failures occur before any requested mutation. Commit
	// independent expiry reconciliation even if the requested operation fails.
	if err != nil {
		if _, ok := status.FromError(err); !ok {
			return err
		}
		if commitErr := tx.Commit(ctx); commitErr != nil {
			return commitErr
		}
		return err
	}
	return tx.Commit(ctx)
}

func databaseTime(ctx context.Context, tx pgx.Tx) (now time.Time, err error) {
	err = tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now)
	return
}

func (s *Store) Recover(ctx context.Context) error {
	return s.transaction(ctx, func(pgx.Tx, time.Time) error { return nil })
}

func Digest(token string) []byte { sum := sha256.Sum256([]byte(token)); return sum[:] }

func ID(prefix string, id int64) string { return fmt.Sprintf("%s%d", prefix, id) }

func missing() error { return status.Error(codes.NotFound, "Record not found") }

func rowError(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return missing()
	}
	return err
}
