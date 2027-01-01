package store

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/artifact"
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

//go:embed 004.sql
var workspaceMigration string

//go:embed 005.sql
var containerMigration string

//go:embed 006.sql
var mcpMigration string

//go:embed 007.sql
var sessionsMonitoringMigration string

//go:embed 008.sql
var servicesMigration string

//go:embed 009.sql
var checkpointMigrationEvalMigration string

const SchemaVersion = 9

const lockID int64 = 60824101

const (
	DefaultGlobalBudgetBytes int64 = 4 << 30 // 4 GiB
	DefaultSubjectQuotaBytes int64 = 2 << 30 // 2 GiB
	DefaultUploadSessionTTL        = time.Hour
	DefaultSnapshotTTL             = 24 * time.Hour
	DefaultArtifactTTL             = 24 * time.Hour
	DefaultCheckpointTTL           = 24 * time.Hour
	DefaultAuditRetention          = 30 * 24 * time.Hour
)

type StorageConfig struct {
	Volume            *artifact.Volume
	GlobalBudgetBytes int64
	SubjectQuotaBytes int64
	UploadSessionTTL  time.Duration
	SnapshotTTL       time.Duration
	ArtifactTTL       time.Duration
	CheckpointTTL     time.Duration
	AuditRetention    time.Duration
}

type Store struct {
	pool           *pgxpool.Pool
	evaluationTime func(context.Context, pgx.Tx) (time.Time, error)
	storage        StorageConfig
	liveMu         sync.Mutex
	liveOutput     *liveOutputHub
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
	s := &Store{
		pool:           pool,
		evaluationTime: databaseTime,
		storage: StorageConfig{
			GlobalBudgetBytes: DefaultGlobalBudgetBytes,
			SubjectQuotaBytes: DefaultSubjectQuotaBytes,
			UploadSessionTTL:  DefaultUploadSessionTTL,
			SnapshotTTL:       DefaultSnapshotTTL,
			ArtifactTTL:       DefaultArtifactTTL,
			CheckpointTTL:     DefaultCheckpointTTL,
			AuditRetention:    DefaultAuditRetention,
		},
	}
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

func (s *Store) ConfigureStorage(cfg StorageConfig) {
	if cfg.GlobalBudgetBytes <= 0 {
		cfg.GlobalBudgetBytes = DefaultGlobalBudgetBytes
	}
	if cfg.SubjectQuotaBytes <= 0 {
		cfg.SubjectQuotaBytes = DefaultSubjectQuotaBytes
	}
	if cfg.UploadSessionTTL <= 0 {
		cfg.UploadSessionTTL = DefaultUploadSessionTTL
	}
	if cfg.SnapshotTTL <= 0 {
		cfg.SnapshotTTL = DefaultSnapshotTTL
	}
	if cfg.ArtifactTTL <= 0 {
		cfg.ArtifactTTL = DefaultArtifactTTL
	}
	if cfg.CheckpointTTL <= 0 {
		cfg.CheckpointTTL = DefaultCheckpointTTL
	}
	if cfg.AuditRetention <= 0 {
		cfg.AuditRetention = DefaultAuditRetention
	}
	s.storage = cfg
}

func (s *Store) Volume() *artifact.Volume { return s.storage.Volume }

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
		fallthrough
	case 3:
		if _, err = tx.Exec(ctx, workspaceMigration); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, "INSERT INTO fabric_schema VALUES (4)"); err != nil {
			return err
		}
		fallthrough
	case 4:
		if _, err = tx.Exec(ctx, containerMigration); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, "INSERT INTO fabric_schema VALUES (5)"); err != nil {
			return err
		}
		fallthrough
	case 5:
		if _, err = tx.Exec(ctx, mcpMigration); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, "INSERT INTO fabric_schema VALUES (6)"); err != nil {
			return err
		}
		fallthrough
	case 6:
		if _, err = tx.Exec(ctx, sessionsMonitoringMigration); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, "INSERT INTO fabric_schema VALUES (7)"); err != nil {
			return err
		}
		fallthrough
	case 7:
		// Databases that applied an earlier draft of 007.sql (the Step 12 Oracle
		// trial) converge on the indexes that 007.sql now creates.
		if _, err = tx.Exec(ctx, schema7Indexes); err != nil {
			return err
		}
		fallthrough
	case 8:
		if version < 8 {
			if _, err = tx.Exec(ctx, servicesMigration); err != nil {
				return err
			}
			if _, err = tx.Exec(ctx, "INSERT INTO fabric_schema VALUES (8)"); err != nil {
				return err
			}
		}
		// Databases that applied the first Step 13 draft of 008.sql (the Oracle
		// trial) lack the dispatch timestamp that 008.sql now creates.
		if _, err = tx.Exec(ctx, schema8Repair); err != nil {
			return err
		}
		fallthrough
	case 9:
		if version < 9 {
			if _, err = tx.Exec(ctx, checkpointMigrationEvalMigration); err != nil {
				return err
			}
			if _, err = tx.Exec(ctx, "INSERT INTO fabric_schema VALUES (9)"); err != nil {
				return err
			}
		}
	default:
		return errors.New("unsupported schema version")
	}
	return tx.Commit(ctx)
}

const schema7Indexes = `
CREATE INDEX IF NOT EXISTS idx_agent_sessions_active_expiry ON agent_sessions (expires_at) WHERE state IN ('ACTIVE', 'IDLE');
CREATE INDEX IF NOT EXISTS idx_audit_events_owner_resource ON audit_events(owner, resource_id, occurred_at DESC, id DESC);
`

const schema8Repair = `ALTER TABLE service_instances ADD COLUMN IF NOT EXISTS dispatched_at timestamptz;`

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
	if err := s.transaction(ctx, func(pgx.Tx, time.Time) error { return nil }); err != nil {
		return err
	}
	if s.storage.Volume != nil {
		_, err := s.CleanupStorage(ctx, false)
		return err
	}
	return nil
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
