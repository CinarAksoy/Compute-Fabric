package store

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/identity"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type device struct {
	ID                        int64
	Owner, Name, Availability string
	Fingerprint               []byte
	Expires                   time.Time
	Revoked                   bool
	Heartbeat                 *time.Time
	Capabilities              []byte
}

const deviceFields = "id,owner,name,availability,fingerprint,expires,revoked,heartbeat,capabilities"

func scanDevice(row pgx.Row) (device, error) {
	var d device
	err := row.Scan(&d.ID, &d.Owner, &d.Name, &d.Availability, &d.Fingerprint, &d.Expires, &d.Revoked, &d.Heartbeat, &d.Capabilities)
	return d, err
}
func authorize(ctx context.Context, tx pgx.Tx, now time.Time, w identity.Worker) (device, error) {
	if now.Before(w.NotBefore) || !now.Before(w.NotAfter) {
		return device{}, scheduler.Unauthenticated()
	}
	d, err := scanDevice(tx.QueryRow(ctx, "SELECT "+deviceFields+" FROM devices WHERE id=$1", w.ID))
	if errors.Is(err, pgx.ErrNoRows) {
		return d, scheduler.Denied()
	}
	if err != nil {
		return d, err
	}
	if d.Revoked || !bytes.Equal(d.Fingerprint, w.Fingerprint) {
		return d, scheduler.Denied()
	}
	if !now.Before(d.Expires) {
		return d, scheduler.Unauthenticated()
	}
	return d, nil
}
func (d device) fresh(now time.Time) bool {
	return !d.Revoked && now.Before(d.Expires) && d.Heartbeat != nil && now.Before(d.Heartbeat.Add(scheduler.Freshness))
}
func (s *Store) ActiveDeviceCount(ctx context.Context, owner string) (count int, err error) {
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		return tx.QueryRow(ctx, "SELECT COUNT(*)::integer FROM devices WHERE owner=$1 AND revoked=false AND expires > $2", owner, now).Scan(&count)
	})
	return
}

func (s *Store) IssueToken(ctx context.Context, owner string) (string, error) {
	if owner == "" {
		return "", scheduler.Invalid()
	}
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	token := base64.RawURLEncoding.EncodeToString(raw)
	err := s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		_, err := tx.Exec(ctx, "INSERT INTO enrollment_tokens(digest,owner,expires) VALUES($1,$2,$3)", Digest(token), owner, now.Add(10*time.Minute))
		return err
	})
	return token, err
}
func (s *Store) TokenStatus(ctx context.Context, token string, revoke bool) (out map[string]any, err error) {
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		var owner string
		var expires time.Time
		var revoked bool
		var id *int64
		if err := tx.QueryRow(ctx, "SELECT owner,expires,revoked,device FROM enrollment_tokens WHERE digest=$1 FOR UPDATE", Digest(token)).Scan(&owner, &expires, &revoked, &id); err != nil {
			return rowError(err)
		}
		if revoke {
			if _, err := tx.Exec(ctx, "UPDATE enrollment_tokens SET revoked=true WHERE digest=$1", Digest(token)); err != nil {
				return err
			}
			revoked = true
			if id != nil {
				if _, err := tx.Exec(ctx, "UPDATE devices SET revoked=true WHERE id=$1", *id); err != nil {
					return err
				}
			}
		}
		out = map[string]any{"owner": owner, "expires_at": expires.UTC(), "revoked": revoked, "expired": !now.Before(expires), "device_id": nil}
		if id != nil {
			out["device_id"] = ID("W", *id)
		}
		return nil
	})
	return
}
func (s *Store) RevokeDevice(ctx context.Context, id int64) error {
	return s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		tag, err := tx.Exec(ctx, "UPDATE devices SET revoked=true WHERE id=$1", id)
		if err == nil && tag.RowsAffected() == 0 {
			return missing()
		}
		return err
	})
}
func (s *Store) Enroll(ctx context.Context, token, name string, key ed25519.PublicKey, ca *identity.Authority) (out map[string]any, err error) {
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		var owner string
		var expires time.Time
		var revoked bool
		var existing *int64
		err := tx.QueryRow(ctx, "SELECT owner,expires,revoked,device FROM enrollment_tokens WHERE digest=$1 FOR UPDATE", Digest(token)).Scan(&owner, &expires, &revoked, &existing)
		if errors.Is(err, pgx.ErrNoRows) {
			return scheduler.Unauthenticated()
		}
		if err != nil {
			return err
		}
		if revoked || existing != nil || !now.Before(expires) {
			return scheduler.Unauthenticated()
		}
		var id int64
		if err = tx.QueryRow(ctx, "SELECT nextval('worker_ids')").Scan(&id); err != nil {
			return err
		}
		fingerprint, cert, expiry, err := ca.Sign(ID("W", id), now, key)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, "INSERT INTO devices(id,owner,name,fingerprint,expires) VALUES($1,$2,$3,$4,$5)", id, owner, name, fingerprint, expiry); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, "UPDATE enrollment_tokens SET device=$1 WHERE digest=$2", id, Digest(token)); err != nil {
			return err
		}
		out = map[string]any{"device_id": ID("W", id), "certificate_pem": cert, "issuer_chain_pem": ca.Chain, "expires_at": expiry}
		return nil
	})
	return
}
func (s *Store) Heartbeat(ctx context.Context, w identity.Worker, r *pb.HeartbeatRequest) (out *pb.HeartbeatResponse, err error) {
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		d, err := authorize(ctx, tx, now, w)
		if err != nil {
			return err
		}
		if err := scheduler.ValidateHeartbeat(r); err != nil {
			return err
		}
		capability, err := proto.Marshal(r.Capabilities)
		if err != nil {
			return err
		}
		avail := scheduler.Availability(r.Availability)
		if _, err = tx.Exec(ctx, "UPDATE devices SET heartbeat=$1,availability=$2,capabilities=$3 WHERE id=$4", now, avail, capability, w.ID); err != nil {
			return err
		}
		// Automatically requeue owner-activity paused jobs bound to this device
		// once it reports READY with compatible checkpoint capabilities.
		if avail == "READY" && r.Capabilities.GetCheckpoint().GetVersion() >= scheduler.CheckpointVersion {
			cp := r.Capabilities.Checkpoint
			if _, err = tx.Exec(ctx, `UPDATE jobs j SET state='QUEUED', pause_reason=NULL
				FROM checkpoints c
				WHERE j.current_checkpoint = c.id
				  AND j.owner=$1 AND j.state='PAUSED' AND j.pause_reason='OWNER_ACTIVITY'
				  AND j.unavailable_reason IS NULL AND c.device=$2
				  AND c.format_version=$3 AND c.runtime_version=$4`,
				d.Owner, w.ID, cp.FormatVersion, cp.RuntimeVersion); err != nil {
				return err
			}
		}
		out = &pb.HeartbeatResponse{RecordedAt: timestamppb.New(now), NextHeartbeatMs: 5000}
		var jid, aid, fence int64
		err = tx.QueryRow(ctx, `SELECT a.job, a.id, a.fence
			FROM attempts a JOIN jobs j ON j.id = a.job
			WHERE a.device=$1 AND a.state IN ('RUNNING','CHECKPOINTING') AND j.pause_requested=true`, w.ID).Scan(&jid, &aid, &fence)
		if err == nil {
			out.PauseRequestedAttempt = &pb.AttemptRef{JobId: ID("J", jid), AttemptId: ID("A", aid), FencingToken: uint64(fence)}
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		err = tx.QueryRow(ctx, `SELECT a.job, a.id, a.fence
			FROM attempts a JOIN jobs j ON j.id = a.job
			WHERE a.device=$1 AND a.state IN ('RUNNING','CHECKPOINTING') AND j.cancel_requested=true`, w.ID).Scan(&jid, &aid, &fence)
		if err == nil {
			out.CancelRequestedAttempt = &pb.AttemptRef{JobId: ID("J", jid), AttemptId: ID("A", aid), FencingToken: uint64(fence)}
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		return nil
	})
	return
}
func (s *Store) Devices(ctx context.Context, owner string) (out []map[string]any, err error) {
	out = []map[string]any{}
	err = s.transaction(ctx, func(tx pgx.Tx, now time.Time) error {
		rows, err := tx.Query(ctx, "SELECT "+deviceFields+" FROM devices WHERE owner=$1 ORDER BY id", owner)
		if err != nil {
			return err
		}
		devices, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (device, error) { return scanDevice(row) })
		if err != nil {
			return err
		}
		for _, d := range devices {
			status := "ACTIVE"
			if d.Revoked {
				status = "REVOKED"
			} else if !now.Before(d.Expires) {
				status = "EXPIRED"
			}
			var reserved bool
			if err = tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM attempts WHERE device=$1 AND state IN ('OFFERED','RUNNING','CHECKPOINTING'))", d.ID).Scan(&reserved); err != nil {
				return err
			}
			resCPU, resMem, err := activeServiceReservations(ctx, tx, d.ID)
			if err != nil {
				return err
			}
			item := map[string]any{"device_id": ID("W", d.ID), "display_name": d.Name, "registration_status": status, "availability": d.Availability, "last_heartbeat_at": nil, "fresh": d.fresh(now), "slot_reserved": reserved, "capabilities": nil}
			if resCPU > 0 || resMem > 0 {
				item["reserved_service_cpu_cores"] = resCPU
				item["reserved_service_memory_mib"] = resMem
			}
			if d.Heartbeat != nil {
				var c pb.Capabilities
				if err = proto.Unmarshal(d.Capabilities, &c); err != nil {
					return err
				}
				pairs := []map[string]string{}
				for _, p := range c.SupportedCommands {
					pairs = append(pairs, map[string]string{"command_id": p.CommandId, "workspace_id": p.WorkspaceId})
				}
				item["last_heartbeat_at"] = d.Heartbeat.UTC()
				item["capabilities"] = map[string]any{"os": scheduler.OS(c.Os), "architecture": scheduler.Arch(c.Architecture), "logical_cpu_cores": c.LogicalCpuCores, "memory_mib": c.MemoryMib, "supported_commands": pairs}
				if c.Gpu != nil {
					gpus := []map[string]any{}
					for _, g := range c.Gpu.Devices {
						age := min(uint64(max(now.Sub(*d.Heartbeat), 0)/time.Millisecond)+uint64(g.SampleAgeMs), uint64(^uint32(0)))
						gpus = append(gpus, map[string]any{"id": g.Id, "runtime": g.Runtime, "total_vram_mib": g.TotalVramMib, "free_vram_mib": g.FreeVramMib, "available_vram_mib": g.AvailableVramMib, "sample_age_ms": age, "process_memory_query_available": g.ProcessMemoryQueryAvailable, "cuda_driver_version": g.CudaDriverVersion})
					}
					item["capabilities"].(map[string]any)["gpu"] = map[string]any{"version": c.Gpu.Version, "devices": gpus}
				}
				if c.Checkpoint != nil {
					item["capabilities"].(map[string]any)["checkpoint"] = map[string]any{"version": c.Checkpoint.Version, "format_version": c.Checkpoint.FormatVersion, "runtime_version": c.Checkpoint.RuntimeVersion}
				}
				if c.Workspace != nil {
					item["capabilities"].(map[string]any)["workspace"] = map[string]any{"version": c.Workspace.Version, "max_snapshot_bytes": c.Workspace.MaxSnapshotBytes, "max_artifact_bytes": c.Workspace.MaxArtifactBytes}
				}
				if c.Container != nil {
					profiles := []map[string]any{}
					for _, prof := range c.Container.Profiles {
						profiles = append(profiles, map[string]any{
							"profile_id":          prof.ProfileId,
							"version":             prof.Version,
							"revision":            prof.Revision,
							"target_os":           scheduler.OS(prof.TargetOs),
							"target_arch":         scheduler.Arch(prof.TargetArch),
							"image_digest":        prof.ImageDigest,
							"max_cpu_cores":       prof.MaxCpuCores,
							"max_memory_mib":      prof.MaxMemoryMib,
							"max_timeout_seconds": prof.MaxTimeoutSeconds,
							"max_pids":            prof.MaxPids,
							"max_tmp_mib":         prof.MaxTmpMib,
						})
					}
					item["capabilities"].(map[string]any)["container"] = map[string]any{
						"version":  c.Container.Version,
						"runtime":  c.Container.Runtime,
						"profiles": profiles,
					}
				}
				if c.Service != nil {
					sprofiles := []map[string]any{}
					for _, sp := range c.Service.Profiles {
						sprofiles = append(sprofiles, map[string]any{
							"profile_id":             sp.ProfileId,
							"version":                sp.Version,
							"revision":               sp.Revision,
							"target_os":              scheduler.OS(sp.TargetOs),
							"target_arch":            scheduler.Arch(sp.TargetArch),
							"image_digest":           sp.ImageDigest,
							"default_cpu_cores":      sp.DefaultCpuCores,
							"default_memory_mib":     sp.DefaultMemoryMib,
							"max_cpu_cores":          sp.MaxCpuCores,
							"max_memory_mib":         sp.MaxMemoryMib,
							"max_pids":               sp.MaxPids,
							"tmp_mib":                sp.TmpMib,
							"health_path":            sp.HealthPath,
							"health_interval_s":      sp.HealthIntervalS,
							"health_timeout_s":       sp.HealthTimeoutS,
							"unhealthy_threshold":    sp.UnhealthyThreshold,
							"startup_grace_s":        sp.StartupGraceS,
							"default_restart_policy": scheduler.ServiceRestartPolicy(sp.DefaultRestartPolicy),
							"max_restarts_in_window": sp.MaxRestartsInWindow,
							"restart_window_s":       sp.RestartWindowS,
							"auth_required":          sp.AuthRequired,
						})
					}
					item["capabilities"].(map[string]any)["service"] = map[string]any{
						"version":                c.Service.Version,
						"runtime":                c.Service.Runtime,
						"policy":                 scheduler.ServicePolicyMode(c.Service.Policy),
						"max_service_cpu":        c.Service.MaxServiceCpu,
						"max_service_memory_mib": c.Service.MaxServiceMemoryMib,
						"port_range_start":       c.Service.PortRangeStart,
						"port_range_end":         c.Service.PortRangeEnd,
						"profiles":               sprofiles,
					}
				}
				if resCPU > 0 || resMem > 0 {
					eff := scheduler.SubtractServiceCapacity(&c, resCPU, resMem)
					item["available_cpu_cores"] = eff.LogicalCpuCores
					item["available_memory_mib"] = eff.MemoryMib
				}
			}
			out = append(out, item)
		}
		return nil
	})
	return
}
