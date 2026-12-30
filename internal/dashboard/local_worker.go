package dashboard

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"time"
	"unicode/utf8"

	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	"github.com/CinarAksoy/Compute-Fabric/internal/localcontrol"
)

func (s *Server) localWorkerEnabled() bool {
	return s.cfg.LocalWorkerStateDir != ""
}

func (s *Server) requireLocalWorker(w http.ResponseWriter) (string, bool) {
	if !s.localWorkerEnabled() {
		s.writeError(w, 404, "LOCAL_WORKER_DISABLED", "Local Worker controls are not configured on this dashboard instance (set FABRIC_WORKER_STATE to enable).", false)
		return "", false
	}
	dir := s.cfg.LocalWorkerStateDir
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		s.writeError(w, 503, "LOCAL_WORKER_UNAVAILABLE", "Configured local Worker state directory does not exist or is inaccessible.", true)
		return "", false
	}
	return dir, true
}

func (s *Server) buildLocalWorkerPayload(dir string) map[string]any {
	view, statusErr := localcontrol.ReadStatus(dir, time.Now().UTC())
	pauseMarker, paused, pauseErr := localcontrol.ReadPause(dir)
	pol, hasPol, polErr := localcontrol.ReadPolicy(dir)
	if polErr != nil {
		view.PolicyError = true
	}
	payload := map[string]any{
		"configured":    true,
		"status":        view,
		"paused":        paused,
		"stopped":       view.StopMarker,
		"policy_exists": hasPol,
	}
	if paused {
		payload["pause"] = pauseMarker
	}
	if hasPol && polErr == nil {
		payload["policy"] = pol
	} else if !hasPol {
		payload["policy"] = localcontrol.DefaultLocalPolicy(
			view.EffectivePolicy.IdleOnly,
			view.EffectivePolicy.IdleThresholdSeconds,
			view.EffectivePolicy.CooldownSeconds,
		)
	}
	if polErr != nil {
		payload["policy_error"] = localcontrol.SanitizeText(polErr.Error(), localcontrol.MaxErrorBytes)
	}
	if pauseErr != nil {
		payload["pause_error"] = localcontrol.SanitizeText(pauseErr.Error(), localcontrol.MaxErrorBytes)
	}
	if statusErr != nil {
		payload["status_error"] = localcontrol.SanitizeText(statusErr.Error(), localcontrol.MaxErrorBytes)
	}
	return payload
}

func (s *Server) handleLocalWorkerStatus(w http.ResponseWriter, r *http.Request) {
	dir, ok := s.requireLocalWorker(w)
	if !ok {
		return
	}
	s.writeJSON(w, 200, s.buildLocalWorkerPayload(dir))
}

func (s *Server) handleLocalWorkerPolicy(w http.ResponseWriter, r *http.Request) {
	dir, ok := s.requireLocalWorker(w)
	if !ok {
		return
	}
	if r.Header.Get("Content-Type") == "" {
		s.writeError(w, 415, "UNSUPPORTED_MEDIA_TYPE", "Expected application/json.", false)
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, localcontrol.MaxPolicyBytes+1))
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		s.writeError(w, 413, "PAYLOAD_TOO_LARGE", "Policy payload exceeds 8 KiB.", false)
		return
	}
	if err != nil || !utf8.Valid(raw) {
		s.writeError(w, 400, "VALIDATION_ERROR", "Invalid policy request body.", false)
		return
	}
	pol, perr := localcontrol.ParsePolicy(raw)
	if perr != nil {
		s.writeError(w, 400, "VALIDATION_ERROR", localcontrol.SanitizeText(perr.Error(), localcontrol.MaxErrorBytes), false)
		return
	}
	if err := localcontrol.WritePolicy(dir, pol); err != nil {
		s.writeError(w, 500, "INTERNAL", "Could not persist local policy.json.", false)
		return
	}
	s.writeJSON(w, 200, s.buildLocalWorkerPayload(dir))
}

func (s *Server) handleLocalWorkerPause(w http.ResponseWriter, r *http.Request) {
	dir, ok := s.requireLocalWorker(w)
	if !ok {
		return
	}
	var body struct {
		Paused            bool   `json:"paused"`
		CheckpointRunning *bool  `json:"checkpoint_running"`
		Reason            string `json:"reason"`
	}
	if !s.readJSONBody(w, r, &body, false) {
		return
	}
	if body.Paused {
		cp := true
		if body.CheckpointRunning != nil {
			cp = *body.CheckpointRunning
		}
		reason := body.Reason
		if reason == "" {
			reason = "DASHBOARD_LOCAL_PAUSE"
		}
		if err := localcontrol.SetPaused(dir, reason, cp); err != nil {
			s.writeError(w, 500, "INTERNAL", "Could not record local pause marker.", false)
			return
		}
	} else {
		if err := localcontrol.ClearPaused(dir); err != nil {
			s.writeError(w, 500, "INTERNAL", "Could not clear local pause marker.", false)
			return
		}
	}
	s.writeJSON(w, 200, s.buildLocalWorkerPayload(dir))
}

func (s *Server) handleLocalWorkerStop(w http.ResponseWriter, r *http.Request) {
	dir, ok := s.requireLocalWorker(w)
	if !ok {
		return
	}
	var body struct {
		Confirm bool `json:"confirm"`
	}
	if !s.readJSONBody(w, r, &body, false) {
		return
	}
	if !body.Confirm {
		s.writeError(w, 400, "VALIDATION_ERROR", "Emergency stop requires {\"confirm\": true}.", false)
		return
	}
	sweep := s.cfg.LocalServiceSweep
	if sweep == nil {
		sweep = func(ctx context.Context) ([]string, error) {
			sctx, cancel := context.WithTimeout(ctx, 20*time.Second)
			defer cancel()
			items, serr := execution.SweepOwnedServices(sctx, &execution.DockerServiceRuntime{
				State:        dir,
				DockerBinary: s.cfg.LocalWorkerDockerBin,
			})
			ids := make([]string, 0, len(items))
			for _, it := range items {
				ids = append(ids, it.ID)
			}
			return ids, serr
		}
	}
	removed, sweepErr := localcontrol.TriggerEmergencyStop(r.Context(), dir, sweep)
	payload := s.buildLocalWorkerPayload(dir)
	payload["removed_service_containers"] = len(removed)
	if sweepErr != nil {
		payload["sweep_note"] = localcontrol.SanitizeText(sweepErr.Error(), localcontrol.MaxErrorBytes)
	}
	s.writeJSON(w, 200, payload)
}
