package tray

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/localcontrol"
)

const (
	DefaultDashboardURL = "http://127.0.0.1:18080"
	MaxTooltipLen       = 127 // Win32 NOTIFYICONDATAW.szTip is 128 UTF-16 code units including NUL.

	IDTogglePause      uint32 = 1001
	IDEmergencyStop    uint32 = 1002
	IDToggleIdleOnly   uint32 = 1003
	IDIdle1m           uint32 = 1011
	IDIdle5m           uint32 = 1012
	IDIdle10m          uint32 = 1013
	IDIdle15m          uint32 = 1014
	IDIdle30m          uint32 = 1015
	IDToggleQuietNight uint32 = 1020
	IDClearQuietHours  uint32 = 1021
	IDEditPolicy       uint32 = 1030
	IDOpenDashboard    uint32 = 1040
	IDQuit             uint32 = 1099
)

var idlePresets = []struct {
	id      uint32
	seconds int
	label   string
}{
	{IDIdle1m, 60, "1 min"},
	{IDIdle5m, 300, "5 min"},
	{IDIdle10m, 600, "10 min"},
	{IDIdle15m, 900, "15 min"},
	{IDIdle30m, 1800, "30 min"},
}

// MenuItem represents a platform-neutral context menu entry.
type MenuItem struct {
	ID        uint32
	Label     string
	Enabled   bool
	Checked   bool
	Separator bool
	Children  []MenuItem
}

// ViewModel is the complete state rendered by a native tray shell.
type ViewModel struct {
	Icon                 IconKind
	Tooltip              string
	StatusLine           string
	ConnectivityLine     string
	ActiveJobLine        string
	ServicesLine         string
	PolicyLine           string
	ErrorLine            string
	Paused               bool
	Stopped              bool
	Offline              bool
	IdleOnly             bool
	IdleThresholdSeconds int
	HasQuietHours        bool
	BlockedAppsCount     int
	Menu                 []MenuItem
}

// ActionOptions supplies optional side-effect collaborators for menu actions.
type ActionOptions struct {
	DashboardURL string
	Sweep        func(context.Context) ([]string, error)
	WaitStopped  time.Duration
}

// ActionResult describes the outcome and follow-up UI action after a menu click.
type ActionResult struct {
	Message      string
	IsError      bool
	BalloonTitle string
	BalloonText  string
	OpenURL      string
	EditFile     string
	Quit         bool
}

// ValidateDashboardURL allows only strict loopback HTTP(S) URLs.
func ValidateDashboardURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return DefaultDashboardURL, nil
	}
	u, err := url.Parse(trimmed)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil {
		return "", fmt.Errorf("invalid dashboard URL %q", raw)
	}
	host := u.Hostname()
	if host != "127.0.0.1" && host != "::1" {
		return "", fmt.Errorf("dashboard URL host %q must be loopback (127.0.0.1 or [::1])", host)
	}
	return u.String(), nil
}

func truncateTooltip(s string) string {
	r := []rune(s)
	if len(r) > MaxTooltipLen {
		return string(r[:MaxTooltipLen])
	}
	return s
}

func hasNightWindow(pol localcontrol.LocalPolicy) bool {
	for _, w := range pol.QuietHours {
		if w.Start == "22:00" && w.End == "07:00" {
			return true
		}
	}
	return false
}

// Present builds the icon, tooltip, and native menu model from local Worker files.
func Present(view localcontrol.StatusView, pol localcontrol.LocalPolicy, hasPol bool, polErr error, dashboardURL string) ViewModel {
	if dashboardURL == "" {
		dashboardURL = DefaultDashboardURL
	}
	effIdleOnly := view.EffectivePolicy.IdleOnly
	effThresh := view.EffectivePolicy.IdleThresholdSeconds
	effQuietCount := view.EffectivePolicy.QuietHoursCount
	effBlockedCount := view.EffectivePolicy.BlockedExecutablesCount
	if hasPol && polErr == nil {
		effIdleOnly = pol.IdleOnly
		effThresh = pol.IdleThresholdSeconds
		effQuietCount = len(pol.QuietHours)
		effBlockedCount = len(pol.BlockedExecutables)
	}
	if effThresh < 1 {
		effThresh = localcontrol.DefaultThresholdSec
	}

	vm := ViewModel{
		Paused:               view.Paused,
		Stopped:              view.StopMarker || view.AdmissionState == localcontrol.StateStoppedEmergency,
		Offline:              !view.Live,
		IdleOnly:             effIdleOnly,
		IdleThresholdSeconds: effThresh,
		HasQuietHours:        effQuietCount > 0,
		BlockedAppsCount:     effBlockedCount,
	}

	state := view.AdmissionState
	if state == "" {
		state = localcontrol.StateOffline
	}
	if polErr != nil && !vm.Stopped && view.Live {
		state = localcontrol.StatePolicyError
	}

	switch state {
	case localcontrol.StateStoppedEmergency, localcontrol.StateRevoked, localcontrol.StateUnsafe, localcontrol.StatePolicyError:
		vm.Icon = IconRed
	case localcontrol.StateOffline, localcontrol.StateStopped:
		vm.Icon = IconGray
	case localcontrol.StatePausedLocal, localcontrol.StateBlockedActivity, localcontrol.StateBlockedQuietHours, localcontrol.StateBlockedApp:
		vm.Icon = IconAmber
	case localcontrol.StateBusy:
		vm.Icon = IconBlue
	case localcontrol.StateReady:
		if view.Connectivity != localcontrol.ConnConnected {
			vm.Icon = IconAmber
		} else if len(view.ActiveServices) > 0 {
			vm.Icon = IconBlue
		} else {
			vm.Icon = IconGreen
		}
	default:
		vm.Icon = IconGray
	}

	devLabel := view.DeviceID
	if devLabel == "" {
		devLabel = "local"
	}
	switch {
	case state == localcontrol.StateBusy && view.ActiveJob != nil:
		vm.Tooltip = fmt.Sprintf("Compute Fabric: BUSY (%s %s)", view.ActiveJob.JobID, view.ActiveJob.CommandID)
	case state == localcontrol.StateReady && view.Connectivity == localcontrol.ConnConnected && len(view.ActiveServices) > 0:
		vm.Tooltip = fmt.Sprintf("Compute Fabric: READY (%d service(s))", len(view.ActiveServices))
	case state == localcontrol.StateReady && view.Connectivity != localcontrol.ConnConnected:
		vm.Tooltip = fmt.Sprintf("Compute Fabric: DISCONNECTED (%s)", devLabel)
	case state == localcontrol.StatePausedLocal:
		vm.Tooltip = fmt.Sprintf("Compute Fabric: PAUSED (local, %s)", devLabel)
	case state == localcontrol.StatePolicyError:
		vm.Tooltip = "Compute Fabric: POLICY ERROR (fail-closed)"
	case state == localcontrol.StateStoppedEmergency:
		vm.Tooltip = "Compute Fabric: EMERGENCY STOPPED"
	case state == localcontrol.StateOffline:
		vm.Tooltip = "Compute Fabric: WORKER OFFLINE"
	default:
		vm.Tooltip = fmt.Sprintf("Compute Fabric: %s (%s)", state, devLabel)
	}
	vm.Tooltip = truncateTooltip(vm.Tooltip)

	vm.StatusLine = fmt.Sprintf("Worker: %s (%s)", state, devLabel)
	vm.ConnectivityLine = fmt.Sprintf("Controller: %s", view.Connectivity)
	if view.ActiveJob != nil {
		cp := ""
		if view.ActiveJob.CheckpointProgress != "" {
			cp = " [" + view.ActiveJob.CheckpointProgress + "]"
		}
		vm.ActiveJobLine = fmt.Sprintf("Job: %s %s%s", view.ActiveJob.JobID, view.ActiveJob.CommandID, cp)
	}
	if len(view.ActiveServices) > 0 {
		vm.ServicesLine = fmt.Sprintf("Services: %d active", len(view.ActiveServices))
	}
	vm.PolicyLine = fmt.Sprintf("Policy: idle=%v (%ds), quiet=%d, apps=%d", effIdleOnly, effThresh, effQuietCount, effBlockedCount)
	if polErr != nil {
		vm.ErrorLine = "Policy error: " + localcontrol.SanitizeText(polErr.Error(), 80)
	} else if view.LastError != "" && state != localcontrol.StateOffline {
		vm.ErrorLine = localcontrol.SanitizeText(view.LastError, 80)
	}

	pauseLabel := "Pause Work (Local)"
	if view.Paused {
		pauseLabel = "Resume Work"
	}

	thresholdChildren := make([]MenuItem, 0, len(idlePresets))
	for _, p := range idlePresets {
		thresholdChildren = append(thresholdChildren, MenuItem{
			ID:      p.id,
			Label:   p.label,
			Enabled: polErr == nil,
			Checked: effThresh == p.seconds,
		})
	}

	policyChildren := []MenuItem{
		{ID: IDToggleIdleOnly, Label: "Idle-Only Mode", Enabled: polErr == nil, Checked: effIdleOnly},
		{Separator: true},
		{Label: "Idle Threshold", Enabled: polErr == nil, Children: thresholdChildren},
		{Separator: true},
		{ID: IDToggleQuietNight, Label: "Quiet Hours (22:00-07:00)", Enabled: polErr == nil, Checked: hasPol && polErr == nil && hasNightWindow(pol)},
		{ID: IDClearQuietHours, Label: "Clear Quiet Hours", Enabled: polErr == nil && effQuietCount > 0},
		{Separator: true},
		{ID: IDEditPolicy, Label: fmt.Sprintf("Edit policy.json (%d app guard)...", effBlockedCount), Enabled: true},
	}

	menu := []MenuItem{
		{Label: vm.StatusLine, Enabled: false},
		{Label: vm.ConnectivityLine, Enabled: false},
	}
	if vm.ActiveJobLine != "" {
		menu = append(menu, MenuItem{Label: vm.ActiveJobLine, Enabled: false})
	}
	if vm.ServicesLine != "" {
		menu = append(menu, MenuItem{Label: vm.ServicesLine, Enabled: false})
	}
	if vm.ErrorLine != "" {
		menu = append(menu, MenuItem{Label: vm.ErrorLine, Enabled: false})
	}
	menu = append(menu,
		MenuItem{Separator: true},
		MenuItem{ID: IDTogglePause, Label: pauseLabel, Enabled: true},
		MenuItem{ID: IDEmergencyStop, Label: "Emergency Stop Now", Enabled: true},
		MenuItem{Separator: true},
		MenuItem{Label: "Owner Policy", Enabled: true, Children: policyChildren},
		MenuItem{ID: IDOpenDashboard, Label: "Open Owner Dashboard", Enabled: dashboardURL != ""},
		MenuItem{Separator: true},
		MenuItem{ID: IDQuit, Label: "Quit Tray (Worker keeps running)", Enabled: true},
	)
	vm.Menu = menu
	return vm
}

func loadOrSeedPolicy(dir string) (localcontrol.LocalPolicy, error) {
	pol, exists, err := localcontrol.ReadPolicy(dir)
	if err != nil {
		return localcontrol.LocalPolicy{}, fmt.Errorf("policy.json is invalid; repair it before using quick toggles: %w", err)
	}
	if !exists {
		return localcontrol.DefaultLocalPolicy(false, localcontrol.DefaultThresholdSec, localcontrol.DefaultCooldownSec), nil
	}
	return pol, nil
}

// Dispatch executes a tray menu action strictly against local Worker state files.
func Dispatch(ctx context.Context, actionID uint32, stateDir string, opts ActionOptions) ActionResult {
	switch actionID {
	case IDTogglePause:
		if localcontrol.IsPaused(stateDir) {
			if err := localcontrol.ClearPaused(stateDir); err != nil {
				return ActionResult{IsError: true, Message: err.Error(), BalloonTitle: "Compute Fabric", BalloonText: "Could not resume work: " + localcontrol.SanitizeText(err.Error(), 120)}
			}
			return ActionResult{Message: "local admission resumed", BalloonTitle: "Compute Fabric", BalloonText: "Local work admission resumed."}
		}
		if err := localcontrol.SetPaused(stateDir, "TRAY_LOCAL_PAUSE", true); err != nil {
			return ActionResult{IsError: true, Message: err.Error(), BalloonTitle: "Compute Fabric", BalloonText: "Could not pause work: " + localcontrol.SanitizeText(err.Error(), 120)}
		}
		return ActionResult{Message: "local admission paused", BalloonTitle: "Compute Fabric", BalloonText: "Work paused locally. Running batch jobs will checkpoint cooperatively."}

	case IDEmergencyStop:
		removed, sweepErr := localcontrol.TriggerEmergencyStop(ctx, stateDir, opts.Sweep)
		waitDur := opts.WaitStopped
		if waitDur <= 0 {
			waitDur = 3 * time.Second
		}
		deadline := time.Now().Add(waitDur)
		for time.Now().Before(deadline) {
			v, err := localcontrol.ReadStatus(stateDir, time.Now().UTC())
			if err == nil && (!v.Live || v.AdmissionState == localcontrol.StateStoppedEmergency) {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if sweepErr != nil {
			return ActionResult{
				IsError:      true,
				Message:      sweepErr.Error(),
				BalloonTitle: "Compute Fabric — Emergency Stop",
				BalloonText:  "Stop marker recorded (local jobs halted). Service sweep note: " + localcontrol.SanitizeText(sweepErr.Error(), 110),
			}
		}
		msg := fmt.Sprintf("Emergency stop completed (%d managed service container(s) removed). Run worker start to resume.", len(removed))
		return ActionResult{
			Message:      msg,
			BalloonTitle: "Compute Fabric — Emergency Stop",
			BalloonText:  msg,
		}

	case IDToggleIdleOnly:
		pol, err := loadOrSeedPolicy(stateDir)
		if err != nil {
			return ActionResult{IsError: true, Message: err.Error(), BalloonTitle: "Compute Fabric", BalloonText: localcontrol.SanitizeText(err.Error(), 160)}
		}
		pol.IdleOnly = !pol.IdleOnly
		if err := localcontrol.WritePolicy(stateDir, pol); err != nil {
			return ActionResult{IsError: true, Message: err.Error(), BalloonTitle: "Compute Fabric", BalloonText: localcontrol.SanitizeText(err.Error(), 160)}
		}
		state := "off"
		if pol.IdleOnly {
			state = "on"
		}
		return ActionResult{Message: "idle-only mode " + state, BalloonTitle: "Compute Fabric", BalloonText: "Idle-only mode set to " + state + "."}

	case IDIdle1m, IDIdle5m, IDIdle10m, IDIdle15m, IDIdle30m:
		var secs int
		var label string
		for _, p := range idlePresets {
			if p.id == actionID {
				secs = p.seconds
				label = p.label
				break
			}
		}
		pol, err := loadOrSeedPolicy(stateDir)
		if err != nil {
			return ActionResult{IsError: true, Message: err.Error(), BalloonTitle: "Compute Fabric", BalloonText: localcontrol.SanitizeText(err.Error(), 160)}
		}
		pol.IdleThresholdSeconds = secs
		if err := localcontrol.WritePolicy(stateDir, pol); err != nil {
			return ActionResult{IsError: true, Message: err.Error(), BalloonTitle: "Compute Fabric", BalloonText: localcontrol.SanitizeText(err.Error(), 160)}
		}
		return ActionResult{Message: "idle threshold set to " + label, BalloonTitle: "Compute Fabric", BalloonText: "Idle threshold updated to " + label + "."}

	case IDToggleQuietNight:
		pol, err := loadOrSeedPolicy(stateDir)
		if err != nil {
			return ActionResult{IsError: true, Message: err.Error(), BalloonTitle: "Compute Fabric", BalloonText: localcontrol.SanitizeText(err.Error(), 160)}
		}
		if hasNightWindow(pol) {
			filtered := pol.QuietHours[:0]
			for _, w := range pol.QuietHours {
				if !(w.Start == "22:00" && w.End == "07:00") {
					filtered = append(filtered, w)
				}
			}
			pol.QuietHours = filtered
		} else {
			if len(pol.QuietHours) >= localcontrol.MaxQuietHourWindows {
				return ActionResult{IsError: true, Message: "quiet_hours limit reached", BalloonTitle: "Compute Fabric", BalloonText: "Maximum quiet-hours windows reached."}
			}
			pol.QuietHours = append(pol.QuietHours, localcontrol.QuietHourWindow{Start: "22:00", End: "07:00"})
		}
		if err := localcontrol.WritePolicy(stateDir, pol); err != nil {
			return ActionResult{IsError: true, Message: err.Error(), BalloonTitle: "Compute Fabric", BalloonText: localcontrol.SanitizeText(err.Error(), 160)}
		}
		return ActionResult{Message: "quiet hours updated", BalloonTitle: "Compute Fabric", BalloonText: "Quiet hours (22:00-07:00) toggled."}

	case IDClearQuietHours:
		pol, err := loadOrSeedPolicy(stateDir)
		if err != nil {
			return ActionResult{IsError: true, Message: err.Error(), BalloonTitle: "Compute Fabric", BalloonText: localcontrol.SanitizeText(err.Error(), 160)}
		}
		pol.QuietHours = nil
		if err := localcontrol.WritePolicy(stateDir, pol); err != nil {
			return ActionResult{IsError: true, Message: err.Error(), BalloonTitle: "Compute Fabric", BalloonText: localcontrol.SanitizeText(err.Error(), 160)}
		}
		return ActionResult{Message: "quiet hours cleared", BalloonTitle: "Compute Fabric", BalloonText: "Quiet hours cleared."}

	case IDEditPolicy:
		path := filepath.Join(stateDir, localcontrol.PolicyFile)
		if _, err := os.Stat(path); os.IsNotExist(err) {
			def := localcontrol.DefaultLocalPolicy(false, localcontrol.DefaultThresholdSec, localcontrol.DefaultCooldownSec)
			if werr := localcontrol.WritePolicy(stateDir, def); werr != nil {
				return ActionResult{IsError: true, Message: werr.Error(), BalloonTitle: "Compute Fabric", BalloonText: localcontrol.SanitizeText(werr.Error(), 160)}
			}
		}
		return ActionResult{Message: "opening policy.json", EditFile: path}

	case IDOpenDashboard:
		target, err := ValidateDashboardURL(opts.DashboardURL)
		if err != nil {
			return ActionResult{IsError: true, Message: err.Error(), BalloonTitle: "Compute Fabric", BalloonText: localcontrol.SanitizeText(err.Error(), 160)}
		}
		return ActionResult{Message: "opening dashboard", OpenURL: target}

	case IDQuit:
		return ActionResult{Message: "quitting tray", Quit: true}

	default:
		return ActionResult{IsError: true, Message: errors.New("unknown tray action").Error()}
	}
}
