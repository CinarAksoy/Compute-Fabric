package policy

import (
	"sync"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/telemetry"
)

const ActivityInterval = 100 * time.Millisecond
const ActivityFreshness = 500 * time.Millisecond
const ActivityCooldown = 2 * time.Second

// IdleGate uses the same sleep-inclusive elapsed clock as the execution guard.
// Observe never holds the lock across a platform query or network operation.
type IdleGate struct {
	Threshold                      time.Duration
	cooldown                       time.Duration
	cooldownSet                    bool
	mu                             sync.Mutex
	last, validSince, blockedSince time.Duration
	observed, valid                bool
	idle                           time.Duration
}

// SetPolicy atomically updates the idle threshold and cooldown duration for live reload.
func (g *IdleGate) SetPolicy(threshold, cooldown time.Duration) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if threshold >= time.Second {
		g.Threshold = threshold
	}
	if cooldown >= 0 {
		g.cooldown = cooldown
		g.cooldownSet = true
	}
}

// Config returns the active threshold and cooldown duration safely under the lock.
func (g *IdleGate) Config() (threshold, cooldown time.Duration) {
	g.mu.Lock()
	defer g.mu.Unlock()
	cd := ActivityCooldown
	if g.cooldownSet {
		cd = g.cooldown
	}
	return g.Threshold, cd
}

func (g *IdleGate) cooldownLocked() time.Duration {
	if g.cooldownSet {
		return g.cooldown
	}
	return ActivityCooldown
}

func (g *IdleGate) Observe(now time.Duration, sample telemetry.Activity) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.observed && now < g.last {
		return
	}
	if !g.observed || !g.valid || now-g.last >= ActivityFreshness || !sample.Valid {
		g.validSince = now
		g.blockedSince = now
	}
	if !sample.Valid || sample.Idle < g.Threshold {
		// Cooldown is measured from actual latest input, with a conservative
		// observation fallback for invalid samples.
		g.blockedSince = now
		if sample.Valid && sample.Idle >= 0 && sample.Idle <= now {
			g.blockedSince = max(g.validSince, now-sample.Idle)
		}
	}
	g.observed, g.valid, g.last, g.idle = true, sample.Valid && sample.Idle >= 0, now, sample.Idle
}

func (g *IdleGate) Allowed(now time.Duration) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.observed && g.valid && now >= g.last && now-g.last < ActivityFreshness &&
		g.idle >= g.Threshold && now-g.validSince >= g.Threshold && now-g.blockedSince >= g.cooldownLocked()
}

func (g *IdleGate) Reset(now time.Duration) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.validSince, g.blockedSince = now, now
	g.last, g.observed = now, true
	g.valid = false
}
