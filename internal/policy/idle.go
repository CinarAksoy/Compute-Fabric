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
	mu                             sync.Mutex
	last, validSince, blockedSince time.Duration
	observed, valid                bool
	idle                           time.Duration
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
		g.idle >= g.Threshold && now-g.validSince >= g.Threshold && now-g.blockedSince >= ActivityCooldown
}

func (g *IdleGate) Reset(now time.Duration) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.validSince, g.blockedSince = now, now
	g.last, g.observed = now, true
	g.valid = false
}
