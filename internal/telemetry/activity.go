package telemetry

import "time"

// Activity contains timing only. Invalid samples never authorize idle work.
type Activity struct {
	Idle  time.Duration
	Valid bool
}
