//go:build !windows && !linux

package execution

import (
	"context"
	"errors"
	"time"

	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
)

var origin = time.Now()

func Clock() time.Duration               { return time.Since(origin) }
func (r Runner) Ready() bool             { return false }
func (r Runner) SupervisionMode() string { return "" }
func (r Runner) Recover() error {
	return errors.New("process supervision unavailable on this platform")
}
func (r Runner) run(context.Context, []string, string, time.Duration, Guard) (*pb.Result, error) {
	return nil, ErrUncertain
}
