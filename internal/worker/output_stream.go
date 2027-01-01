package worker

import (
	"context"
	"sync"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/outputrpc"
	pb "github.com/CinarAksoy/Compute-Fabric/proto/fabric/worker/v1"
)

const (
	outputStreamMaxChunk     = 16384
	outputStreamFlushWindow  = 50 * time.Millisecond
	outputStreamImmediateLen = 4096
	outputStreamQueueCap     = 128
)

type outputEvent struct {
	stream string
	data   []byte
}

// outputStreamer forwards live stdout/stderr chunks to the Controller without
// ever blocking the child process pipes.
type outputStreamer struct {
	ctx    context.Context
	client outputrpc.Client
	ref    *pb.AttemptRef
	ch     chan outputEvent
	done   chan struct{}
	once   sync.Once
}

func newOutputStreamer(ctx context.Context, client outputrpc.Client, ref *pb.AttemptRef) *outputStreamer {
	if client == nil || ref == nil {
		return nil
	}
	s := &outputStreamer{
		ctx:    ctx,
		client: client,
		ref:    ref,
		ch:     make(chan outputEvent, outputStreamQueueCap),
		done:   make(chan struct{}),
	}
	go s.loop()
	return s
}

func (s *outputStreamer) Write(stream string, p []byte) {
	if s == nil || len(p) == 0 {
		return
	}
	cp := make([]byte, len(p))
	copy(cp, p)
	select {
	case s.ch <- outputEvent{stream: stream, data: cp}:
	default:
		// Never block child pipe readers if the Controller is slow.
	}
}

func (s *outputStreamer) Close() {
	if s == nil {
		return
	}
	s.once.Do(func() {
		close(s.ch)
		<-s.done
	})
}

func (s *outputStreamer) loop() {
	defer close(s.done)
	var curStream string
	var buf []byte
	timer := time.NewTimer(outputStreamFlushWindow)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timerActive := false

	flush := func() {
		if len(buf) == 0 {
			return
		}
		for len(buf) > 0 {
			n := min(len(buf), outputStreamMaxChunk)
			chunk := make([]byte, n)
			copy(chunk, buf[:n])
			buf = buf[n:]
			callCtx, cancel := context.WithTimeout(s.ctx, 2*time.Second)
			_, _ = s.client.AppendOutput(callCtx, &outputrpc.AppendOutputRequest{
				JobID:        s.ref.JobId,
				AttemptID:    s.ref.AttemptId,
				FencingToken: s.ref.FencingToken,
				Stream:       curStream,
				Data:         chunk,
			})
			cancel()
		}
		buf = buf[:0]
		if timerActive {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timerActive = false
		}
	}

	for {
		select {
		case ev, ok := <-s.ch:
			if !ok {
				flush()
				return
			}
			if curStream != "" && curStream != ev.stream {
				flush()
			}
			curStream = ev.stream
			buf = append(buf, ev.data...)
			if len(buf) >= outputStreamImmediateLen {
				flush()
			} else if !timerActive {
				timer.Reset(outputStreamFlushWindow)
				timerActive = true
			}
		case <-timer.C:
			timerActive = false
			flush()
		}
	}
}
