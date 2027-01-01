package store

import (
	"context"
	"testing"
	"time"
)

func TestLiveOutputHubAppendAndLongPollWakeup(t *testing.T) {
	hub := newLiveOutputHub()

	done := make(chan LiveOutputPage, 1)
	go func() {
		done <- hub.read(context.Background(), "J1", 0, 2*time.Second)
	}()

	time.Sleep(40 * time.Millisecond)
	hub.append("J1", "A1", "stdout", []byte("epoch 1\n"))

	select {
	case page := <-done:
		if len(page.Chunks) != 1 || string(page.Chunks[0].Data) != "epoch 1\n" || page.NextSeq != 1 {
			t.Fatalf("unexpected page: %+v", page)
		}
	case <-time.After(time.Second):
		t.Fatal("long-poll read did not wake up after append")
	}

	hub.append("J1", "A1", "stderr", []byte("warn\n"))
	page2 := hub.read(context.Background(), "J1", 1, 0)
	if len(page2.Chunks) != 1 || page2.Chunks[0].Stream != "stderr" || string(page2.Chunks[0].Data) != "warn\n" || page2.NextSeq != 2 {
		t.Fatalf("unexpected second page: %+v", page2)
	}
}
