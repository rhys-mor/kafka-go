package kafka

import (
	"context"
	"testing"
	"time"
)

func TestWriterWriteMessages_ContextTimeoutButDeliverySucceeds(t *testing.T) {
	w := &Writer{}

	// Context with a very short deadline to trigger timeout quickly.
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Millisecond)
	defer cancel()

	// Call WriteMessages; it should return nil because the simulated
	// delivery completes (immediately) before the timeout is observed.
	err := w.WriteMessages(ctx, "msg1", "msg2")
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
}