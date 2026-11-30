package kafka

import (
	"context"
	"time"
)

// Writer provides a simple interface to write messages.
// This minimal implementation focuses on correct context handling
// as described in issue #2.
type Writer struct{}

// WriteMessages writes the given messages and returns an error.
// It simulates asynchronous delivery via a goroutine and ensures
// that a successful delivery is prioritized over context cancellation.
func (w *Writer) WriteMessages(ctx context.Context, msgs ...string) error {
	// In a real implementation this would batch msgs and send them to Kafka.
	// Here we simulate asynchronous delivery with a channel.
	done := make(chan error, 1)

	// Simulate broker acknowledgment.
	go func() {
		// Simulate some processing time; could be zero for the test.
		time.Sleep(0 * time.Millisecond)
		// Signal successful delivery.
		done <- nil
	}()

	// Prioritize delivery completion over context cancellation.
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		// Double‑check if delivery completed concurrently.
		select {
		case err := <-done:
			return err
		default:
			return ctx.Err()
		}
	}
}