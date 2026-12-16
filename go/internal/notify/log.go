// Package notify contains the notifier implementations used by scenarios and
// tests. Production swaps LogNotifier for the real merchant-push client; the
// engine only ever sees port.Notifier.
package notify

import (
	"context"
	"fmt"
	"io"
	"sync"
)

// LogNotifier prints each publish to a writer and records them. Publish
// errors are never fatal in production either — the outbox relay retries
// unpublished rows on the next round (R11).
type LogNotifier struct {
	mu   sync.Mutex
	out  io.Writer
	sent []string
}

// NewLogNotifier writes to w (nil → stdout).
func NewLogNotifier(w io.Writer) *LogNotifier {
	if w == nil {
		w = io.Discard
	}
	return &LogNotifier{out: w}
}

// Publish records and prints one notification.
func (n *LogNotifier) Publish(_ context.Context, orderCode string, payload []byte) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.sent = append(n.sent, orderCode)
	_, err := fmt.Fprintf(n.out, "[notify] order=%s payload=%s\n", orderCode, string(payload))
	return err
}

// Sent returns the order codes published so far (copy).
func (n *LogNotifier) Sent() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]string, len(n.sent))
	copy(out, n.sent)
	return out
}
