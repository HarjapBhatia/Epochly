package queue

import (
	"context"
	"fmt"
)

// Reclaim takes over up to 100 messages that a worker received over a minute ago and never acked.
func (q *Queue) Reclaim(ctx context.Context) ([]Message, error) {
	reply, err := q.client.Do(ctx, q.client.B().Xautoclaim().Key(streamKey).Group(groupName).Consumer(q.consumer).
		MinIdleTime("60000").Start("0-0").Count(100).Build()).ToArray()
	if err != nil {
		return nil, q.repair(ctx, fmt.Errorf("reclaim messages: %w", err))
	}
	// the reply is: next start, messages, deleted ids
	if len(reply) < 2 {
		return nil, fmt.Errorf("reclaim messages: unexpected reply of %d parts", len(reply))
	}
	entries, err := reply[1].AsXRange()
	if err != nil {
		return nil, fmt.Errorf("reclaim messages: %w", err)
	}
	return toMessages(entries), nil
}
