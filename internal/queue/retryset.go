package queue

import (
	"context"
	"fmt"
	"time"
)

// RetryAt keeps a run aside until the given time. Adding the same run twice is harmless.
func (q *Queue) RetryAt(ctx context.Context, runID string, at time.Time) error {
	// scores are whole milliseconds; round up so a run is never early
	score := float64(at.Add(time.Millisecond).UnixMilli())
	err := q.client.Do(ctx, q.client.B().Zadd().Key(retriesKey).ScoreMember().ScoreMember(score, runID).Build()).Error()
	if err != nil {
		return fmt.Errorf("schedule retry: %w", err)
	}
	return nil
}
