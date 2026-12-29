package scheduler

import "context"

// claim creates runs for everything that is due.
func (s *Scheduler) claim(ctx context.Context) {
	drain(ctx, "claim due jobs", func(ctx context.Context) (int, error) {
		n, err := s.store.ClaimDue(ctx, batchSize)
		if n > 0 {
			select {
			case s.wake <- struct{}{}: // send them now, not at the next tick
			default:
			}
		}
		return n, err
	})
}
