package domain

import "time"

const (
	missedGrace = 60 * time.Second // a slot this late is a normal delay, not downtime
	maxCatchUp  = 10               // most runs one job may get for a single period of downtime
)

// DueSlots says which slots should run now, for a job whose next slot was first and is due.
// It also returns the job's next slot after now; ok is false when there is none.
func DueSlots(s Schedule, p MissedRunPolicy, first, now time.Time) (run []time.Time, next time.Time, ok bool) {
	slots := recentSlots(s, first, now)
	last := slots[len(slots)-1]
	next, ok = s.Next(last)

	if p == MissedCatchUp {
		return slots[max(0, len(slots)-maxCatchUp):], next, ok
	}
	for i, slot := range slots {
		if now.Sub(slot) <= missedGrace {
			return slots[i:], next, ok
		}
	}
	if p == MissedFireOnce {
		return []time.Time{last}, next, ok
	}
	return nil, next, ok
}

// recentSlots lists the slots from first up to now, oldest first. After long downtime it returns
// only the newest ones (at least maxCatchUp), so a year offline costs no more than an hour.
func recentSlots(s Schedule, first, now time.Time) []time.Time {
	for window := 2 * missedGrace; ; window *= 2 {
		from := now.Add(-window)
		var slots []time.Time
		reachedFirst := !from.After(first)
		if reachedFirst {
			from, slots = first, []time.Time{first}
		}
		for t, ok := s.Next(from); ok && !t.After(now); t, ok = s.Next(t) {
			slots = append(slots, t)
		}
		if reachedFirst || len(slots) >= maxCatchUp {
			return slots
		}
	}
}
