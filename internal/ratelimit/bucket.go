// Package ratelimit counts in Valkey, so a limit holds for all servers together.
//
// When Valkey is down these functions return an error, and the caller decides what that means:
//   - API requests are allowed (internal/api/middleware.go)
//   - calls to a target server wait (internal/worker/execute.go)
//   - the hourly limit of a user is not checked (internal/worker/execute.go)
package ratelimit

import (
	"context"
	_ "embed"
	"fmt"
	"strconv"
	"time"

	"github.com/valkey-io/valkey-go"
)

const timeout = 500 * time.Millisecond // this runs before every request and call, so it must not hold them up

//go:embed token_bucket.lua
var tokenBucketSource string

var (
	tokenBucket = valkey.NewLuaScript(tokenBucketSource)

	// counts one; returns 0 while within the limit, else the milliseconds until the hour ends and the key with it
	countThisHour = valkey.NewLuaScript(`
local n = redis.call('INCR', KEYS[1])
if n == 1 then
	local now = tonumber(redis.call('TIME')[1])
	redis.call('EXPIREAT', KEYS[1], (math.floor(now / 3600) + 1) * 3600)
end
if n <= tonumber(ARGV[1]) then return 0 end
return math.max(1, redis.call('PTTL', KEYS[1]))`)
)

type Limiter struct {
	client valkey.Client
}

func New(client valkey.Client) *Limiter { return &Limiter{client: client} }

type Decision struct {
	Allowed    bool
	Remaining  int
	RetryAfter time.Duration // set when not allowed
}

// Take takes a token from the bucket at key. The bucket starts full, with capacity tokens.
func (l *Limiter) Take(ctx context.Context, key string, capacity int, perSecond float64) (Decision, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	got, err := tokenBucket.Exec(ctx, l.client, []string{"rl:" + key},
		[]string{strconv.Itoa(capacity), strconv.FormatFloat(perSecond, 'g', -1, 64)}).AsIntSlice()
	if err != nil {
		return Decision{}, fmt.Errorf("take token: %w", err)
	}
	return Decision{Allowed: got[0] == 1, Remaining: int(got[1]), RetryAfter: time.Duration(got[2]) * time.Millisecond}, nil
}

// CountRun counts a run for this clock hour (UTC). Above the user's limit it returns how long the next hour is away.
func (l *Limiter) CountRun(ctx context.Context, userID string, perHour int) (wait time.Duration, err error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ms, err := countThisHour.Exec(ctx, l.client, []string{"rl:runs:" + userID}, []string{strconv.Itoa(perHour)}).AsInt64()
	if err != nil {
		return 0, fmt.Errorf("count run: %w", err)
	}
	return time.Duration(ms) * time.Millisecond, nil
}
