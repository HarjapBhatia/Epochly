package queue

import (
	"context"
	"fmt"

	"github.com/valkey-io/valkey-go"
)

// one script runs as one step, so two pumps can never move the same run
var pumpScript = valkey.NewLuaScript(`
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, ARGV[1])
for _, id in ipairs(due) do
	redis.call('XADD', KEYS[2], 'MAXLEN', '~', ARGV[2], '*', 'run_id', id)
	redis.call('ZREM', KEYS[1], id)
end
return due`)

// PumpRetries moves runs whose retry time has come back to the stream and returns their ids, at most limit.
func (q *Queue) PumpRetries(ctx context.Context, limit int) ([]string, error) {
	ids, err := pumpScript.Exec(ctx, q.client, []string{retriesKey, streamKey},
		[]string{fmt.Sprint(limit), maxStreamLen}).AsStrSlice()
	if err != nil {
		return nil, fmt.Errorf("pump retries: %w", err)
	}
	return ids, nil
}
