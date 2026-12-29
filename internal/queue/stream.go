// Package queue carries run ids from schedulers to workers through Valkey.
// Postgres stays the truth: if Valkey loses a message, the scheduler's sweeper sends it again.
package queue

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/valkey-io/valkey-go"
)

const (
	streamKey  = "runs"
	groupName  = "workers"
	retriesKey = "retries"
	deadKey    = "dead"

	maxStreamLen = "100000" // Valkey drops older entries, so memory can't grow forever
	maxDeadLen   = 10000
	sendTimeout  = 3 * time.Second
)

// Message is one run to execute. Ack it by ID once the outcome is saved.
type Message struct {
	ID    string
	RunID string
}

type Queue struct {
	client   valkey.Client
	consumer string
}

// Connect opens the connection that the queue shares with other parts of a program. Close it at the end.
func Connect(addr string) (valkey.Client, error) {
	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{addr}, DisableCache: true})
	if err != nil {
		return nil, fmt.Errorf("connect to valkey: %w", err)
	}
	return client, nil
}

func New(ctx context.Context, client valkey.Client) (*Queue, error) {
	host, err := os.Hostname()
	if err != nil {
		return nil, fmt.Errorf("consumer name: %w", err)
	}
	// shortcut: names of stopped workers stay in the group, remove them when XINFO CONSUMERS gets long
	q := &Queue{client: client, consumer: fmt.Sprintf("%s-%d", host, os.Getpid())}
	if err := q.createGroup(ctx); err != nil {
		return nil, err
	}
	return q, nil
}

// createGroup starts at 0, the beginning, so messages sent before the first worker started are not skipped.
func (q *Queue) createGroup(ctx context.Context) error {
	err := q.client.Do(ctx, q.client.B().XgroupCreate().Key(streamKey).Group(groupName).Id("0").Mkstream().Build()).Error()
	if err != nil && !strings.HasPrefix(err.Error(), "BUSYGROUP") { // it already exists
		return fmt.Errorf("create consumer group: %w", err)
	}
	return nil
}

func (q *Queue) Send(ctx context.Context, runIDs []string) error {
	ctx, cancel := context.WithTimeout(ctx, sendTimeout)
	defer cancel()
	cmds := make(valkey.Commands, 0, len(runIDs))
	for _, id := range runIDs {
		cmds = append(cmds, q.client.B().Xadd().Key(streamKey).Maxlen().Almost().Threshold(maxStreamLen).
			Id("*").FieldValue().FieldValue("run_id", id).Build())
	}
	return q.doAll(ctx, "send runs", cmds)
}

// Read waits up to 2 seconds for new messages.
func (q *Queue) Read(ctx context.Context) ([]Message, error) {
	streams, err := q.client.Do(ctx, q.client.B().Xreadgroup().Group(groupName, q.consumer).
		Count(10).Block(2000).Streams().Key(streamKey).Id(">").Build()).AsXRead()
	if valkey.IsValkeyNil(err) {
		return nil, nil
	}
	if err != nil {
		return nil, q.repair(ctx, fmt.Errorf("read messages: %w", err))
	}
	return toMessages(streams[streamKey]), nil
}

func (q *Queue) Ack(ctx context.Context, messageID string) error {
	if err := q.client.Do(ctx, q.client.B().Xack().Key(streamKey).Group(groupName).Id(messageID).Build()).Error(); err != nil {
		return fmt.Errorf("ack message: %w", err)
	}
	return nil
}

// Bury adds runs that used up their attempts to the dead list, newest first.
func (q *Queue) Bury(ctx context.Context, runIDs []string) error {
	ctx, cancel := context.WithTimeout(ctx, sendTimeout)
	defer cancel()
	return q.doAll(ctx, "add to dead list", valkey.Commands{
		q.client.B().Lpush().Key(deadKey).Element(runIDs...).Build(),
		q.client.B().Ltrim().Key(deadKey).Start(0).Stop(maxDeadLen - 1).Build(),
	})
}

func (q *Queue) doAll(ctx context.Context, what string, cmds valkey.Commands) error {
	for _, resp := range q.client.DoMulti(ctx, cmds...) {
		if err := resp.Error(); err != nil {
			return fmt.Errorf("%s: %w", what, err)
		}
	}
	return nil
}

// repair recreates the group if Valkey lost its data while we were running.
func (q *Queue) repair(ctx context.Context, err error) error {
	if strings.Contains(err.Error(), "NOGROUP") {
		if groupErr := q.createGroup(ctx); groupErr != nil {
			return groupErr
		}
	}
	return err
}

func toMessages(entries []valkey.XRangeEntry) []Message {
	messages := make([]Message, 0, len(entries))
	for _, e := range entries {
		messages = append(messages, Message{ID: e.ID, RunID: e.FieldValues["run_id"]})
	}
	return messages
}
