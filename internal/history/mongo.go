// Package history keeps the details of every attempt in MongoDB for 30 days.
// Postgres stays the truth about a run's status: losing something here is allowed.
package history

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"epochly/internal/domain"
	"epochly/internal/executor"
)

const (
	database     = "epochly"
	collection   = "attempts"
	keepSeconds  = 30 * 24 * 60 * 60
	writeTimeout = 2 * time.Second
	readTimeout  = 5 * time.Second
	indexRetry   = 30 * time.Second
)

// Attempt is one call to a target. Its fields are both the stored document and the API's answer.
type Attempt struct {
	RunID        string    `bson:"run_id" json:"run_id"`
	JobID        string    `bson:"job_id" json:"job_id"`
	UserID       string    `bson:"user_id" json:"-"`
	Attempt      int       `bson:"attempt" json:"attempt"`
	ScheduledFor time.Time `bson:"scheduled_for" json:"scheduled_for"`
	StartedAt    time.Time `bson:"started_at" json:"started_at"`
	FinishedAt   time.Time `bson:"finished_at" json:"finished_at"`
	DurationMS   int64     `bson:"duration_ms" json:"duration_ms"`
	LagMS        int64     `bson:"lag_ms" json:"lag_ms"`
	Request      Request   `bson:"request" json:"request"`
	Response     *Response `bson:"response" json:"response"` // null when there was no answer
	Error        *Error    `bson:"error" json:"error"`       // null on success
	CreatedAt    time.Time `bson:"created_at" json:"-"`
}

type Request struct {
	Method      string   `bson:"method" json:"method"`
	URL         string   `bson:"url" json:"url"`
	HeaderNames []string `bson:"header_names" json:"header_names"` // never the values: they often hold passwords
}

type Response struct {
	StatusCode  int                 `bson:"status_code" json:"status_code"`
	Headers     map[string][]string `bson:"headers" json:"headers"`
	BodyPreview string              `bson:"body_preview" json:"body_preview,omitempty"` // only in a run's attempts, not in lists
}

type Error struct {
	Kind    *string `bson:"kind" json:"kind"` // timeout, dns, refused, tls, or null for anything else
	Message string  `bson:"message" json:"message"`
}

type Mongo struct {
	client   *mongo.Client
	attempts *mongo.Collection
}

// New does not contact MongoDB yet, so a program can start while it is down.
func New(uri string) (*Mongo, error) {
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		return nil, fmt.Errorf("mongodb config: %w", err)
	}
	// majority: an attempt that was saved survives the loss of the primary
	attempts := client.Database(database).Collection(collection, options.Collection().SetWriteConcern(writeconcern.Majority()))
	return &Mongo{client: client, attempts: attempts}, nil
}

func (m *Mongo) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), writeTimeout)
	defer cancel()
	if err := m.client.Disconnect(ctx); err != nil {
		slog.Warn("close mongodb", "error", err)
	}
}

// KeepIndexes creates the indexes, and tries again until it works or ctx ends.
// Without the expiry index the history would grow forever.
func (m *Mongo) KeepIndexes(ctx context.Context) {
	for {
		err := m.createIndexes(ctx)
		if err == nil || ctx.Err() != nil {
			return
		}
		slog.Warn("create history indexes, trying again", "in", indexRetry, "error", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(indexRetry):
		}
	}
}

func (m *Mongo) createIndexes(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	// creating an index that exists does nothing
	_, err := m.attempts.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{Keys: bson.D{{Key: "job_id", Value: 1}, {Key: "started_at", Value: -1}}},
		{Keys: bson.D{{Key: "run_id", Value: 1}}},
		{Keys: bson.D{{Key: "created_at", Value: 1}}, Options: options.Index().SetExpireAfterSeconds(keepSeconds)},
	})
	return err
}

// Record saves one attempt. An error must never change what happens to the run.
func (m *Mongo) Record(ctx context.Context, task domain.Task, result executor.Result, took time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	if _, err := m.attempts.InsertOne(ctx, newAttempt(task, result, took)); err != nil {
		return fmt.Errorf("save attempt: %w", err)
	}
	return nil
}

// JobAttempts returns a user's newest attempts of one job that started before the given time, without bodies.
// shortcut: attempts of one job that started in the same millisecond can be split by a page border
// and then missed, add the document id to the cursor if that ever matters
func (m *Mongo) JobAttempts(ctx context.Context, userID, jobID string, before time.Time, limit int) ([]Attempt, error) {
	filter := bson.D{{Key: "job_id", Value: jobID}, {Key: "user_id", Value: userID}}
	if !before.IsZero() {
		filter = append(filter, bson.E{Key: "started_at", Value: bson.D{{Key: "$lt", Value: before}}})
	}
	return m.find(ctx, filter, options.Find().
		SetSort(bson.D{{Key: "started_at", Value: -1}}).
		SetLimit(int64(limit)).
		SetProjection(bson.D{{Key: "response.body_preview", Value: 0}}))
}

// RunAttempts returns all attempts of one of the user's runs, first to last, with bodies.
func (m *Mongo) RunAttempts(ctx context.Context, userID, runID string) ([]Attempt, error) {
	filter := bson.D{{Key: "run_id", Value: runID}, {Key: "user_id", Value: userID}}
	return m.find(ctx, filter, options.Find().SetSort(bson.D{{Key: "started_at", Value: 1}}))
}

func (m *Mongo) find(ctx context.Context, filter bson.D, opts *options.FindOptionsBuilder) ([]Attempt, error) {
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	cursor, err := m.attempts.Find(ctx, filter, opts)
	if err != nil {
		return nil, fmt.Errorf("find attempts: %w", err)
	}
	attempts := []Attempt{} // not nil, so an empty list is [] in JSON
	if err := cursor.All(ctx, &attempts); err != nil {
		return nil, fmt.Errorf("read attempts: %w", err)
	}
	return attempts, nil
}

func newAttempt(task domain.Task, result executor.Result, took time.Duration) Attempt {
	names := []string{}
	for name := range task.Target.Headers {
		names = append(names, http.CanonicalHeaderKey(name))
	}
	slices.Sort(names)

	a := Attempt{
		RunID:        task.Run.ID,
		JobID:        task.Run.JobID,
		UserID:       task.UserID,
		Attempt:      task.Attempt,
		ScheduledFor: task.Run.ScheduledFor,
		StartedAt:    task.StartedAt,
		FinishedAt:   task.StartedAt.Add(took),
		DurationMS:   took.Milliseconds(),
		LagMS:        task.StartedAt.Sub(task.Run.ScheduledFor).Milliseconds(),
		Request:      Request{Method: task.Target.Method, URL: hidePassword(task.Target.URL), HeaderNames: names},
		CreatedAt:    time.Now(),
	}
	if result.StatusCode != 0 {
		a.Response = &Response{
			StatusCode:  result.StatusCode,
			Headers:     redact(result.Headers),
			BodyPreview: strings.ToValidUTF8(string(result.Body), "\uFFFD"), // MongoDB text must be valid UTF-8
		}
	}
	if result.Error != "" {
		a.Error = &Error{Message: result.Error}
		if result.ErrorKind != "" {
			a.Error.Kind = &result.ErrorKind
		}
	}
	return a
}

func hidePassword(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return u.Redacted()
}

// redact keeps every header name but hides values that look secret.
func redact(headers http.Header) map[string][]string {
	out := make(map[string][]string, len(headers))
	for name, values := range headers {
		lower := strings.ToLower(name)
		if slices.ContainsFunc([]string{"auth", "cookie", "token", "secret", "key", "password", "session", "signature"},
			func(word string) bool { return strings.Contains(lower, word) }) {
			values = []string{"[redacted]"}
		}
		clean := make([]string, len(values))
		for i, v := range values {
			clean[i] = strings.ToValidUTF8(v, "\uFFFD")
		}
		out[name] = clean
	}
	return out
}
