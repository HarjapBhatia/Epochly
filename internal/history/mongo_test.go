//go:build integration

package history

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.mongodb.org/mongo-driver/v2/bson"

	"epochly/internal/executor"
)

func startMongo(t *testing.T) *Mongo {
	t.Helper()
	container, err := testcontainers.Run(t.Context(), "mongo:8.3.18",
		testcontainers.WithExposedPorts("27017/tcp"),
		testcontainers.WithCmd("mongod", "--bind_ip_all", "--wiredTigerCacheSizeGB", "0.25"),
		testcontainers.WithWaitStrategy(wait.ForLog("Waiting for connections"), wait.ForListeningPort("27017/tcp")))
	testcontainers.CleanupContainer(t, container)
	if err != nil {
		t.Fatalf("start mongodb: %v", err)
	}
	addr, err := container.PortEndpoint(t.Context(), "27017/tcp", "mongodb")
	if err != nil {
		t.Fatal(err)
	}
	m, err := New(addr + "/?directConnection=true")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	return m
}

func TestHistory(t *testing.T) {
	m := startMongo(t)
	ctx := t.Context()
	m.KeepIndexes(ctx)
	m.KeepIndexes(ctx) // a second worker does the same

	// 5 runs of one job, one minute apart, and one run of another user
	task := testTask()
	first := task.StartedAt
	for i := range 5 {
		task.Run.ID = fmt.Sprintf("run-%d", i)
		task.StartedAt = first.Add(time.Duration(i) * time.Minute)
		if err := m.Record(ctx, task, executor.Result{StatusCode: 200, Body: []byte("hello")}, time.Second); err != nil {
			t.Fatal(err)
		}
	}
	task.UserID, task.Run.ID = "user-2", "run-x"
	if err := m.Record(ctx, task, executor.Result{Error: "timed out", ErrorKind: "timeout"}, time.Second); err != nil {
		t.Fatal(err)
	}

	t.Run("pages, newest first", func(t *testing.T) {
		var got []string
		var before time.Time
		for {
			page, err := m.JobAttempts(ctx, "user-1", "job-1", before, 2)
			if err != nil {
				t.Fatal(err)
			}
			if len(page) == 0 {
				break
			}
			for _, a := range page {
				got = append(got, a.RunID)
				if a.Response.BodyPreview != "" {
					t.Error("a list must not load bodies")
				}
			}
			before = page[len(page)-1].StartedAt
		}
		if want := "[run-4 run-3 run-2 run-1 run-0]"; fmt.Sprint(got) != want {
			t.Errorf("got %v, want %s", got, want)
		}
	})

	t.Run("one run, with its body", func(t *testing.T) {
		got, err := m.RunAttempts(ctx, "user-1", "run-3")
		if err != nil || len(got) != 1 || got[0].Response.BodyPreview != "hello" || !got[0].StartedAt.Equal(first.Add(3*time.Minute)) {
			t.Errorf("got %+v, %v", got, err)
		}
	})

	t.Run("other users see nothing", func(t *testing.T) {
		if got, err := m.RunAttempts(ctx, "user-2", "run-3"); err != nil || len(got) != 0 {
			t.Errorf("run: %v, %v", got, err)
		}
		got, err := m.JobAttempts(ctx, "user-2", "job-1", time.Time{}, 50)
		if err != nil || len(got) != 1 || got[0].RunID != "run-x" || *got[0].Error.Kind != "timeout" || got[0].Response != nil {
			t.Errorf("job: %+v, %v", got, err)
		}
	})

	t.Run("indexes", func(t *testing.T) {
		specs, err := m.attempts.Indexes().ListSpecifications(ctx)
		if err != nil {
			t.Fatal(err)
		}
		expires := false
		for _, s := range specs {
			expires = expires || s.ExpireAfterSeconds != nil && *s.ExpireAfterSeconds == 30*24*60*60
		}
		if len(specs) != 4 || !expires { // MongoDB always adds one on _id
			t.Errorf("%d indexes, one expires after 30 days: %v", len(specs), expires)
		}

		var plan bson.M
		err = m.attempts.Database().RunCommand(ctx, bson.D{{Key: "explain", Value: bson.D{
			{Key: "find", Value: collection},
			{Key: "filter", Value: bson.D{{Key: "job_id", Value: "job-1"}, {Key: "user_id", Value: "user-1"}}},
			{Key: "sort", Value: bson.D{{Key: "started_at", Value: -1}}},
		}}}).Decode(&plan)
		if err != nil {
			t.Fatal(err)
		}
		winner := fmt.Sprint(plan["queryPlanner"])
		if !strings.Contains(winner, "IXSCAN") || strings.Contains(winner, "COLLSCAN") {
			t.Errorf("the history query does not use the index: %s", winner)
		}
	})
}
