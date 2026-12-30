//go:build integration

package integration

import (
	"errors"
	"strings"
	"testing"
	"time"

	"epochly/internal/clock"
	"epochly/internal/domain"
	"epochly/internal/store/postgres"
)

func TestKeysAndTenants(t *testing.T) {
	ctx := t.Context()
	pool := connect(t, startPostgres(t))
	keys, jobs, runs := postgres.NewKeyRepo(pool), postgres.NewJobRepo(pool), postgres.NewRunRepo(pool)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	gone := func(what string, err error) {
		t.Helper()
		if !errors.Is(err, domain.ErrNotFound) {
			t.Errorf("%s: got %v, want not found", what, err)
		}
	}

	alice, err := keys.SaveUser(ctx, "alice@example.com")
	must(err)
	again, err := keys.SaveUser(ctx, "alice@example.com")
	must(err)
	bob, err := keys.SaveUser(ctx, "bob@example.com")
	must(err)
	if alice != again || alice == bob {
		t.Fatalf("users: %s, %s, %s", alice, again, bob)
	}

	saved, key, err := keys.Create(ctx, alice)
	must(err)
	if owner, err := keys.Owner(ctx, key); owner != alice || err != nil {
		t.Errorf("owner = %s, %v", owner, err)
	}
	_, err = keys.Owner(ctx, key[:len(key)-3]+"zzz") // same prefix, so its row is found
	gone("almost the right key", err)
	_, err = keys.Revoke(ctx, bob, saved.ID)
	gone("bob revokes alice's key", err)
	_, err = keys.Revoke(ctx, alice, saved.ID)
	must(err)
	_, err = keys.Owner(ctx, key)
	gone("revoked key", err)
	if list, err := keys.List(ctx, alice); err != nil || len(list) != 1 || list[0].RevokedAt == nil {
		t.Errorf("list: %+v, %v", list, err)
	}

	job, err := domain.NewJob(alice, domain.JobInput{
		Name:     "a",
		Schedule: domain.ScheduleInput{Kind: "cron", Expr: "0 9 * * *", Timezone: "UTC"},
		Target:   domain.HTTPTarget{Method: "GET", URL: "https://example.com/", Timeout: time.Second},
		Retry:    domain.RetryPolicy{MaxAttempts: 1, BaseDelay: time.Second, MaxDelay: time.Second},
		Overlap:  domain.OverlapSkip, Missed: domain.MissedSkip,
	}, clock.RealClock{})
	must(err)
	job, err = jobs.Create(ctx, job)
	must(err)
	second, err := jobs.Create(ctx, job)
	must(err)
	if !strings.HasPrefix(job.SigningSecret, "epsig_") || len(job.SigningSecret) != 70 || job.SigningSecret == second.SigningSecret {
		t.Errorf("secrets %q and %q", job.SigningSecret, second.SigningSecret)
	}

	// everything bob could try with the id of alice's job
	_, err = jobs.Get(ctx, bob, job.ID)
	gone("get", err)
	_, err = jobs.SetStatus(ctx, bob, job.ID, domain.JobDeleted, time.Time{})
	gone("delete", err)
	_, err = jobs.RotateSecret(ctx, bob, job.ID)
	gone("rotate", err)
	_, err = runs.CreateNow(ctx, bob, job.ID)
	if err == nil {
		t.Error("bob started alice's job")
	}
	stolen := *job
	stolen.UserID = bob
	_, err = jobs.Update(ctx, &stolen)
	gone("update", err)
	if list, err := jobs.List(ctx, bob, "", 10); err != nil || len(list) != 0 {
		t.Errorf("bob's list: %v, %v", list, err)
	}

	rotated, err := jobs.RotateSecret(ctx, alice, job.ID)
	must(err)
	settings, err := jobs.CallSettings(ctx, job.ID)
	must(err)
	// a higher version, or workers would go on using the old secret from their cache
	if rotated.SigningSecret == job.SigningSecret || rotated.Version != job.Version+1 || settings.SigningSecret != rotated.SigningSecret {
		t.Errorf("rotated %q version %d, worker gets %q", rotated.SigningSecret, rotated.Version, settings.SigningSecret)
	}
}
