package api

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"epochly/internal/auth"
	"epochly/internal/clock"
	"epochly/internal/domain"
	"epochly/internal/executor"
)

const devUserID = "00000000-0000-0000-0000-000000000001"

type fakeKeys struct {
	err     error
	revoked string
}

func (f *fakeKeys) UserID(_ context.Context, key string) (string, error) {
	if f.err != nil {
		return "", f.err
	}
	if key != testKey {
		return "", domain.ErrNotFound
	}
	return devUserID, nil
}

func (f *fakeKeys) Create(context.Context, string) (auth.Key, string, error) {
	return auth.Key{ID: jobID, Prefix: "epk_live_abc", CreatedAt: time.Now()}, "epk_live_abcdef", nil
}

func (f *fakeKeys) List(context.Context, string) ([]auth.Key, error) {
	return []auth.Key{{ID: jobID, Prefix: "epk_live_abc"}}, nil
}

func (f *fakeKeys) Revoke(_ context.Context, userID, id string) error {
	if userID != devUserID || id != jobID {
		return domain.ErrNotFound
	}
	f.revoked = id
	return nil
}

func anyURL(string) error { return nil }

func TestKeyEndpoints(t *testing.T) {
	a := newTestAPI(t)
	if out := a.call("POST", "/v1/api-keys", "", 201); out["key"] != "epk_live_abcdef" || out["id"] != jobID {
		t.Errorf("create: %v", out)
	}
	list := a.call("GET", "/v1/api-keys", "", 200)["api_keys"].([]any)
	if key := list[0].(map[string]any); len(list) != 1 || key["prefix"] != "epk_live_abc" || key["key"] != nil {
		t.Errorf("list: %v", list)
	}
	a.call("DELETE", "/v1/api-keys/"+jobID, "", 204)
	a.call("DELETE", "/v1/api-keys/nope", "", 404)
	a.call("DELETE", "/v1/api-keys/01900000-0000-7000-8000-000000000002", "", 404)
}

func TestLoginFailsWhenKeysCantBeChecked(t *testing.T) {
	h := NewHandler(&fakeRepo{}, &fakeRepo{}, &fakeHistory{}, &fakeKeys{err: errors.New("database down")}, &fakeLimiter{}, anyURL, clock.RealClock{})
	req := httptest.NewRequest("GET", "/v1/jobs", nil)
	req.Header.Set("Authorization", "Bearer "+testKey)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 500 { // not 401: the user's key may be fine
		t.Errorf("got %d %s", rec.Code, rec.Body)
	}
}

func TestSigningSecretIsShownOnlyOnce(t *testing.T) {
	a := newTestAPI(t)
	if got := a.call("POST", "/v1/jobs", validJob, 201)["signing_secret"]; got != "secret-1" {
		t.Errorf("create shows %v", got)
	}
	for _, path := range []string{"", "/pause", "/resume"} {
		method := "POST"
		if path == "" {
			method = "GET"
		}
		if got, shown := a.call(method, "/v1/jobs/"+jobID+path, "", 200)["signing_secret"]; shown {
			t.Errorf("%s shows %v", path, got)
		}
	}
	if got := a.call("POST", "/v1/jobs/"+jobID+"/rotate-secret", "", 200)["signing_secret"]; got != "secret-2" {
		t.Errorf("rotate shows %v", got)
	}
	a.call("POST", "/v1/jobs/01900000-0000-7000-8000-000000000002/rotate-secret", "", 404)
}

func TestInternalAddressIsRefused(t *testing.T) {
	a := newTestAPI(t)
	a.call("POST", "/v1/jobs", validJob, 201)
	a.handler = NewHandler(a.repo, a.repo, &fakeHistory{}, &fakeKeys{}, &fakeLimiter{}, executor.NewGuard(nil).CheckURL, a.clock)
	if out := a.call("POST", "/v1/jobs", validJob, 400); errorCode(out) != "validation_failed" {
		t.Errorf("create: %v", out)
	}
	a.call("PATCH", "/v1/jobs/"+jobID, `{"version":1,"target":{"url":"http://169.254.169.254/"}}`, 400)
	a.call("PATCH", "/v1/jobs/"+jobID, `{"version":1,"target":{"url":"https://example.com/"}}`, 200)
}
