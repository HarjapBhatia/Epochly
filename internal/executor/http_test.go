package executor

import (
	"context"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	neturl "net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"epochly/internal/domain"
)

var testRun = domain.Run{ID: "run-1", ScheduledFor: time.Date(2026, 12, 30, 3, 30, 0, 0, time.UTC)}

func call(url string, timeout time.Duration) Result {
	var host string
	if u, err := neturl.Parse(url); err == nil {
		host = u.Host // test servers are on 127.0.0.1, which is blocked otherwise
	}
	return NewHTTP(NewGuard([]string{host})).Call(context.Background(), testRun, 2, domain.HTTPTarget{
		Method:  "POST",
		URL:     url,
		Body:    "hello",
		Timeout: timeout,
		Headers: map[string]string{"X-Mine": "yes", "epochly-run-id": "forged", "epochly-signature": "forged"},
	}, "epsig_test")
}

func TestCallSendsRequest(t *testing.T) {
	var got *http.Request
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.ParseForm()
		got = r
		w.Write([]byte(strings.Repeat("x", 1024*1024))) // far more than we read
	}))
	defer srv.Close()

	if r := call(srv.URL, 5*time.Second); r.Outcome != Success || r.StatusCode != 200 || r.Error != "" {
		t.Fatalf("result = %+v", r)
	}
	if r := call(srv.URL, 5*time.Second); len(r.Body) != 64*1024 || r.Headers.Get("Content-Type") == "" {
		t.Errorf("kept %d bytes and headers %v, want 64 KB and the headers", len(r.Body), r.Headers)
	}
	want := map[string]string{
		"X-Mine":                "yes",
		"Epochly-Run-Id":        "run-1", // not the forged one
		"Epochly-Attempt":       "2",
		"Epochly-Scheduled-For": "2026-12-30T03:30:00Z",
		"User-Agent":            "Epochly/1.0",
	}
	for name, value := range want {
		if v := got.Header.Values(name); len(v) != 1 || v[0] != value {
			t.Errorf("header %s = %q, want %q", name, v, value)
		}
	}
	if ts := got.Header.Get("Epochly-Timestamp"); got.Header.Get("Epochly-Signature") != Sign("epsig_test", "run-1", ts, "hello") {
		t.Errorf("signature %q with timestamp %q", got.Header.Values("Epochly-Signature"), ts)
	}
	if got.Method != "POST" || got.ContentLength != 5 {
		t.Errorf("got %s with %d bytes", got.Method, got.ContentLength)
	}
}

// the expected value was made with: printf 'run-1.1798601400.hello' | openssl dgst -sha256 -hmac epsig_test
func TestSign(t *testing.T) {
	if got := Sign("epsig_test", "run-1", "1798601400", "hello"); got != "v1=80789191d81d5ed313b8fa350761507de038d4a4f89b158f9f554ad3e6a746e4" {
		t.Error(got)
	}
}

func TestCallTimesOut(t *testing.T) {
	stop := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(200)
		w.(http.Flusher).Flush() // answers at once, then never finishes the body
		<-stop
	}))
	defer srv.Close()
	defer close(stop)

	r := call(srv.URL, 100*time.Millisecond)
	if r.Outcome != Temporary || r.Error != "timed out after 100ms" {
		t.Errorf("result = %+v", r)
	}
}

func TestCallHidesAddressInErrors(t *testing.T) {
	srv := httptest.NewServer(nil)
	srv.Close() // nothing listens here any more

	r := call(srv.URL+"/?token=secret", time.Second)
	if r.Outcome != Temporary || r.Error == "" || strings.Contains(r.Error, "secret") {
		t.Errorf("result = %+v", r)
	}
}

func TestCallLimitsRedirects(t *testing.T) {
	// /3 redirects to /2, then /1, then /0, which answers
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n, _ := strconv.Atoi(r.URL.Path[1:]); n > 0 {
			http.Redirect(w, r, "/"+strconv.Itoa(n-1), http.StatusFound)
		}
	}))
	defer srv.Close()

	if r := call(srv.URL+"/3", time.Second); r.Outcome != Success {
		t.Errorf("3 redirects: %+v", r)
	}
	if r := call(srv.URL+"/4", time.Second); r.Outcome == Success {
		t.Errorf("4 redirects should fail: %+v", r)
	}
}

func TestClassify(t *testing.T) {
	for status, want := range map[int]Outcome{
		200: Success, 204: Success,
		304: Permanent, 400: Permanent, 401: Permanent, 404: Permanent,
		408: Temporary, 429: Temporary, 500: Temporary, 503: Temporary,
	} {
		if got := classify(status); got != want {
			t.Errorf("classify(%d) = %s, want %s", status, got, want)
		}
	}
}

func TestRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 30, 3, 30, 0, 0, time.UTC)
	for header, want := range map[string]time.Duration{
		"":                              0,
		"5":                             5 * time.Second,
		"-5":                            0,
		"soon":                          0,
		"999999999999":                  24 * time.Hour,
		"Wed, 30 Dec 2026 03:31:00 GMT": time.Minute,
		"Wed, 30 Dec 2026 03:00:00 GMT": 0,
	} {
		if got := retryAfter(header, now); got != want {
			t.Errorf("retryAfter(%q) = %v, want %v", header, got, want)
		}
	}
}

func TestErrorKind(t *testing.T) {
	refused := httptest.NewServer(nil)
	refused.Close()
	badCert := httptest.NewTLSServer(nil) // signed by nobody we trust
	badCert.Config.ErrorLog = log.New(io.Discard, "", 0)
	defer badCert.Close()
	stop := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-stop }))
	defer slow.Close()
	defer close(stop)

	for url, want := range map[string]string{
		refused.URL:               "refused",
		badCert.URL:               "tls",
		slow.URL:                  "timeout",
		"http://nowhere.invalid/": "dns",
	} {
		timeout := 10 * time.Second // enough for a slow first TLS connection
		if want == "timeout" {
			timeout = 300 * time.Millisecond
		}
		if r := call(url, timeout); r.ErrorKind != want {
			t.Errorf("%s: kind %q (%s), want %q", url, r.ErrorKind, r.Error, want)
		}
	}
}
