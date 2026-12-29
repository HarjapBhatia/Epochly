package worker

import "testing"

func TestHostLimit(t *testing.T) {
	l := NewHostLimit()
	var releases []func()
	for i := range maxPerHost {
		release, ok := l.TryAcquire(hostOf("http://Example.com:8080/a"))
		if !ok {
			t.Fatalf("call %d refused", i+1)
		}
		releases = append(releases, release)
	}

	if _, ok := l.TryAcquire(hostOf("https://example.com/b")); ok {
		t.Error("a sixth call to the same host was allowed")
	}
	other, ok := l.TryAcquire(hostOf("http://other.com/"))
	if !ok {
		t.Error("another host was refused")
	}

	releases[0]()
	again, ok := l.TryAcquire(hostOf("http://example.com/"))
	if !ok {
		t.Fatal("a freed place was not reused")
	}

	for _, release := range append(releases[1:], again, other) {
		release()
	}
	if len(l.hosts) != 0 {
		t.Errorf("%d hosts remembered after all calls ended, want 0", len(l.hosts))
	}
}
