package auth

import (
	"regexp"
	"testing"
)

func TestKeys(t *testing.T) {
	shape := regexp.MustCompile(`^epk_live_[0-9A-Za-z]{43}$`)
	seen := map[string]bool{}
	for range 1000 {
		key := NewKey()
		if !shape.MatchString(key) || seen[key] {
			t.Fatalf("bad or repeated key %q", key)
		}
		seen[key] = true
	}

	key := NewKey()
	if prefix, ok := Prefix(key); !ok || prefix != key[:17] {
		t.Errorf("Prefix = %q, %v", prefix, ok)
	}
	for _, bad := range []string{"", "epk_live_", key[:51], key + "x", "xxx_live_" + key[9:]} {
		if _, ok := Prefix(bad); ok {
			t.Errorf("%q was accepted as a key", bad)
		}
	}
	if !Matches(key, Hash(key)) || Matches(NewKey(), Hash(key)) || Matches(key, "") {
		t.Error("Matches is wrong")
	}
}
