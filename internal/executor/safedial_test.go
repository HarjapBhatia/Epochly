package executor

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"

	"epochly/internal/domain"
)

func TestIsPublic(t *testing.T) {
	for addr, want := range map[string]bool{
		"8.8.8.8": true, "1.1.1.1": true, "172.32.0.1": true, "2606:4700:4700::1111": true,
		"127.0.0.1": false, "127.8.8.8": false, "::1": false, "0.0.0.0": false, "::": false,
		"10.1.2.3": false, "172.16.0.1": false, "192.168.1.1": false, "fd00::1": false,
		"169.254.169.254": false, "fe80::1": false, "fe80::1%eth0": false, "fd00:ec2::254": false,
		"224.0.0.1": false, "ff02::1": false, "255.255.255.255": false,
		"100.100.100.200": false, "0.1.2.3": false, "240.0.0.1": false,
		"::ffff:127.0.0.1": false, "::ffff:169.254.169.254": false,
		"64:ff9b::7f00:1": false, "2002:7f00:1::": false, "::7f00:1": false,
	} {
		if got := isPublic(netip.MustParseAddr(addr)); got != want {
			t.Errorf("isPublic(%s) = %v, want %v", addr, got, want)
		}
	}
}

func TestCheckURL(t *testing.T) {
	g := NewGuard([]string{"target:9000", "localhost:9000"})
	for url, ok := range map[string]bool{
		"https://example.com/": true, "http://8.8.8.8/": true, "http://target:9000/ok": true, "http://LOCALHOST:9000/": true,
		"http://169.254.169.254/latest/meta-data/": false, "http://localhost/": false, "http://localhost:5432/": false,
		"http://localhost./": false, "http://a.localhost/": false, "http://[::1]:80/": false, "http://[::ffff:10.0.0.1]/": false, "https://10.0.0.5/": false,
	} {
		err := g.CheckURL(url)
		if (err == nil) != ok || err != nil && !errors.Is(err, domain.ErrInternalAddress) {
			t.Errorf("CheckURL(%s) = %v, want allowed = %v", url, err, ok)
		}
	}
}

func TestInternalAddressesAreNotCalled(t *testing.T) {
	var secret *httptest.Server
	reached := false
	secret = httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { reached = true }))
	defer secret.Close()
	port := secret.URL[strings.LastIndex(secret.URL, ":"):]
	redirect := httptest.NewServer(http.RedirectHandler(secret.URL, http.StatusFound))
	defer redirect.Close()

	h := NewHTTP(NewGuard([]string{redirect.Listener.Addr().String()}))
	for name, url := range map[string]string{
		"address":                       secret.URL,
		"name":                          "http://localhost" + port,
		"redirect from an allowed host": redirect.URL,
	} {
		r := h.Call(context.Background(), testRun, 1, domain.HTTPTarget{Method: "GET", URL: url, Timeout: 5 * time.Second}, "s")
		if reached || r.Outcome != Permanent || r.ErrorKind != "blocked" || strings.Contains(r.Error, "127.0.0.1") {
			t.Errorf("%s: reached = %v, result %+v", name, reached, r)
		}
	}
}
