package executor

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"net/url"
	"strings"
	"syscall"
	"time"

	"epochly/internal/domain"
)

var errBlocked = errors.New("this address is not allowed, because it is not on the public internet")

// Guard keeps users from reaching our own network through the calls we make for them (SSRF).
type Guard struct {
	allowed map[string]bool // "host:port", for development only
}

func NewGuard(allowed []string) *Guard {
	g := &Guard{allowed: map[string]bool{}}
	for _, addr := range allowed {
		g.allowed[strings.ToLower(addr)] = true
	}
	return g
}

// DialContext connects for the HTTP client, also after every redirect. The check happens after the name
// was looked up, on the very address being connected to, so DNS can't give one answer to us and another to the call.
func (g *Guard) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	if !g.allowed[strings.ToLower(addr)] {
		dialer.Control = func(_, address string, _ syscall.RawConn) error {
			to, err := netip.ParseAddrPort(address)
			if err != nil || !isPublic(to.Addr()) {
				return errBlocked
			}
			return nil
		}
	}
	return dialer.DialContext(ctx, network, addr)
}

// CheckURL gives early feedback when a job is saved. It only sees addresses written in the URL itself;
// names are checked by DialContext, because what they point to can change at any time.
func (g *Guard) CheckURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return nil // reported by the other checks of a job
	}
	host, port := strings.ToLower(strings.TrimSuffix(u.Hostname(), ".")), u.Port()
	if port == "" {
		port = map[string]string{"http": "80", "https": "443"}[u.Scheme]
	}
	if g.allowed[net.JoinHostPort(host, port)] {
		return nil
	}
	ip, err := netip.ParseAddr(host)
	if host == "localhost" || strings.HasSuffix(host, ".localhost") || err == nil && !isPublic(ip) {
		return &domain.ValidationError{Field: "target.url", Err: domain.ErrInternalAddress}
	}
	return nil
}

// reserved ranges that Go has no method for
var reserved = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"), // inside providers' networks; some clouds keep their metadata here
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"),
	// these two carry an IPv4 address inside, which could be an internal one
	netip.MustParsePrefix("2001::/32"),
	netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("2001:db8::/32"),
}

var publicIPv6 = netip.MustParsePrefix("2000::/3") // everything else in IPv6 is not for the internet

func isPublic(ip netip.Addr) bool {
	ip = ip.Unmap() // ::ffff:127.0.0.1 is 127.0.0.1
	if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsMulticast() || ip.IsUnspecified() {
		return false
	}
	if ip.Is6() && !publicIPv6.Contains(ip.WithZone("")) {
		return false
	}
	for _, r := range reserved {
		if r.Contains(ip.WithZone("")) {
			return false
		}
	}
	return true
}
