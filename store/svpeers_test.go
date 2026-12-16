package store

import (
	"errors"
	"math"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func validSVPeer() SVPeer {
	return SVPeer{
		Addr:      "203.0.113.7:8333",
		Network:   "mainnet",
		Source:    SVPeerSourceGossip,
		State:     SVPeerStateUnverified,
		FirstSeen: time.Now(),
	}
}

func TestSVPeerValidate(t *testing.T) {
	if err := validSVPeer().Validate(); err != nil {
		t.Fatalf("valid peer rejected: %v", err)
	}
	cases := map[string]func(p *SVPeer){
		"addr without port":   func(p *SVPeer) { p.Addr = "203.0.113.7" },
		"empty addr":          func(p *SVPeer) { p.Addr = "" },
		"empty network":       func(p *SVPeer) { p.Network = "" },
		"unknown state":       func(p *SVPeer) { p.State = "sleepy" },
		"unknown source":      func(p *SVPeer) { p.Source = "rumor" },
		"services overflow":   func(p *SVPeer) { p.Services = math.MaxInt64 + 1 },
		"negative failures":   func(p *SVPeer) { p.ConsecutiveFailures = -1 },
		"failures overflow":   func(p *SVPeer) { p.ConsecutiveFailures = math.MaxInt32 + 1 },
		"negative latency ms": func(p *SVPeer) { p.HandshakeLatencyMs = -1 },
		"invalid utf8 UA":     func(p *SVPeer) { p.UserAgent = "/Bitcoin\xffSV/" },
		"NUL UA":              func(p *SVPeer) { p.UserAgent = "/Bitcoin\x00SV/" },
		"port zero":           func(p *SVPeer) { p.Addr = "203.0.113.7:0" },
		"port not a number":   func(p *SVPeer) { p.Addr = "203.0.113.7:abc" },
		"port out of range":   func(p *SVPeer) { p.Addr = "203.0.113.7:99999" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			p := validSVPeer()
			mutate(&p)
			if err := p.Validate(); !errors.Is(err, ErrInvalidSVPeer) {
				t.Fatalf("Validate() = %v, want ErrInvalidSVPeer", err)
			}
		})
	}
}

func TestSanitizeUserAgent(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "invalid utf8 byte becomes the replacement rune",
			in:   "/Bitcoin\xffSV/",
			want: "/Bitcoin�SV/",
		},
		{
			name: "NUL byte is stripped",
			in:   "/Bitcoin\x00SV/",
			want: "/BitcoinSV/",
		},
		{
			// 255 ASCII bytes followed by a 3-byte rune straddling the
			// 256-byte cap: truncation must back up to the rune's start
			// instead of splitting it, which would leave invalid UTF-8.
			name: "truncates on a rune boundary at the 256-byte cap",
			in:   strings.Repeat("a", 255) + "€" + "tail",
			want: strings.Repeat("a", 255),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := SanitizeUserAgent(tc.in)
			if got != tc.want {
				t.Errorf("SanitizeUserAgent(%q) = %q, want %q", tc.in, got, tc.want)
			}
			if !utf8.ValidString(got) {
				t.Errorf("SanitizeUserAgent(%q) = %q is not valid UTF-8", tc.in, got)
			}
			if len(got) > maxUserAgentLen {
				t.Errorf("SanitizeUserAgent(%q) = %d bytes, want <= %d", tc.in, len(got), maxUserAgentLen)
			}
		})
	}
}

func TestUnixMilliHelpers(t *testing.T) {
	if got := UnixMilliOrZero(time.Time{}); got != 0 {
		t.Errorf("UnixMilliOrZero(zero) = %d, want 0", got)
	}
	if got := TimeFromUnixMilli(0); !got.IsZero() {
		t.Errorf("TimeFromUnixMilli(0) = %v, want zero", got)
	}
	ts := time.Date(2026, 12, 15, 10, 0, 0, 123_000_000, time.UTC)
	if got := TimeFromUnixMilli(UnixMilliOrZero(ts)); !got.Equal(ts) {
		t.Errorf("round trip = %v, want %v", got, ts)
	}
}
