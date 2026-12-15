package http

import (
	"fmt"
	"net/netip"
	"strings"
	"sync"
	"time"
)

// Limits are owned by the platform operator (controller flags), never by a
// namespace user: they protect a controller shared by every namespace.
type Limits struct {
	// MaxResponseBytes bounds one response body, after decompression.
	MaxResponseBytes int64
	// CELCostLimit bounds one evaluation of the releases expression.
	CELCostLimit uint64
	// MaxConcurrentFetches bounds fetches in flight (memory: a 4 MiB body
	// decodes to roughly 40 MB).
	MaxConcurrentFetches int
	// AllowedCIDRs open internal ranges the address rules refuse by default.
	// They never open loopback, link-local or the cloud metadata addresses.
	AllowedCIDRs []netip.Prefix
}

// DefaultLimits are the flag defaults.
func DefaultLimits() Limits {
	return Limits{MaxResponseBytes: 4 << 20, CELCostLimit: 1_000_000, MaxConcurrentFetches: 2}
}

// evalDeadline bounds the wall-clock time of one evaluation. The cost limit
// alone is not enough: a quadratic expression over 20,000 items stays under it
// for seconds.
const evalDeadline = time.Second

var (
	limitsMu  sync.RWMutex
	curLimits = DefaultLimits()
	curSem    = make(chan struct{}, curLimits.MaxConcurrentFetches)
)

// Configure sets the process-wide limits. Call it before the manager starts.
func Configure(l Limits) {
	d := DefaultLimits()
	if l.MaxResponseBytes <= 0 {
		l.MaxResponseBytes = d.MaxResponseBytes
	}
	if l.CELCostLimit == 0 {
		l.CELCostLimit = d.CELCostLimit
	}
	if l.MaxConcurrentFetches <= 0 {
		l.MaxConcurrentFetches = d.MaxConcurrentFetches
	}
	limitsMu.Lock()
	defer limitsMu.Unlock()
	curLimits = l
	curSem = make(chan struct{}, l.MaxConcurrentFetches)
}

func limitsAndSem() (Limits, chan struct{}) {
	limitsMu.RLock()
	defer limitsMu.RUnlock()
	return curLimits, curSem
}

// ParseCIDRs parses the --http-allowed-cidrs value: a comma-separated list.
func ParseCIDRs(csv string) ([]netip.Prefix, error) {
	var out []netip.Prefix
	for _, part := range strings.Split(csv, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		p, err := netip.ParsePrefix(part)
		if err != nil {
			return nil, fmt.Errorf("invalid CIDR %q: %w", part, err)
		}
		out = append(out, p.Masked())
	}
	return out, nil
}

func formatBytes(n int64) string {
	switch {
	case n >= 1<<20 && n%(1<<20) == 0:
		return fmt.Sprintf("%d MiB", n>>20)
	case n >= 1<<10 && n%(1<<10) == 0:
		return fmt.Sprintf("%d KiB", n>>10)
	}
	return fmt.Sprintf("%d bytes", n)
}

const (
	schemeHTTP  = "http"
	schemeHTTPS = "https"
)

const (
	kindSemver    = "semver"
	kindNumerical = "numerical"
)
