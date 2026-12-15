// Package http is the HTTP release source: it fetches one JSON document and
// turns it into releases with one CEL expression over the decoded body. The
// reconciler owns everything after that (admission, slices, status).
package http

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/kuberik/release-controller/api/v1alpha1"
	"github.com/kuberik/release-controller/internal/source"
)

// maxCursor is the bound of status.cursor.
const maxCursor = 256

const (
	cursorETag = "etag:"
	cursorHash = "sha256:"
)

// Config is the resolved configuration of one HTTPReleaseSource.
type Config struct {
	URL        string
	Insecure   bool
	Timeout    time.Duration
	Auth       Auth
	TLS        TLS
	Expression string
	Policy     *v1alpha1.OrderPolicy
}

// Source implements source.Source for an HTTP feed.
type Source struct {
	cfg Config
	f   *fetcher
	pol *policy
	prg *program
	sem chan struct{}
}

var (
	_ source.Source        = (*Source)(nil)
	_ source.Identifier    = (*Source)(nil)
	_ source.Fingerprinter = (*Source)(nil)
)

// New builds a Source from a Config with the process-wide limits. A URL, policy
// or expression that cannot be used is an error (the reconciler reports
// ConfigInvalid).
func New(cfg Config) (*Source, error) {
	lim, sem := limitsAndSem()
	u, err := url.Parse(cfg.URL)
	if err != nil || (u.Scheme != schemeHTTPS && u.Scheme != schemeHTTP) || u.Host == "" {
		return nil, errors.New("http: url must be an http(s) URL")
	}
	if u.User != nil {
		return nil, errors.New("http: url must not carry user:password@ (use secretRef)")
	}
	if u.Scheme == schemeHTTP && !cfg.Insecure {
		return nil, errors.New("http: http:// needs insecure: true")
	}
	pol, err := newPolicy(cfg.Policy)
	if err != nil {
		return nil, fmt.Errorf("http: %w", err)
	}
	prg, err := compile(cfg.Expression, lim.CELCostLimit)
	if err != nil {
		return nil, err
	}
	return &Source{
		cfg: cfg, pol: pol, prg: prg, sem: sem,
		f: &fetcher{url: u, insecure: cfg.Insecure, timeout: cfg.Timeout, auth: cfg.Auth, tlsCfg: cfg.TLS, lim: lim, ua: UserAgent()},
	}, nil
}

// Identity is a SHA-256 of the URL: the URL can carry a token, and the identity
// annotation sits on every slice.
func (s *Source) Identity() string {
	sum := sha256.Sum256([]byte(s.cfg.URL))
	return hex.EncodeToString(sum[:])
}

// Fingerprint hashes the expression and the policy: stored sequences encode
// the old order and old fields, so a change rebuilds the catalogue.
func (s *Source) Fingerprint() string {
	b, _ := json.Marshal(struct {
		Expression string
		Policy     *v1alpha1.OrderPolicy
	}{s.cfg.Expression, s.cfg.Policy})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:6])
}

// Discover fetches the document (If-None-Match when the cursor is an ETag) and
// evaluates the expression. A 304, or a body whose hash is the cursor, ends the
// sync without evaluating. The cursor is an ETag when the server sent one that
// fits status.cursor, else the body's SHA-256.
func (s *Source) Discover(ctx context.Context, cursor string) (source.DiscoverResult, error) {
	select {
	case s.sem <- struct{}{}:
		defer func() { <-s.sem }()
	default:
		// Never wait for a slot: a reconcile worker blocked here is a worker
		// no other source can use. The reconciler requeues shortly.
		return source.DiscoverResult{}, source.ErrBusy
	}
	etag := ""
	if v, ok := strings.CutPrefix(cursor, cursorETag); ok {
		etag = v
	}
	got, err := s.f.get(ctx, etag)
	if err != nil {
		return source.DiscoverResult{}, err
	}
	if got.notModified {
		return source.DiscoverResult{NotModified: true, Cursor: cursor}, nil
	}
	sum := sha256.Sum256(got.body)
	hashCursor := cursorHash + hex.EncodeToString(sum[:])
	if cursor == hashCursor {
		return source.DiscoverResult{NotModified: true, Cursor: cursor}, nil
	}
	next := hashCursor
	if got.etag != "" && len(cursorETag)+len(got.etag) <= maxCursor {
		next = cursorETag + got.etag
	}
	var body any
	if err := json.Unmarshal(got.body, &body); err != nil {
		return source.DiscoverResult{}, fmt.Errorf("GET %s: the response is not JSON: %v", redactURL(s.f.url), err)
	}
	out, err := s.prg.eval(ctx, body)
	if err != nil {
		return source.DiscoverResult{}, err
	}
	refs, err := parseReleases(out, s.pol)
	if err != nil {
		return source.DiscoverResult{}, err
	}
	return source.DiscoverResult{Refs: refs, Cursor: next}, nil
}

// Resolve returns the listing's release: the expression already produced every
// field, so there is nothing to fetch. (The reconciler fills firstSeen and
// createdObserved; refs with a Partial do not count against the resolve budget.)
func (s *Source) Resolve(_ context.Context, ref source.Ref) (source.Release, error) {
	if ref.Partial == nil {
		// A catalogue entry the listing no longer carries: nothing to repair from.
		return source.Release{Tag: ref.Tag, MetadataUnresolved: true}, nil
	}
	return *ref.Partial.DeepCopy(), nil
}

// Less orders by the policy: version when the release has one, else tag.
func (s *Source) Less(a, b source.Release) bool { return s.pol.less(a, b) }
