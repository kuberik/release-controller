package http

import (
	"context"
	"encoding/pem"
	"errors"
	"fmt"
	nethttp "net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuberik/release-controller/api/v1alpha1"
	"github.com/kuberik/release-controller/internal/source"
)

const eksExpr = `body.result.releases
  .filter(r, r.name.matches('^1\\.[0-9]+$'))
  .map(r, {
    "tag": r.name,
    "version": r.name + ".0",
    "created": r.releaseDate,
    "url": r.?latest.link.orValue(""),
    "requires": {"upgrade-from": ">=1." + string(int(r.name.split(".")[1]) - 1) + ".0-0"},
    "metadata": {"endOfSupport": r.?eolFrom.orValue("")}
  })`

var semverPolicy = &v1alpha1.OrderPolicy{SemVer: &v1alpha1.SemVerPolicy{Range: ">=1.30.0"}}

// allowLoopback lets the tests reach httptest servers (127.0.0.1) and restores
// the real rule afterwards.
func allowLoopback(t *testing.T) {
	t.Helper()
	old := addrCheck
	t.Cleanup(func() { addrCheck = old })
	addrCheck = func(netip.Addr, []netip.Prefix) error { return nil }
}

func newSource(t *testing.T, feedURL, expr string, pol *v1alpha1.OrderPolicy) *Source {
	t.Helper()
	s, err := New(Config{URL: feedURL, Insecure: strings.HasPrefix(feedURL, "http://"), Timeout: 5 * time.Second, Expression: expr, Policy: pol})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func resetLimits(t *testing.T, l Limits) {
	t.Helper()
	Configure(l)
	t.Cleanup(func() { Configure(DefaultLimits()) })
}

func eksServer(t *testing.T, hits *atomic.Int32, etag string) *httptest.Server {
	t.Helper()
	body, err := os.ReadFile("testdata/eks.json")
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		if hits != nil {
			hits.Add(1)
		}
		if etag != "" {
			if r.Header.Get("If-None-Match") == etag {
				w.WriteHeader(nethttp.StatusNotModified)
				return
			}
			w.Header().Set("ETag", etag)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestEKSExpression(t *testing.T) {
	allowLoopback(t)
	srv := eksServer(t, nil, `"v1"`)
	s := newSource(t, srv.URL+"/api?token=SECRET", eksExpr, semverPolicy)
	res, err := s.Discover(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Refs) < 5 {
		t.Fatalf("want the EKS minors >= 1.30, got %d refs", len(res.Refs))
	}
	for _, r := range res.Refs {
		if r.Partial == nil || r.Partial.Version == nil || *r.Partial.Version != r.Tag+".0" {
			t.Fatalf("ref %v: version must be tag+.0, got %+v", r.Tag, r.Partial)
		}
		if r.Partial.Created.IsZero() {
			t.Fatalf("%s: created from releaseDate not parsed", r.Tag)
		}
		if r.Partial.Requires["upgrade-from"] == "" {
			t.Fatalf("%s: requires missing", r.Tag)
		}
	}
	if res.Cursor != `etag:"v1"` {
		t.Fatalf("cursor = %q", res.Cursor)
	}
	// Less orders by version.
	a, b := *res.Refs[0].Partial, *res.Refs[1].Partial
	if s.Less(a, b) == s.Less(b, a) {
		t.Fatal("Less must order two different versions")
	}
}

func TestETagAndHashCursor(t *testing.T) {
	allowLoopback(t)
	var hits atomic.Int32
	srv := eksServer(t, &hits, `"abc"`)
	s := newSource(t, srv.URL, eksExpr, semverPolicy)
	res, err := s.Discover(context.Background(), "")
	if err != nil || res.NotModified {
		t.Fatalf("first: %v %v", res, err)
	}
	res2, err := s.Discover(context.Background(), res.Cursor)
	if err != nil || !res2.NotModified || res2.Cursor != res.Cursor {
		t.Fatalf("second must be 304: %+v %v", res2, err)
	}

	// no ETag: the cursor is the body hash, and an unchanged body skips CEL
	srv2 := eksServer(t, nil, "")
	s2 := newSource(t, srv2.URL, eksExpr, semverPolicy)
	r1, err := s2.Discover(context.Background(), "")
	if err != nil || !strings.HasPrefix(r1.Cursor, "sha256:") {
		t.Fatalf("hash cursor: %+v %v", r1, err)
	}
	r2, err := s2.Discover(context.Background(), r1.Cursor)
	if err != nil || !r2.NotModified {
		t.Fatalf("unchanged body must be NotModified: %+v %v", r2, err)
	}

	// an ETag too long for status.cursor falls back to the hash
	long := `"` + strings.Repeat("e", 300) + `"`
	srv3 := eksServer(t, nil, long)
	r3, err := newSource(t, srv3.URL, eksExpr, semverPolicy).Discover(context.Background(), "")
	if err != nil || !strings.HasPrefix(r3.Cursor, "sha256:") || len(r3.Cursor) > 256 {
		t.Fatalf("long etag: %q %v", r3.Cursor, err)
	}
}

func TestResponseLimitsAndStatus(t *testing.T) {
	allowLoopback(t)
	resetLimits(t, Limits{MaxResponseBytes: 1024})
	big := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		_, _ = w.Write([]byte(`[` + strings.Repeat(`"x",`, 2000) + `"y"]`))
	}))
	defer big.Close()
	_, err := newSource(t, big.URL, `body.map(x, {"tag": x})`, &v1alpha1.OrderPolicy{Alphabetical: &v1alpha1.AlphabeticalPolicy{}}).Discover(context.Background(), "")
	if source.ReasonOf(err) != ReasonResponseTooLarge || !strings.Contains(err.Error(), "over 1 KiB") {
		t.Fatalf("want ResponseTooLarge, got %v (%s)", err, source.ReasonOf(err))
	}
	// chunked, no Content-Length
	chunked := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		fl := w.(nethttp.Flusher)
		for i := 0; i < 50; i++ {
			_, _ = w.Write([]byte(strings.Repeat("x", 100)))
			fl.Flush()
		}
	}))
	defer chunked.Close()
	_, err = newSource(t, chunked.URL, `body.map(x, {"tag": x})`, &v1alpha1.OrderPolicy{Alphabetical: &v1alpha1.AlphabeticalPolicy{}}).Discover(context.Background(), "")
	if source.ReasonOf(err) != ReasonResponseTooLarge {
		t.Fatalf("chunked: %v", err)
	}

	resetLimits(t, DefaultLimits())
	for name, h := range map[string]nethttp.HandlerFunc{
		"503":      func(w nethttp.ResponseWriter, r *nethttp.Request) { w.WriteHeader(503) },
		"not json": func(w nethttp.ResponseWriter, r *nethttp.Request) { _, _ = w.Write([]byte("<html>")) },
	} {
		srv := httptest.NewServer(h)
		_, err := newSource(t, srv.URL, `body.map(x, {"tag": x})`, &v1alpha1.OrderPolicy{Alphabetical: &v1alpha1.AlphabeticalPolicy{}}).Discover(context.Background(), "")
		srv.Close()
		if err == nil || source.ReasonOf(err) != source.UnreachableReason {
			t.Fatalf("%s: want Unreachable, got %v", name, err)
		}
	}
}

func TestMessagesRedactTheQuery(t *testing.T) {
	allowLoopback(t)
	srv := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {}))
	feedURL := srv.URL + "/feed?token=SUPERSECRET"
	srv.Close() // connection refused: Go's url.Error prints the full URL
	_, err := newSource(t, feedURL, `[]`, &v1alpha1.OrderPolicy{Alphabetical: &v1alpha1.AlphabeticalPolicy{}}).Discover(context.Background(), "")
	if err == nil {
		t.Fatal("want an error")
	}
	if strings.Contains(err.Error(), "SUPERSECRET") {
		t.Fatalf("query leaked: %v", err)
	}
	if !strings.Contains(err.Error(), "REDACTED") {
		t.Fatalf("want the redacted URL in the message: %v", err)
	}
	// identity never carries the URL
	s := newSource(t, feedURL, `[]`, &v1alpha1.OrderPolicy{Alphabetical: &v1alpha1.AlphabeticalPolicy{}})
	if strings.Contains(s.Identity(), "SUPERSECRET") || len(s.Identity()) != 64 {
		t.Fatalf("identity: %q", s.Identity())
	}
}

func TestHeaders(t *testing.T) {
	allowLoopback(t)
	var got nethttp.Header
	srv := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		got = r.Header.Clone()
		_, _ = w.Write([]byte(`[]`))
	}))
	defer srv.Close()
	s, err := New(Config{URL: srv.URL, Insecure: true, Timeout: 5 * time.Second, Expression: `body`, Policy: &v1alpha1.OrderPolicy{Alphabetical: &v1alpha1.AlphabeticalPolicy{}}, Auth: Auth{BearerToken: "tok"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Discover(context.Background(), ""); err != nil {
		t.Fatal(err)
	}
	if got.Get("Authorization") != "Bearer tok" || !strings.HasPrefix(got.Get("User-Agent"), "kuberik-release-controller/") {
		t.Fatalf("headers: %v", got)
	}
	s, _ = New(Config{URL: srv.URL, Insecure: true, Timeout: 5 * time.Second, Expression: `body`, Policy: &v1alpha1.OrderPolicy{Alphabetical: &v1alpha1.AlphabeticalPolicy{}}, Auth: Auth{Username: "u", Password: "p"}})
	if _, err := s.Discover(context.Background(), ""); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(got.Get("Authorization"), "Basic ") {
		t.Fatalf("basic auth: %v", got)
	}
}

func TestRedirects(t *testing.T) {
	allowLoopback(t)
	// credentials dropped on a host change, kept on the same host
	var seenAuth atomic.Value
	seenAuth.Store("unset")
	final := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		seenAuth.Store(r.Header.Get("Authorization"))
		_, _ = w.Write([]byte(`["a"]`))
	}))
	defer final.Close()
	first := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		nethttp.Redirect(w, r, final.URL+"/x", nethttp.StatusFound)
	}))
	defer first.Close()
	pol := &v1alpha1.OrderPolicy{Alphabetical: &v1alpha1.AlphabeticalPolicy{}}
	s, _ := New(Config{URL: first.URL, Insecure: true, Timeout: 5 * time.Second, Expression: `body.map(x, {"tag": x})`, Policy: pol, Auth: Auth{BearerToken: "tok"}})
	res, err := s.Discover(context.Background(), "")
	if err != nil || len(res.Refs) != 1 {
		t.Fatalf("%v %v", res, err)
	}
	if seenAuth.Load() != "" {
		t.Fatalf("Authorization sent to another host: %v", seenAuth.Load())
	}

	// too many redirects
	var loop *httptest.Server
	loop = httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		nethttp.Redirect(w, r, loop.URL+"/again", nethttp.StatusFound)
	}))
	defer loop.Close()
	_, err = newSource(t, loop.URL, `[]`, pol).Discover(context.Background(), "")
	if err == nil || !strings.Contains(err.Error(), "redirects") {
		t.Fatalf("want a redirect limit error, got %v", err)
	}

	// https -> http refused
	plain := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) { _, _ = w.Write([]byte(`[]`)) }))
	defer plain.Close()
	tlsSrv := httptest.NewTLSServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		nethttp.Redirect(w, r, plain.URL, nethttp.StatusFound)
	}))
	defer tlsSrv.Close()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: tlsSrv.Certificate().Raw})
	st, err := New(Config{URL: tlsSrv.URL, Timeout: 5 * time.Second, Expression: `[]`, Policy: pol, TLS: TLS{CA: ca}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = st.Discover(context.Background(), "")
	if err == nil || !strings.Contains(err.Error(), "https to http refused") {
		t.Fatalf("want https->http refusal, got %v", err)
	}
	// and without the CA the TLS handshake fails (verification is never skipped)
	st2, _ := New(Config{URL: tlsSrv.URL, Timeout: 5 * time.Second, Expression: `[]`, Policy: pol})
	if _, err = st2.Discover(context.Background(), ""); err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Fatalf("want a certificate error, got %v", err)
	}
}

func TestDefaultRulesRefuseLoopbackAndRedirectTargets(t *testing.T) {
	// the real rule: an httptest server is on 127.0.0.1
	srv := eksServer(t, nil, "")
	_, err := newSource(t, srv.URL, eksExpr, semverPolicy).Discover(context.Background(), "")
	if err == nil || !strings.Contains(err.Error(), "refused") || source.ReasonOf(err) != source.UnreachableReason {
		t.Fatalf("loopback must be refused at dial time, got %v", err)
	}
	// loopback stays refused even when the operator allows it
	resetLimits(t, Limits{AllowedCIDRs: []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}})
	_, err = newSource(t, srv.URL, eksExpr, semverPolicy).Discover(context.Background(), "")
	if err == nil || !strings.Contains(err.Error(), "refused") {
		t.Fatalf("allowed-cidrs must never open loopback, got %v", err)
	}
}

func TestCheckAddr(t *testing.T) {
	allowed := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("169.254.0.0/16"), netip.MustParsePrefix("100.64.0.0/10"), netip.MustParsePrefix("fd00::/8")}
	cases := []struct {
		addr    string
		allowed []netip.Prefix
		ok      bool
	}{
		{"8.8.8.8", nil, true},
		{"2606:4700::1111", nil, true},
		{"0.0.0.1", nil, false},
		{"10.1.2.3", nil, false},
		{"10.1.2.3", allowed, true}, // an operator can open RFC 1918
		{"172.16.0.1", nil, false},
		{"192.168.1.1", nil, false},
		{"100.64.0.1", nil, false}, // CGNAT
		{"127.0.0.1", nil, false},
		{"127.0.0.1", []netip.Prefix{netip.MustParsePrefix("0.0.0.0/0")}, false},
		{"169.254.169.254", nil, false},
		{"169.254.169.254", allowed, false}, // metadata, never
		{"169.254.1.1", allowed, false},     // link-local, never
		{"100.100.100.200", allowed, false}, // Alibaba metadata inside an allowed CGNAT range
		{"fd00:ec2::254", allowed, false},   // AWS IPv6 metadata inside an allowed ULA range
		{"fd12::1", nil, false},             // ULA
		{"::1", nil, false},
		{"::", nil, false},
		{"fe80::1", nil, false},
		{"ff02::1", nil, false},
		{"224.0.0.1", nil, false},
		{"255.255.255.255", nil, false},
		{"64:ff9b::a00:1", nil, false}, // NAT64 embedding 10.0.0.1
		{"::ffff:10.0.0.1", nil, false},
		{"::ffff:127.0.0.1", nil, false},
		{"::ffff:169.254.169.254", allowed, false},
		{"::ffff:8.8.8.8", nil, true},
	}
	for _, c := range cases {
		err := checkAddr(netip.MustParseAddr(c.addr), c.allowed)
		if (err == nil) != c.ok {
			t.Errorf("%s allowed=%v: err=%v, want ok=%v", c.addr, c.allowed != nil, err, c.ok)
		}
	}
}

func TestParseCIDRs(t *testing.T) {
	ps, err := ParseCIDRs("10.0.0.0/8, 192.168.1.5/24 ,")
	if err != nil || len(ps) != 2 || ps[1].String() != "192.168.1.0/24" {
		t.Fatalf("%v %v", ps, err)
	}
	if _, err := ParseCIDRs("nonsense"); err == nil {
		t.Fatal("want an error")
	}
}

func TestCompileErrors(t *testing.T) {
	pol := semverPolicy
	for name, expr := range map[string]string{
		"syntax":      `body.result.releases.map(r, `,
		"static type": `"not a list"`,
		"int":         `1 + 2`,
		"undeclared":  `nope.releases`,
	} {
		if _, err := New(Config{URL: "https://x.io/a", Expression: expr, Policy: pol}); err == nil {
			t.Errorf("%s: want a compile error", name)
		} else if !strings.HasPrefix(err.Error(), "releases: ") {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := New(Config{URL: "http://x.io/a", Expression: `[]`, Policy: pol}); err == nil || !strings.Contains(err.Error(), "insecure") {
		t.Errorf("http:// without insecure: %v", err)
	}
	if _, err := New(Config{URL: "https://u:p@x.io/a", Expression: `[]`, Policy: pol}); err == nil {
		t.Error("user:password@ must be refused")
	}
	if _, err := New(Config{URL: "https://x.io/a", Expression: `[]`}); err == nil {
		t.Error("a policy is required")
	}
	// dyn results compile; they are checked when evaluated
	if _, err := New(Config{URL: "https://x.io/a", Expression: `body.releases`, Policy: pol}); err != nil {
		t.Errorf("dyn: %v", err)
	}
}

func discoverBody(t *testing.T, expr string, body string, pol *v1alpha1.OrderPolicy) (source.DiscoverResult, error) {
	t.Helper()
	allowLoopback(t)
	srv := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) { _, _ = w.Write([]byte(body)) }))
	defer srv.Close()
	return newSource(t, srv.URL, expr, pol).Discover(context.Background(), "")
}

func TestEvaluationFailures(t *testing.T) {
	alpha := &v1alpha1.OrderPolicy{Alphabetical: &v1alpha1.AlphabeticalPolicy{}}
	// evaluation error (upstream drift: a key disappeared)
	_, err := discoverBody(t, `body.items.map(i, {"tag": i.name})`, `{"items":[{"nme":"x"}]}`, alpha)
	if source.ReasonOf(err) != ReasonExpressionFailed || !strings.Contains(err.Error(), "no such key") {
		t.Fatalf("want ExpressionFailed no such key, got %v", err)
	}
	// cost limit
	resetLimits(t, Limits{CELCostLimit: 1000})
	items := make([]string, 500)
	for i := range items {
		items[i] = fmt.Sprintf(`{"name":"v%d"}`, i)
	}
	body := `{"items":[` + strings.Join(items, ",") + `]}`
	_, err = discoverBody(t, `body.items.map(i, body.items.filter(j, j.name == i.name).size()).map(n, {"tag": string(n)})`, body, alpha)
	if source.ReasonOf(err) != ReasonExpressionCostly {
		t.Fatalf("want ExpressionTooCostly (cost), got %v", err)
	}
}

func TestEvaluationDeadline(t *testing.T) {
	if testing.Short() {
		t.Skip("takes about a second")
	}
	// a huge cost limit so only the 1 s deadline can stop a quadratic expression
	resetLimits(t, Limits{CELCostLimit: 1 << 60, MaxResponseBytes: 8 << 20})
	items := make([]string, 30000)
	for i := range items {
		items[i] = fmt.Sprintf(`{"name":"v%d"}`, i)
	}
	body := `{"items":[` + strings.Join(items, ",") + `]}`
	start := time.Now()
	_, err := discoverBody(t, `body.items.map(i, body.items.filter(j, j.name == i.name).size()).map(n, {"tag": string(n)})`, body, &v1alpha1.OrderPolicy{Alphabetical: &v1alpha1.AlphabeticalPolicy{}})
	if source.ReasonOf(err) != ReasonExpressionCostly {
		t.Fatalf("want ExpressionTooCostly (deadline), got %v", err)
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Fatalf("the deadline did not stop the evaluation in time: %v", d)
	}
}

func TestOutputValidation(t *testing.T) {
	alpha := &v1alpha1.OrderPolicy{Alphabetical: &v1alpha1.AlphabeticalPolicy{}}
	longTag := strings.Repeat("t", 129)
	requires33 := map[string]string{}
	for i := 0; i < 33; i++ {
		requires33[fmt.Sprintf("k%d", i)] = "1"
	}
	meta9 := map[string]string{}
	for i := 0; i < 8; i++ {
		meta9[fmt.Sprintf("k%d", i)] = "v"
	}
	type tc struct {
		name, expr string
		pol        *v1alpha1.OrderPolicy
		want       string // substring of the error
	}
	cases := []tc{
		{"not a list", `body`, alpha, "must return a list, it returned an object"},
		{"element not object", `["a"]`, alpha, "must be an object"},
		{"no tag", `[{"version": "1.0.0"}]`, alpha, "tag is required"},
		{"tag type", `[{"tag": 1}]`, alpha, "tag must be a string"},
		{"empty tag", `[{"tag": ""}]`, alpha, "tag must be 1 to 128"},
		{"long tag", `[{"tag": "` + longTag + `"}]`, alpha, "tag must be 1 to 128"},
		{"unknown key", `[{"tag": "a", "relaseDate": "x"}]`, alpha, `unknown key "relaseDate"`},
		{"duplicate", `[{"tag": "a"}, {"tag": "b"}, {"tag": "a"}]`, alpha, `duplicate tag "a" at index 0 and 2`},
		{"version type", `[{"tag": "a", "version": 1}]`, alpha, "version must be a string"},
		{"version bound", `[{"tag": "a", "version": "` + strings.Repeat("1", 129) + `"}]`, alpha, "version is 129 characters"},
		{"url bound", `[{"tag": "a", "url": "` + strings.Repeat("u", 513) + `"}]`, alpha, "url is 513"},
		{"revision bound", `[{"tag": "a", "revision": "` + strings.Repeat("r", 129) + `"}]`, alpha, "revision is 129"},
		{"requires type", `[{"tag": "a", "requires": ["x"]}]`, alpha, "requires must be an object"},
		{"requires value type", `[{"tag": "a", "requires": {"k": 1}}]`, alpha, "requires[\"k\"] must be a string"},
		{"requires count", `[{"tag": "a", "requires": ` + jsonMap(requires33) + `}]`, alpha, "requires has 33 keys"},
		{"requires value len", `[{"tag": "a", "requires": {"k": "` + strings.Repeat("v", 257) + `"}}]`, alpha, "requires[\"k\"]"},
		{"metadata type", `[{"tag": "a", "metadata": {"k": 1}}]`, alpha, "metadata[\"k\"] must be a string"},
		{"metadata reserved", `[{"tag": "a", "metadata": {"kuberik.com/rejected": "x"}}]`, alpha, "reserved"},
		{"metadata reserved 2", `[{"tag": "a", "metadata": {"com.kuberik.rollout.rollback-barrier": "true"}}]`, alpha, "reserved"},
		{"metadata count with barrier", `[{"tag": "a", "rollbackBarrier": true, "metadata": ` + jsonMap(meta9) + `}]`, alpha, "metadata has 9 keys"},
		{"barrier type", `[{"tag": "a", "rollbackBarrier": "yes"}]`, alpha, "rollbackBarrier must be a boolean"},
		{"version some", `[{"tag": "a", "version": "1.0.0"}, {"tag": "b"}]`, alpha, `release "b" at index 1`},
		{"semver needs version", `[{"tag": "a"}]`, semverPolicy, "semver policy orders by version"},
		{"semver unparseable", `[{"tag": "a", "version": "1.36"}]`, semverPolicy, "three parts"},
		{"numerical needs number", `[{"tag": "a"}]`, &v1alpha1.OrderPolicy{Numerical: &v1alpha1.NumericalPolicy{}}, "not a number"},
	}
	for _, c := range cases {
		_, err := discoverBody(t, c.expr, `{}`, c.pol)
		if err == nil {
			t.Errorf("%s: want an error", c.name)
			continue
		}
		if source.ReasonOf(err) != ReasonInvalidReleases {
			t.Errorf("%s: reason %s (%v)", c.name, source.ReasonOf(err), err)
		}
		if !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: error %q does not contain %q", c.name, err, c.want)
		}
	}
}

func jsonMap(m map[string]string) string {
	parts := make([]string, 0, len(m))
	for k, v := range m {
		parts = append(parts, fmt.Sprintf("%q: %q", k, v))
	}
	return "{" + strings.Join(parts, ", ") + "}"
}

func TestOutputMapping(t *testing.T) {
	expr := `[
	  {"tag": "1.31", "version": "1.31.0", "created": "2026-03-01", "url": "https://e/1.31", "revision": "abc", "rollbackBarrier": true, "requires": {"upgrade-from": ">=1.30.0-0"}, "metadata": {"eol": "2027-03-01"}},
	  {"tag": "1.30", "version": "1.30.0", "created": "2025-12-01T10:00:00Z"},
	  {"tag": "1.29", "version": "1.29.3", "created": "not a date"},
	  {"tag": "1.28", "version": "1.28.0", "created": null, "url": ""}
	]`
	res, err := discoverBody(t, expr, `{}`, semverPolicy)
	if err != nil {
		t.Fatal(err)
	}
	// 1.29 and 1.28 are outside >=1.30.0: dropped, not an error
	if len(res.Refs) != 2 {
		t.Fatalf("want 2 refs in range, got %d", len(res.Refs))
	}
	by := map[string]*v1alpha1.Release{}
	for _, r := range res.Refs {
		by[r.Tag] = r.Partial
	}
	a := by["1.31"]
	if a.Metadata[BarrierKey] != "true" || a.Metadata["eol"] != "2027-03-01" || len(a.Metadata) != 2 {
		t.Fatalf("metadata: %v", a.Metadata)
	}
	if a.Created.UTC().Format("2006-01-02T15:04:05Z") != "2026-03-01T00:00:00Z" {
		t.Fatalf("created date: %v", a.Created)
	}
	if *a.Revision != "abc" || *a.URL != "https://e/1.31" || a.Requires["upgrade-from"] != ">=1.30.0-0" {
		t.Fatalf("fields: %+v", a)
	}
	if by["1.30"].Created.UTC().Hour() != 10 || len(by["1.30"].Metadata) != 0 {
		t.Fatalf("1.30: %+v", by["1.30"])
	}
	// unparsable / null created -> zero (the reconciler uses firstSeen)
	res, err = discoverBody(t, expr, `{}`, &v1alpha1.OrderPolicy{SemVer: &v1alpha1.SemVerPolicy{Range: ">=1.0.0"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range res.Refs {
		if (r.Tag == "1.29" || r.Tag == "1.28") && !r.Partial.Created.IsZero() {
			t.Fatalf("%s: created must stay unset, got %v", r.Tag, r.Partial.Created)
		}
		if r.Tag == "1.28" && r.Partial.URL != nil {
			t.Fatalf("empty url must be unset")
		}
	}
}

func TestPolicies(t *testing.T) {
	// versions order by semver, not by tag text
	s := newSource(t, "https://x.io/a", `[]`, semverPolicy)
	v := func(tag, ver string) v1alpha1.Release { return v1alpha1.Release{Tag: tag, Version: &ver} }
	if !s.Less(v("a", "1.9.0"), v("b", "1.10.0")) || s.Less(v("b", "1.10.0"), v("a", "1.9.0")) {
		t.Fatal("semver order")
	}
	// no version: order by tag
	alpha := newSource(t, "https://x.io/a", `[]`, &v1alpha1.OrderPolicy{Alphabetical: &v1alpha1.AlphabeticalPolicy{Order: "desc"}})
	if !alpha.Less(v1alpha1.Release{Tag: "b"}, v1alpha1.Release{Tag: "a"}) {
		t.Fatal("alphabetical desc")
	}
	num := newSource(t, "https://x.io/a", `[]`, &v1alpha1.OrderPolicy{Numerical: &v1alpha1.NumericalPolicy{}})
	if !num.Less(v1alpha1.Release{Tag: "9"}, v1alpha1.Release{Tag: "10"}) {
		t.Fatal("numerical")
	}
}

func TestResolveReturnsThePartial(t *testing.T) {
	s := newSource(t, "https://x.io/a", `[]`, semverPolicy)
	ver := "1.31.0"
	rel, err := s.Resolve(context.Background(), source.Ref{Tag: "1.31", Partial: &v1alpha1.Release{Tag: "1.31", Version: &ver}})
	if err != nil || rel.Version == nil || *rel.Version != ver || rel.MetadataUnresolved {
		t.Fatalf("%+v %v", rel, err)
	}
}

func TestFingerprintFollowsExpressionAndPolicy(t *testing.T) {
	a := newSource(t, "https://x.io/a", `[]`, semverPolicy)
	b := newSource(t, "https://x.io/a", `[ ]`, semverPolicy)
	c := newSource(t, "https://x.io/a", `[]`, &v1alpha1.OrderPolicy{SemVer: &v1alpha1.SemVerPolicy{Range: ">=1.31.0"}})
	if a.Fingerprint() == b.Fingerprint() || a.Fingerprint() == c.Fingerprint() {
		t.Fatal("expression and policy must change the fingerprint")
	}
	if a.Identity() != b.Identity() {
		t.Fatal("identity follows the URL only")
	}
}

func TestFetchSlotIsNeverWaitedFor(t *testing.T) {
	allowLoopback(t)
	resetLimits(t, Limits{MaxConcurrentFetches: 1})
	release := make(chan struct{})
	entered := make(chan struct{}, 4)
	srv := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		entered <- struct{}{}
		<-release
		_, _ = w.Write([]byte(`[]`))
	}))
	defer srv.Close()
	s := newSource(t, srv.URL, `body`, &v1alpha1.OrderPolicy{Alphabetical: &v1alpha1.AlphabeticalPolicy{}})
	done := make(chan error, 1)
	go func() { _, err := s.Discover(context.Background(), ""); done <- err }()
	<-entered // the only slot is taken
	start := time.Now()
	_, err := s.Discover(context.Background(), "")
	if !errors.Is(err, source.ErrBusy) {
		t.Fatalf("want ErrBusy, got %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("a busy source must answer at once")
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	// the slot is free again
	if _, err := s.Discover(context.Background(), ""); err != nil {
		t.Fatal(err)
	}
}

func TestCredentialsStayDroppedAfterAHostChange(t *testing.T) {
	allowLoopback(t)
	pol := &v1alpha1.OrderPolicy{Alphabetical: &v1alpha1.AlphabeticalPolicy{}}
	var mu sync.Mutex
	seen := map[string][]string{} // path -> Authorization values
	var a, b *httptest.Server
	rec := func(r *nethttp.Request) {
		mu.Lock()
		seen[r.URL.Path] = append(seen[r.URL.Path], r.Header.Get("Authorization"))
		mu.Unlock()
	}
	a = httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		rec(r)
		switch r.URL.Path {
		case "/start": // same host:port hop first: credentials stay
			nethttp.Redirect(w, r, a.URL+"/same", nethttp.StatusFound)
		case "/same":
			nethttp.Redirect(w, r, b.URL+"/other", nethttp.StatusFound)
		default:
			_, _ = w.Write([]byte(`["x"]`))
		}
	}))
	defer a.Close()
	b = httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		rec(r)
		nethttp.Redirect(w, r, a.URL+"/final", nethttp.StatusFound) // back to A
	}))
	defer b.Close()
	s, _ := New(Config{URL: a.URL + "/start", Insecure: true, Timeout: 5 * time.Second, Expression: `body.map(x, {"tag": x})`, Policy: pol, Auth: Auth{BearerToken: "tok"}})
	if _, err := s.Discover(context.Background(), ""); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if seen["/start"][0] != "Bearer tok" || seen["/same"][0] != "Bearer tok" {
		t.Fatalf("same host:port redirect must keep the credentials: %v", seen)
	}
	if seen["/other"][0] != "" {
		t.Fatalf("B must get none: %v", seen)
	}
	if seen["/final"][0] != "" {
		t.Fatalf("A -> B -> A must send A none: %v", seen)
	}
}

// withProxy routes every request through the given proxy URL and stubs DNS.
func withProxy(t *testing.T, proxy string, dns map[string][]string) {
	t.Helper()
	oldP, oldL := proxyFunc, lookupIP
	t.Cleanup(func() { proxyFunc, lookupIP = oldP, oldL })
	pu, err := url.Parse(proxy)
	if err != nil {
		t.Fatal(err)
	}
	proxyFunc = func(*nethttp.Request) (*url.URL, error) { return pu, nil }
	lookupIP = func(_ context.Context, host string) ([]netip.Addr, error) {
		out := make([]netip.Addr, 0, len(dns[host]))
		for _, a := range dns[host] {
			out = append(out, netip.MustParseAddr(a))
		}
		return out, nil
	}
}

func TestProxyUsedAfterTargetCheck(t *testing.T) {
	// the proxy listens on loopback: a private proxy address is normal and not
	// subject to the rules (the real addrCheck is active)
	var gotHost, gotURI atomic.Value
	proxy := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		gotHost.Store(r.Host)
		gotURI.Store(r.RequestURI)
		_, _ = w.Write([]byte(`["a"]`))
	}))
	defer proxy.Close()
	withProxy(t, proxy.URL, map[string][]string{"feed.example.com": {"93.184.216.34"}})
	pol := &v1alpha1.OrderPolicy{Alphabetical: &v1alpha1.AlphabeticalPolicy{}}
	s, err := New(Config{URL: "http://feed.example.com/r.json?x=1", Insecure: true, Timeout: 5 * time.Second, Expression: `body.map(x, {"tag": x})`, Policy: pol})
	if err != nil {
		t.Fatal(err)
	}
	res, err := s.Discover(context.Background(), "")
	if err != nil || len(res.Refs) != 1 {
		t.Fatalf("%v %v", res, err)
	}
	if gotHost.Load() != "feed.example.com" || gotURI.Load() != "http://feed.example.com/r.json?x=1" {
		t.Fatalf("request did not go through the proxy: %v %v", gotHost.Load(), gotURI.Load())
	}
}

func TestProxyRefusesPrivateTargets(t *testing.T) {
	var hits atomic.Int32
	proxy := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		hits.Add(1)
		_, _ = w.Write([]byte(`[]`))
	}))
	defer proxy.Close()
	withProxy(t, proxy.URL, map[string][]string{
		"internal.example.com": {"8.8.8.8", "10.0.0.7"}, // one refused address is enough
		"meta.example.com":     {"169.254.169.254"},
		"mapped.example.com":   {"::ffff:10.1.1.1"},
		"nowhere.example.com":  nil,
	})
	pol := &v1alpha1.OrderPolicy{Alphabetical: &v1alpha1.AlphabeticalPolicy{}}
	for _, host := range []string{"internal.example.com", "meta.example.com", "mapped.example.com", "10.2.3.4", "[::1]", "nowhere.example.com"} {
		s, err := New(Config{URL: "http://" + host + "/r", Insecure: true, Timeout: 5 * time.Second, Expression: `body`, Policy: pol})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Discover(context.Background(), ""); err == nil {
			t.Errorf("%s: want a refusal", host)
		}
	}
	if hits.Load() != 0 {
		t.Fatalf("the proxy saw %d requests for refused targets", hits.Load())
	}
	// an allowed CIDR opens the private range, never the metadata address
	resetLimits(t, Limits{AllowedCIDRs: []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("169.254.0.0/16")}})
	s, _ := New(Config{URL: "http://internal.example.com/r", Insecure: true, Timeout: 5 * time.Second, Expression: `body`, Policy: pol})
	if _, err := s.Discover(context.Background(), ""); err != nil {
		t.Fatalf("allowed range: %v", err)
	}
	s, _ = New(Config{URL: "http://meta.example.com/r", Insecure: true, Timeout: 5 * time.Second, Expression: `body`, Policy: pol})
	if _, err := s.Discover(context.Background(), ""); err == nil {
		t.Fatal("metadata must stay refused")
	}
}

func TestProxyChecksEveryRedirect(t *testing.T) {
	var seen []string
	var mu sync.Mutex
	proxy := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		mu.Lock()
		seen = append(seen, r.Host)
		mu.Unlock()
		if r.Host == "feed.example.com" {
			nethttp.Redirect(w, r, "http://internal.example.com/secret", nethttp.StatusFound)
			return
		}
		_, _ = w.Write([]byte(`[]`))
	}))
	defer proxy.Close()
	withProxy(t, proxy.URL, map[string][]string{"feed.example.com": {"93.184.216.34"}, "internal.example.com": {"10.9.9.9"}})
	s, _ := New(Config{URL: "http://feed.example.com/r", Insecure: true, Timeout: 5 * time.Second, Expression: `body`, Policy: &v1alpha1.OrderPolicy{Alphabetical: &v1alpha1.AlphabeticalPolicy{}}})
	_, err := s.Discover(context.Background(), "")
	if err == nil || !strings.Contains(err.Error(), "refused") {
		t.Fatalf("redirect to a private host must be refused, got %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 1 {
		t.Fatalf("the proxy must not see the redirect target: %v", seen)
	}
}

func TestNoProxyKeepsTheDialCheck(t *testing.T) {
	// the default picks the proxy from HTTPS_PROXY, HTTP_PROXY and NO_PROXY
	if reflect.ValueOf(proxyFunc).Pointer() != reflect.ValueOf(nethttp.ProxyFromEnvironment).Pointer() {
		t.Fatal("proxyFunc must default to http.ProxyFromEnvironment")
	}
	// without a proxy the real dial-time rule applies to loopback
	oldP := proxyFunc
	t.Cleanup(func() { proxyFunc = oldP })
	proxyFunc = func(*nethttp.Request) (*url.URL, error) { return nil, nil }
	srv := eksServer(t, nil, "")
	_, err := newSource(t, srv.URL, eksExpr, semverPolicy).Discover(context.Background(), "")
	if err == nil || !strings.Contains(err.Error(), "refused") {
		t.Fatalf("want the dial-time refusal, got %v", err)
	}
}
