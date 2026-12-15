package http

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"runtime/debug"
	"strings"
	"time"

	"github.com/kuberik/release-controller/internal/source"
)

const maxRedirects = 5

// Failure reasons (SourceReachable=False). Unreachable is source's default.
const (
	ReasonResponseTooLarge = "ResponseTooLarge"
	ReasonExpressionFailed = "ExpressionFailed"
	ReasonExpressionCostly = "ExpressionTooCostly"
	ReasonInvalidReleases  = "InvalidReleases"
	redactedQuery          = "REDACTED"
	dialTimeout            = 10 * time.Second
	tlsHandshakeTimeout    = 10 * time.Second
	defaultFetchTimeout    = 60 * time.Second
)

// Auth is what secretRef carries: basic or bearer.
type Auth struct {
	Username, Password string
	BearerToken        string
}

func (a Auth) apply(h http.Header) {
	switch {
	case a.BearerToken != "":
		h.Set("Authorization", "Bearer "+a.BearerToken)
	case a.Username != "" || a.Password != "":
		req := &http.Request{Header: h}
		req.SetBasicAuth(a.Username, a.Password)
	}
}

// TLS is what certSecretRef carries.
type TLS struct {
	CA   []byte // ca.crt, replaces the system roots for the feed's own host
	Cert []byte // tls.crt
	Key  []byte // tls.key
}

// UserAgent identifies the controller to feed operators.
func UserAgent() string {
	v := "dev"
	if bi, ok := debug.ReadBuildInfo(); ok && bi.Main.Version != "" && bi.Main.Version != "(devel)" {
		v = bi.Main.Version
	}
	return "kuberik-release-controller/" + v
}

// fetcher fetches one URL with the controller's address and size rules.
type fetcher struct {
	url      *url.URL
	insecure bool
	timeout  time.Duration
	auth     Auth
	tlsCfg   TLS
	lim      Limits
	ua       string
}

type fetched struct {
	body        []byte
	etag        string
	notModified bool
}

// redactURL is the URL without its query string, user info and fragment: the
// query can carry a token, and messages end up in conditions and Events.
func redactURL(u *url.URL) string {
	var b strings.Builder
	b.WriteString(u.Scheme + "://" + u.Host + u.EscapedPath())
	if u.RawQuery != "" {
		b.WriteString("?" + redactedQuery)
	}
	return b.String()
}

// scrub removes the URL and its query from an error message. Go's url.Error
// prints the full URL otherwise.
func scrub(err error, urls ...*url.URL) string {
	var ue *url.Error
	if errors.As(err, &ue) {
		err = ue.Err
	}
	msg := err.Error()
	for _, u := range urls {
		msg = strings.ReplaceAll(msg, u.String(), redactURL(u))
		if u.RawQuery != "" {
			msg = strings.ReplaceAll(msg, u.RawQuery, redactedQuery)
		}
	}
	return msg
}

// proxyFunc picks the proxy of a request: HTTPS_PROXY, HTTP_PROXY and NO_PROXY.
// Tests replace it.
var proxyFunc = http.ProxyFromEnvironment

// lookupIP resolves a host for the address rules when a proxy is used. Tests
// replace it.
var lookupIP = func(ctx context.Context, host string) ([]netip.Addr, error) {
	return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
}

// checkTargetHost applies the address rules to the host a proxied request is
// for. Without a proxy the dial-time check sees the address actually used; with
// one, the connection goes to the proxy, so the target is resolved here and
// refused if any of its addresses is in a refused range. Residual risk: the
// proxy does its own DNS, so a host whose answer changes between this lookup and
// the proxy's is not covered.
func (f *fetcher) checkTargetHost(ctx context.Context, host string) error {
	if a, err := netip.ParseAddr(host); err == nil {
		return addrCheck(a, f.lim.AllowedCIDRs)
	}
	addrs, err := lookupIP(ctx, host)
	if err != nil {
		return fmt.Errorf("resolving %s: %w", host, err)
	}
	if len(addrs) == 0 {
		return fmt.Errorf("resolving %s: no addresses", host)
	}
	for _, a := range addrs {
		if err := addrCheck(a, f.lim.AllowedCIDRs); err != nil {
			return fmt.Errorf("%s resolves to a refused address: %w", host, err)
		}
	}
	return nil
}

func (f *fetcher) httpClient(withCreds bool, proxy *url.URL) (*http.Client, error) {
	tcfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if withCreds {
		if len(f.tlsCfg.CA) > 0 {
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(f.tlsCfg.CA) {
				return nil, errors.New("certSecretRef: ca.crt holds no PEM certificate")
			}
			tcfg.RootCAs = pool
		}
		if len(f.tlsCfg.Cert) > 0 || len(f.tlsCfg.Key) > 0 {
			c, err := tls.X509KeyPair(f.tlsCfg.Cert, f.tlsCfg.Key)
			if err != nil {
				return nil, fmt.Errorf("certSecretRef: tls.crt/tls.key: %w", err)
			}
			tcfg.Certificates = []tls.Certificate{c}
		}
	}
	d := &net.Dialer{Timeout: dialTimeout}
	var proxyFn func(*http.Request) (*url.URL, error)
	if proxy != nil {
		// The connection goes to the proxy (an in-cluster address is normal);
		// the target host was checked by checkTargetHost instead.
		proxyFn = http.ProxyURL(proxy)
	} else {
		d.Control = dialControl(f.lim.AllowedCIDRs)
	}
	return &http.Client{
		Transport: &http.Transport{
			Proxy:               proxyFn,
			DialContext:         d.DialContext,
			TLSClientConfig:     tcfg,
			TLSHandshakeTimeout: tlsHandshakeTimeout,
			DisableKeepAlives:   true,
		},
		// Redirects are followed by get, hop by hop, so every target is
		// re-checked and credentials can be dropped.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, nil
}

// get fetches the document. etag, if not empty, is sent as If-None-Match.
func (f *fetcher) get(ctx context.Context, etag string) (fetched, error) {
	timeout := f.timeout
	if timeout <= 0 {
		timeout = defaultFetchTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	first := f.url
	u := f.url
	// Once a redirect has left the host the user named, credentials stay
	// dropped for the rest of the chain: A -> B -> A sends A none.
	dropped := false
	for hop := 0; ; hop++ {
		if !strings.EqualFold(u.Host, first.Host) {
			dropped = true
		}
		sameHost := !dropped
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			return fetched{}, fmt.Errorf("GET %s: %s", redactURL(u), scrub(err, u))
		}
		proxy, perr := proxyFunc(req)
		if perr != nil {
			return fetched{}, fmt.Errorf("GET %s: proxy: %s", redactURL(u), scrub(perr, u))
		}
		if proxy != nil {
			if err := f.checkTargetHost(ctx, u.Hostname()); err != nil {
				return fetched{}, fmt.Errorf("GET %s: %s", redactURL(u), scrub(err, u))
			}
		}
		client, err := f.httpClient(sameHost, proxy)
		if err != nil {
			return fetched{}, err
		}
		req.Header.Set("User-Agent", f.ua)
		req.Header.Set("Accept", "application/json")
		if sameHost {
			// Credentials go to the host the user named, never to another one
			// (stricter than Go's default, which keeps them for subdomains).
			f.auth.apply(req.Header)
		}
		if etag != "" {
			req.Header.Set("If-None-Match", etag)
		}
		resp, err := client.Do(req)
		if err != nil {
			return fetched{}, fmt.Errorf("GET %s: %s", redactURL(u), scrub(err, u, first))
		}
		switch resp.StatusCode {
		case http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther, http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
			loc, lerr := resp.Location()
			_ = resp.Body.Close()
			if lerr != nil {
				return fetched{}, fmt.Errorf("GET %s: redirect without a usable Location", redactURL(u))
			}
			if hop >= maxRedirects {
				return fetched{}, fmt.Errorf("GET %s: stopped after %d redirects", redactURL(first), maxRedirects)
			}
			next := loc
			if next.Scheme != schemeHTTP && next.Scheme != schemeHTTPS {
				return fetched{}, fmt.Errorf("GET %s: redirect to %q refused (only http and https)", redactURL(u), next.Scheme)
			}
			if u.Scheme == schemeHTTPS && next.Scheme == schemeHTTP {
				return fetched{}, fmt.Errorf("GET %s: redirect from https to http refused (%s)", redactURL(u), redactURL(next))
			}
			if next.Scheme == schemeHTTP && !f.insecure {
				return fetched{}, fmt.Errorf("GET %s: redirect to http %s refused (the source is not insecure)", redactURL(u), redactURL(next))
			}
			next.User = nil
			u = next
			continue
		case http.StatusNotModified:
			_ = resp.Body.Close()
			if etag == "" {
				return fetched{}, fmt.Errorf("GET %s: 304 without a conditional request", redactURL(u))
			}
			return fetched{notModified: true}, nil
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode/100 != 2 {
			return fetched{}, fmt.Errorf("GET %s: unexpected status %s", redactURL(u), resp.Status)
		}
		if resp.ContentLength > f.lim.MaxResponseBytes {
			return fetched{}, source.Fail(ReasonResponseTooLarge, fmt.Errorf("GET %s: response over %s", redactURL(u), formatBytes(f.lim.MaxResponseBytes)))
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, f.lim.MaxResponseBytes+1))
		if err != nil {
			return fetched{}, fmt.Errorf("GET %s: reading the response: %s", redactURL(u), scrub(err, u, first))
		}
		if int64(len(body)) > f.lim.MaxResponseBytes {
			return fetched{}, source.Fail(ReasonResponseTooLarge, fmt.Errorf("GET %s: response over %s", redactURL(u), formatBytes(f.lim.MaxResponseBytes)))
		}
		return fetched{body: body, etag: resp.Header.Get("ETag")}, nil
	}
}
