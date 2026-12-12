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

func (f *fetcher) httpClient(withCreds bool) (*http.Client, error) {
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
	d := &net.Dialer{Timeout: dialTimeout, Control: dialControl(f.lim.AllowedCIDRs)}
	return &http.Client{
		Transport: &http.Transport{
			// No proxy: the address rules apply to the host the feed names, not
			// to a proxy in front of it.
			Proxy:               nil,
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
	for hop := 0; ; hop++ {
		sameHost := strings.EqualFold(u.Host, first.Host)
		client, err := f.httpClient(sameHost)
		if err != nil {
			return fetched{}, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			return fetched{}, fmt.Errorf("GET %s: %s", redactURL(u), scrub(err, u))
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
			if next.Scheme != "http" && next.Scheme != "https" {
				return fetched{}, fmt.Errorf("GET %s: redirect to %q refused (only http and https)", redactURL(u), next.Scheme)
			}
			if u.Scheme == "https" && next.Scheme == "http" {
				return fetched{}, fmt.Errorf("GET %s: redirect from https to http refused (%s)", redactURL(u), redactURL(next))
			}
			if next.Scheme == "http" && !f.insecure {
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
		defer resp.Body.Close()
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
