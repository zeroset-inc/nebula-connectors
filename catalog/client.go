package catalog

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"time"
)

// ProviderClientOptions controls how the client reaches approved destinations.
// The zero value uses the standard dialer with no per-host connection limit.
type ProviderClientOptions struct {
	DialContext     func(context.Context, string, string) (net.Conn, error)
	MaxConnsPerHost int
	// Rewrite is for test servers only. It runs after destination checks
	// on a cloned request that may carry a provider credential.
	Rewrite func(*http.Request)
}

// NewProviderClient checks the URL and Host on each request and leaves
// redirects to [Send].
func NewProviderClient(destinations Destinations, opts ProviderClientOptions) *http.Client {
	// Go can retry a request on a reused connection or over HTTP/2
	// without another admission or quota charge.
	protocols := &http.Protocols{}
	protocols.SetHTTP1(true)
	transport := &http.Transport{
		DialContext:            opts.DialContext,
		MaxConnsPerHost:        opts.MaxConnsPerHost,
		TLSClientConfig:        &tls.Config{MinVersion: tls.VersionTLS12},
		Protocols:              protocols,
		DisableKeepAlives:      true,
		TLSHandshakeTimeout:    5 * time.Second,
		ResponseHeaderTimeout:  10 * time.Second,
		MaxResponseHeaderBytes: 32768,
		// Response limits count the bytes the provider sends.
		DisableCompression: true,
	}
	return &http.Client{
		Transport:     destinationTransport{transport, destinations, opts.Rewrite},
		Timeout:       2 * time.Minute,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

type destinationTransport struct {
	*http.Transport
	destinations Destinations
	rewrite      func(*http.Request)
}

func (t destinationTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if t.destinations.Validate(r.URL) != nil || r.Host != "" && r.Host != r.URL.Host {
		if r.Body != nil {
			r.Body.Close()
		}
		return nil, ErrDestination
	}
	if t.rewrite != nil {
		r = r.Clone(r.Context())
		t.rewrite(r)
	}
	return t.Transport.RoundTrip(r)
}
