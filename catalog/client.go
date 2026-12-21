package catalog

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"time"
)

// ProviderClientOptions controls how a caller reaches approved destinations.
type ProviderClientOptions struct {
	DialContext     func(context.Context, string, string) (net.Conn, error)
	MaxConnsPerHost int
	// Rewrite routes a validated request to a test server. It receives a clone
	// that may carry the provider credential.
	Rewrite func(*http.Request)
}

// NewProviderClient checks every destination and leaves redirects to Send.
// A nil DialContext uses the standard dialer.
func NewProviderClient(destinations Destinations, opts ProviderClientOptions) *http.Client {
	// A reused connection or HTTP/2 stream could retry a request without
	// another admission or quota charge.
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
