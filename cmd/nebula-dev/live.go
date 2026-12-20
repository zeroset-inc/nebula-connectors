package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"time"

	"github.com/zeroset-inc/nebula-connectors/catalog"
)

// issuedCursor is a listing cursor a live provider reply issued, kept by its
// SHA-256 as the hosted service keeps it.
type issuedCursor struct {
	Container string `json:"container"`
	Recursive bool   `json:"recursive"`
	Cursor    string `json:"cursor,omitempty"`
}

// send makes a live provider request the way the hosted service does and
// returns its reply in the fixture format, after record has added it to the
// capture. Provider requests go out one at a time, so a capture replays in
// order, and the state lock is released while one is in flight, so lease
// renewals are still answered. A reply that arrives after the connector has
// gone, such as at the run deadline, stays out of the capture, which holds
// only what the connector received.
func (s *service) send(ctx context.Context, plan catalog.Plan, record func(reply any)) (any, error) {
	container, held, recursive, err := s.admit(plan.Cursor)
	if err != nil {
		return nil, err
	}
	request, err := plan.NewRequest(ctx, held)
	if err != nil {
		return nil, err
	}
	if plan.Credential == "bearer" {
		request.Header.Set("Authorization", "Bearer "+s.token)
	}
	fmt.Fprintln(os.Stderr, plan.Operation)
	s.mu.Unlock()
	s.sending.Lock()
	defer s.sending.Unlock()
	ctx, cancel := context.WithTimeout(ctx, time.Duration(plan.TimeoutSeconds)*time.Second)
	defer cancel()
	exchange := catalog.Send(ctx, s.client, request.WithContext(ctx), plan)
	s.mu.Lock()
	if err := request.Context().Err(); err != nil {
		return nil, err
	}
	if plan.Cursor != nil && exchange.State == "complete" {
		if digest, value := catalog.IssuedCursor(exchange.Body, plan.Cursor.Reply); digest != "" {
			s.cursors[digest] = issuedCursor{Container: container, Recursive: recursive, Cursor: value}
		}
	}
	reply, err := fixtureReply(exchange, plan)
	if err != nil {
		return nil, err
	}
	record(reply)
	return reply, nil
}

// admit returns the container a bound listing lists and, for a request that
// names its cursor only by SHA-256, the cursor held for it. Like the hosted
// service, it continues only a cursor issued to this connection for a
// container that is still selected, and one issued by a listing below its
// container only while the scope includes that container's subfolders.
func (s *service) admit(cursor *catalog.ListingCursor) (container, held string, recursive bool, err error) {
	if cursor == nil {
		return "", "", false, nil
	}
	if cursor.Presented == "" {
		if cursor.Container == "" || cursor.Held {
			return "", "", false, catalog.ErrPolicy
		}
		return cursor.Container, "", cursor.Recursive, nil
	}
	issued, ok := s.cursors[cursor.Presented]
	recursive = issued.Recursive || cursor.Recursive
	if !ok || !slices.Contains(s.filter.Containers, issued.Container) || cursor.Container != "" && cursor.Container != issued.Container ||
		cursor.Held && (cursor.Container == "" || issued.Cursor == "") || recursive && !s.filter.IncludesSubfolders(issued.Container) {
		return "", "", false, catalog.ErrPolicy
	}
	if cursor.Held {
		held = issued.Cursor
	}
	return issued.Container, held, recursive, nil
}

// fixtureReply is the reply a fixture scripts for an exchange: the provider's
// JSON or text, a downloaded file's size and digest, or the failure the hosted
// service reports to the connector.
func fixtureReply(exchange catalog.Exchange, plan catalog.Plan) (any, error) {
	switch {
	case exchange.State != "complete":
		return object{"provider_status": exchange.Status, "code": exchange.Failure,
			"retryable": exchange.Retryable(), "retry_after_seconds": exchange.RetryAfterSeconds()}, nil
	case plan.File:
		return object{"byte_length": len(exchange.Body), "sha256": exchange.SHA256}, nil
	case plan.Text:
		return string(exchange.Body), nil
	}
	var body any
	decoder := json.NewDecoder(bytes.NewReader(exchange.Body))
	decoder.UseNumber()
	err := decoder.Decode(&body)
	return body, err
}

// providerClient returns the client live mode sends provider requests with.
// Like the hosted service's, it never follows a redirect itself, ignores proxy
// settings, opens a new HTTP/1.1 connection for each request so none is
// retried unseen, asks for no compression so limits apply to the bytes a
// provider sends, and refuses a destination the catalog does not name. A
// stand-in, used by tests, must be a loopback HTTP address; requests go there
// with the provider's host in the Host header.
func providerClient(destinations catalog.Destinations, standIn string) (*http.Client, error) {
	protocols := &http.Protocols{}
	protocols.SetHTTP1(true)
	transport := providerTransport{destinations: destinations, next: &http.Transport{Proxy: nil,
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}, Protocols: protocols, DisableKeepAlives: true,
		TLSHandshakeTimeout: 5 * time.Second, ResponseHeaderTimeout: 10 * time.Second, MaxResponseHeaderBytes: 32768,
		DisableCompression: true}}
	if standIn != "" {
		u, err := url.Parse(standIn)
		if err != nil || u.Scheme != "http" || u.Path != "" || !net.ParseIP(u.Hostname()).IsLoopback() {
			return nil, errors.New("NEBULA_DEV_PROVIDER_URL must be http:// and a loopback IP address")
		}
		transport.standIn = u
	}
	return &http.Client{Transport: transport, Timeout: 2 * time.Minute,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, nil
}

type providerTransport struct {
	destinations catalog.Destinations
	standIn      *url.URL
	next         http.RoundTripper
}

func (t providerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if err := t.destinations.Validate(r.URL); err != nil {
		if r.Body != nil {
			r.Body.Close()
		}
		return nil, err
	}
	if t.standIn != nil {
		r = r.Clone(r.Context())
		r.Host = r.URL.Host
		r.URL.Scheme, r.URL.Host = t.standIn.Scheme, t.standIn.Host
	}
	return t.next.RoundTrip(r)
}
