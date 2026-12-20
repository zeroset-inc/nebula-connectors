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

type issuedCursor struct {
	Container string `json:"container"`
	Recursive bool   `json:"recursive"`
	Cursor    string `json:"cursor,omitempty"`
}

func (s *service) send(ctx context.Context, plan catalog.Plan) (any, error) {
	container, held, recursive, err := s.admit(plan.Cursor)
	if err != nil {
		return nil, err
	}
	fmt.Fprintln(os.Stderr, plan.Operation)
	// Lease renewals must stay answerable while a provider request is in flight.
	s.mu.Unlock()
	s.sending.Lock()
	defer s.sending.Unlock()
	requestCtx, cancel := context.WithTimeout(ctx, time.Duration(plan.TimeoutSeconds)*time.Second)
	defer cancel()
	exchange := catalog.Send(requestCtx, s.client, plan, held, s.token)
	s.mu.Lock()
	if connectorLeft := ctx.Err(); connectorLeft != nil {
		return nil, connectorLeft
	}
	if digest, value := exchange.IssuedCursor(plan); digest != "" {
		s.cursors[digest] = issuedCursor{Container: container, Recursive: recursive, Cursor: value}
	}
	return fixtureReply(exchange, plan)
}

// admit applies the hosted journal's rules for continuing a listing cursor.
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
	stillSelected := ok && slices.Contains(s.filter.Containers, issued.Container)
	sameContainer := cursor.Container == "" || cursor.Container == issued.Container
	heldForContainer := !cursor.Held || cursor.Container != "" && issued.Cursor != ""
	subfoldersInScope := !recursive || s.filter.IncludesSubfolders(issued.Container)
	if !stillSelected || !sameContainer || !heldForContainer || !subfoldersInScope {
		return "", "", false, catalog.ErrPolicy
	}
	if cursor.Held {
		held = issued.Cursor
	}
	return issued.Container, held, recursive, nil
}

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

// providerClient is configured like the hosted service's provider client.
func providerClient(destinations catalog.Destinations, standIn string) (*http.Client, error) {
	protocols := &http.Protocols{}
	protocols.SetHTTP1(true)
	transport := providerTransport{destinations: destinations, next: &http.Transport{
		Proxy:           nil,
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12},
		Protocols:       protocols,
		// A reused connection could be retried without the harness seeing it.
		DisableKeepAlives:      true,
		TLSHandshakeTimeout:    5 * time.Second,
		ResponseHeaderTimeout:  10 * time.Second,
		MaxResponseHeaderBytes: 32768,
		// Response limits count the bytes the provider sends.
		DisableCompression: true,
	}}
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
