package catalog

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"

	"github.com/zeroset-inc/nebula-connectors/scope"
)

type Request struct {
	MaxResponseBytes *int64          `json:"max_response_bytes,omitempty"`
	ID               string          `json:"id"`
	Operation        string          `json:"operation"`
	Arguments        json.RawMessage `json:"arguments"`
}

// BoundedPlan applies the caller, selection and response limits before any I/O.
func (c *Catalog) BoundedPlan(selected scope.Filter, input Request, caller string, file bool) (Plan, error) {
	if c == nil {
		return Plan{}, ErrPolicy
	}
	plan, err := c.Plan(input.Operation, input.Arguments, selected.Containers)
	if err != nil || plan.Caller != caller || plan.File != file || plan.Recursive && !selected.IncludesSubfolders(plan.Container) {
		return Plan{}, ErrPolicy
	}
	if input.MaxResponseBytes != nil {
		if *input.MaxResponseBytes < 1 {
			return Plan{}, ErrPolicy
		}
		plan.MaxResponseBytes = min(plan.MaxResponseBytes, *input.MaxResponseBytes)
	}
	return plan, nil
}

// NewRequest constructs a single request. The caller owns authorization and redirect handling.
func (p Plan) NewRequest(ctx context.Context, heldCursor string) (*http.Request, error) {
	body := p.Body
	if p.Cursor != nil && p.Cursor.Held {
		var err error
		body, err = p.heldBody(heldCursor)
		if err != nil {
			return nil, ErrPolicy
		}
	}
	req, err := http.NewRequestWithContext(ctx, p.Method, p.URL.String(), bytes.NewReader(body))
	if err != nil {
		return nil, ErrPolicy
	}
	req.Header = p.Headers.Clone()
	return req, nil
}

// Index checks that shared quota buckets agree and collects approved destinations.
func Index(catalogs []*Catalog) (map[string]*Catalog, Destinations, error) {
	index := make(map[string]*Catalog)
	hosts, redirects := map[string]bool{}, map[string]bool{}
	buckets := map[[3]string][3]int64{}
	for _, catalog := range catalogs {
		if catalog == nil || index[catalog.provider] != nil {
			return nil, Destinations{}, ErrPolicy
		}
		index[catalog.provider] = catalog
		for _, operation := range catalog.operations {
			hosts[operation.definition.Host] = true
			for _, pattern := range operation.definition.RedirectHosts {
				redirects[pattern] = true
			}
			for _, q := range operation.definition.Quotas {
				bucket, size := [3]string{q.Namespace, q.Scope, q.Name}, [3]int64{q.Capacity, q.WindowSeconds, q.Concurrency}
				if shared, ok := buckets[bucket]; ok && shared != size {
					return nil, Destinations{}, ErrPolicy
				}
				buckets[bucket] = size
			}
		}
	}
	var destinations Destinations
	for host := range hosts {
		destinations.Hosts = append(destinations.Hosts, host)
	}
	for pattern := range redirects {
		destinations.Redirects = append(destinations.Redirects, pattern)
	}
	return index, destinations, nil
}

// ReadResponse reads a response body up to the plan's limit and reports
// whether the body exceeds it. A file with a declared length is read into a
// buffer of exactly that size, so a large file is held once, and one declared
// over the limit is not read at all.
func ReadResponse(response *http.Response, plan Plan) ([]byte, bool, error) {
	if plan.File && response.StatusCode < 300 && response.ContentLength >= 0 {
		if response.ContentLength > plan.MaxResponseBytes {
			return nil, true, nil
		}
		body := make([]byte, response.ContentLength)
		read, err := io.ReadFull(response.Body, body)
		return body[:read], false, err
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, plan.MaxResponseBytes+1))
	return body, len(body) > int(plan.MaxResponseBytes), err
}

// FollowRedirect requests a redirect's target, such as a pre-authorized
// download URL, without the provider credential. The target must be HTTPS on
// a host the operation allows.
func FollowRedirect(ctx context.Context, client *http.Client, redirect *http.Response, hosts []string) (*http.Response, error) {
	location, err := redirect.Location()
	_, _ = io.Copy(io.Discard, io.LimitReader(redirect.Body, 65536))
	redirect.Body.Close()
	if err != nil || location.Scheme != "https" || location.User != nil || location.Port() != "" && location.Port() != "443" || !RedirectAllowed(hosts, location.Hostname()) {
		return nil, ErrDestination
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, location.String(), nil)
	if err != nil {
		return nil, ErrDestination
	}
	return client.Do(request)
}
