package catalog

import (
	"errors"
	"net/url"
	"slices"
	"strings"
)

var ErrDestination = errors.New("destination_denied")

// Destinations are the exact hosts operations call and the redirect host
// patterns their responses may point to.
type Destinations struct {
	Hosts     []string
	Redirects []string
}

func (d Destinations) Allows(host string) bool {
	return slices.Contains(d.Hosts, host) || RedirectAllowed(d.Redirects, host)
}

func (d Destinations) Validate(u *url.URL) error {
	if u == nil || u.Scheme != "https" || u.Opaque != "" || u.User != nil || u.Fragment != "" || u.Host == "" || u.Port() != "" && u.Port() != "443" {
		return ErrDestination
	}
	host := u.Hostname()
	if host != strings.ToLower(host) || strings.HasSuffix(host, ".") || !d.Allows(host) {
		return ErrDestination
	}
	if strings.ContainsAny(u.Host, "\\\r\n\t%") {
		return ErrDestination
	}
	return nil
}
