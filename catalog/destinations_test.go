package catalog

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

func TestConstructedURLsMustMatchExactAuthority(t *testing.T) {
	d := Destinations{Hosts: []string{"provider.example"}}
	for _, value := range []string{"http://provider.example/x", "https://provider.example.evil/x", "https://user@provider.example/x", "https://provider.example:444/x", "https://provider.example./x", "https://PROVIDER.example/x", "https://provider.example/x#fragment"} {
		u, err := url.Parse(value)
		if err == nil && d.Validate(u) == nil {
			t.Fatalf("unsafe URL accepted: %s", value)
		}
	}
	u, _ := url.Parse("https://provider.example:443/v1/items?q=ok")
	if err := d.Validate(u); err != nil {
		t.Fatal(err)
	}
}

func TestProviderClientRejectsHostOverridesBeforeDial(t *testing.T) {
	client := NewProviderClient(Destinations{Hosts: []string{"provider.example"}}, ProviderClientOptions{
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			t.Error("dialed despite a mismatched Host header")
			return nil, ErrDestination
		},
	})
	req, err := http.NewRequest("GET", "https://provider.example/item", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = "other.example"
	if _, err := client.Do(req); !errors.Is(err, ErrDestination) {
		t.Fatalf("Host override: %v", err)
	}
}

func TestProviderClientUsesFreshHTTP1WithoutCompressionEvenWhenHTTP2IsAvailable(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 1 || !r.Close || r.Header.Get("Accept-Encoding") != "" {
			t.Errorf("expected fresh HTTP/1 without compression, got %s %v", r.Proto, r.Header)
		}
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	client := NewProviderClient(Destinations{Hosts: []string{"api.example.com"}}, ProviderClientOptions{
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
		},
	})
	client.Transport.(destinationTransport).TLSClientConfig.RootCAs = server.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
	response, err := client.Get("https://api.example.com/item")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
}
