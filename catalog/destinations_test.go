package catalog

import (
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
