package catalog

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestEveryBundledCatalogLoadsIntoOneIndex(t *testing.T) {
	paths, err := filepath.Glob("../nebula-connectors/policies/*.json")
	if err != nil || len(paths) < 13 {
		t.Fatalf("bundled catalogs: %v %v", paths, err)
	}
	var catalogs []*Catalog
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(data)
		catalog, err := LoadCatalog(data, hex.EncodeToString(sum[:]))
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		catalogs = append(catalogs, catalog)
	}
	if _, _, err = Index(catalogs); err != nil {
		t.Fatalf("the bundled catalogs cannot share one service: %v", err)
	}
}

func TestCatalogsThatShareAQuotaBucketMustAgreeOnItsSize(t *testing.T) {
	other := func(change func(*QuotaRule)) *Catalog {
		return testCatalog(t, func(a *Artifact) {
			a.Provider = "other"
			change(&a.Operations[0].Quotas[0])
		})
	}
	if _, _, err := Index([]*Catalog{testCatalog(t, nil), other(func(q *QuotaRule) { q.Cost = 2 })}); err != nil {
		t.Fatalf("catalogs that charge one bucket differently were refused: %v", err)
	}
	for size, change := range map[string]func(*QuotaRule){
		"capacity":    func(q *QuotaRule) { q.Capacity = 11 },
		"window":      func(q *QuotaRule) { q.WindowSeconds = 61 },
		"concurrency": func(q *QuotaRule) { q.Concurrency = 3 },
	} {
		if _, _, err := Index([]*Catalog{testCatalog(t, nil), other(change)}); !errors.Is(err, ErrPolicy) {
			t.Fatalf("catalogs that disagree on one bucket's %s were accepted: %v", size, err)
		}
	}
}

func TestSlackInventoryCatalogRestrictsChannelsAndOperations(t *testing.T) {
	data, err := os.ReadFile("../nebula-connectors/policies/slack-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	catalog, err := LoadCatalog(data, hex.EncodeToString(sum[:]))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ operation, args, method, url string }{
		{"auth.test", `{}`, "POST", "https://slack.com/api/auth.test"},
		{"conversations.info", `{"channel":"G2"}`, "GET", "https://slack.com/api/conversations.info?channel=G2"},
		{"conversations.history", `{"channel":"C1","limit":"15","cursor":"opaque&token=secret"}`, "GET", "https://slack.com/api/conversations.history?channel=C1&cursor=opaque%26token%3Dsecret&limit=15"},
		{"conversations.replies", `{"channel":"C1","limit":"15","ts":"1700000000.000001"}`, "GET", "https://slack.com/api/conversations.replies?channel=C1&limit=15&ts=1700000000.000001"},
	} {
		t.Run(tc.operation, func(t *testing.T) {
			plan, err := catalog.Plan(tc.operation, json.RawMessage(tc.args), []string{"C1", "G2"})
			if err != nil {
				t.Fatal(err)
			}
			if plan.URL.String() != tc.url || plan.Method != tc.method || plan.Caller != "runner" || plan.Credential != "bearer" {
				t.Fatalf("unexpected plan: %+v", plan)
			}
			if tc.operation != "auth.test" && plan.Resources["channel"] == "" {
				t.Fatal("channel missing from request journal")
			}
		})
	}
	for _, tc := range []struct{ operation, args string }{
		{"conversations.history", `{"channel":"C3","limit":"15"}`},
		{"conversations.history", `{"channel":"C1","limit":"1000"}`},
		{"conversations.history", `{"channel":"C1","limit":"15","token":"customer-token"}`},
		{"conversations.history", `{"channel":"C1","limit":"15","latest":"1700000000.000001"}`},
		{"conversations.replies", `{"channel":"C1","limit":"15","ts":"bad"}`},
		{"conversations.list", `{}`}, {"chat.postMessage", `{}`},
		{"auth.test", `{"url":"https://private.example"}`},
	} {
		if _, err := catalog.Plan(tc.operation, json.RawMessage(tc.args), []string{"C1", "G2"}); err == nil {
			t.Fatalf("unapproved operation/arguments accepted: %s %s", tc.operation, tc.args)
		}
	}
}
