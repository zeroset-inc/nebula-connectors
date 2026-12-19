package catalog

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"slices"
	"strings"
	"testing"
)

func testCatalog(t *testing.T, change func(*Artifact)) *Catalog {
	t.Helper()
	c, err := loadTestCatalog(t, change)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func loadTestCatalog(t *testing.T, change func(*Artifact)) (*Catalog, error) {
	t.Helper()
	artifact := Artifact{Version: 1, Provider: "test", Revision: "v1", Operations: []Operation{{ID: "file", Caller: "runner", Method: "GET", Host: "api.example.com", Path: "/drives/{drive}/items/{item}", Arguments: json.RawMessage(`{"type":"object","properties":{"drive":{"type":"string"},"item":{"type":"string"},"page":{"type":"string"}},"required":["drive","item"],"additionalProperties":false}`), Query: map[string]string{"page": "page"}, ContainerArgument: "drive", Credential: "bearer", MaxResponseBytes: 1024, TimeoutSeconds: 10, Quotas: []QuotaRule{{Namespace: "test", Scope: "app", Name: "reads", Cost: 1, Capacity: 10, WindowSeconds: 60, Concurrency: 2}}}}}
	if change != nil {
		change(&artifact)
	}
	data, err := json.Marshal(artifact)
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256(data)
	return LoadCatalog(data, hex.EncodeToString(hash[:]))
}

func bundled(t *testing.T, file string) *Catalog {
	t.Helper()
	data, err := os.ReadFile("../nebula-connectors/policies/" + file)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	c, err := LoadCatalog(data, hex.EncodeToString(sum[:]))
	if err != nil {
		t.Fatal(file, err)
	}
	return c
}

func TestLoadCatalogRefusesUnsafeOperations(t *testing.T) {
	if _, err := loadTestCatalog(t, nil); err != nil {
		t.Fatalf("the unchanged operation was refused: %v", err)
	}
	for name, change := range map[string]func(*Operation){
		"a control operation bound to a container":   func(o *Operation) { o.Caller = "control" },
		"a file over the transfer bound":             func(o *Operation) { o.Response, o.MaxResponseBytes = "file", MaxFileBytes+1 },
		"a file for a setup listing":                 func(o *Operation) { o.Response, o.Caller, o.ContainerArgument = "file", "control", "" },
		"a file from a POST":                         func(o *Operation) { o.Response, o.Method = "file", "POST" },
		"an inline reply of file size":               func(o *Operation) { o.MaxResponseBytes = maxInlineResponseBytes + 1 },
		"an unknown response kind":                   func(o *Operation) { o.Response = "binary" },
		"recursion without a container":              func(o *Operation) { o.Recursive, o.ContainerArgument = true, "" },
		"a query template with a stray brace":        func(o *Operation) { o.QueryTemplates = map[string]string{"q": "'{drive' in parents"} },
		"a query template with only a closing brace": func(o *Operation) { o.QueryTemplates = map[string]string{"q": "drive} in parents"} },
		"a query template shadowing a query":         func(o *Operation) { o.QueryTemplates = map[string]string{"page": "{drive}"} },
		"an array body template":                     func(o *Operation) { o.Method, o.BodyTemplate = "POST", json.RawMessage(`["{drive}"]`) },
		"a placeholder inside a body string":         func(o *Operation) { o.Method, o.BodyTemplate = "POST", json.RawMessage(`{"path":"/x/{drive}"}`) },
		"a body template with a stray brace":         func(o *Operation) { o.Method, o.BodyTemplate = "POST", json.RawMessage(`{"path":"{drive"}`) },
		"a redirect to any host":                     func(o *Operation) { o.RedirectHosts = []string{"*"} },
		"a redirect host with a trailing dot":        func(o *Operation) { o.RedirectHosts = []string{"*.com.", "sharepoint.com"} },
		"a redirect host with an empty label":        func(o *Operation) { o.RedirectHosts = []string{"evil..com"} },
		"an upper-case redirect host":                func(o *Operation) { o.RedirectHosts = []string{"*.Sharepoint.com"} },
		"a redirect URL in place of a host":          func(o *Operation) { o.RedirectHosts = []string{"https://tenant.sharepoint.com"} },
	} {
		if _, err := loadTestCatalog(t, func(a *Artifact) { change(&a.Operations[0]) }); !errors.Is(err, ErrPolicy) {
			t.Errorf("loaded %s: %v", name, err)
		}
	}
}

func TestFileResponsesMayBeLarge(t *testing.T) {
	file := testCatalog(t, func(a *Artifact) { a.Operations[0].Response, a.Operations[0].MaxResponseBytes = "file", MaxFileBytes })
	plan, err := file.Plan("file", json.RawMessage(`{"drive":"selected","item":"abc"}`), []string{"selected"})
	if err != nil || !plan.File || plan.Text || plan.MaxResponseBytes != MaxFileBytes {
		t.Fatalf("file plan: %+v %v", plan, err)
	}
	if plan, err = testCatalog(t, nil).Plan("file", json.RawMessage(`{"drive":"selected","item":"abc"}`), []string{"selected"}); err != nil || plan.File {
		t.Fatalf("an inline reply planned as a file: %+v %v", plan, err)
	}
}

func TestApprovedPlanBindsResourceAndRejectsURLInjection(t *testing.T) {
	c := testCatalog(t, nil)
	p, err := c.Plan("file", json.RawMessage(`{"drive":"selected","item":"abc","page":"x&host=private"}`), []string{"selected"})
	if err != nil {
		t.Fatal(err)
	}
	if p.URL.String() != "https://api.example.com/drives/selected/items/abc?page=x%26host%3Dprivate" {
		t.Fatal(p.URL)
	}
	for _, args := range []string{`{"drive":"other","item":"abc"}`, `{"drive":"selected","item":".."}`, `{"drive":"selected","item":"%2e%2e"}`, `{"drive":"selected","item":"a/b"}`, `{"drive":"selected","item":"a","url":"https://evil.test"}`, `{"drive":"selected","item":"a","item":"b"}`} {
		if _, err = c.Plan("file", json.RawMessage(args), []string{"selected"}); err == nil {
			t.Fatalf("unsafe arguments accepted: %s", args)
		}
	}
	if _, err = c.Plan("unapproved", json.RawMessage(`{}`), nil); err == nil {
		t.Fatal("unknown operation accepted")
	}
	if _, err = LoadCatalog([]byte(`{}`), strings.Repeat("0", 64)); err == nil {
		t.Fatal("artifact digest mismatch accepted")
	}
}

func TestPolicyBodyPreservesNumericArguments(t *testing.T) {
	c := testCatalog(t, func(a *Artifact) {
		o := &a.Operations[0]
		o.Method = "POST"
		o.Path = "/search"
		o.ContainerArgument = ""
		o.Query = nil
		o.BodyArgument = "body"
		o.Arguments = json.RawMessage(`{"type":"object","properties":{"body":{"type":"object","properties":{"id":{"type":"integer"}},"required":["id"],"additionalProperties":false}},"required":["body"],"additionalProperties":false}`)
	})
	p, err := c.Plan("file", json.RawMessage(`{"body":{"id":9007199254740993}}`), nil)
	if err != nil || string(p.Body) != `{"id":9007199254740993}` {
		t.Fatalf("body changed: %s %v", p.Body, err)
	}
}

func TestPolicyBoundsRenderedURLBeforeExpansion(t *testing.T) {
	c := testCatalog(t, func(a *Artifact) {
		for _, key := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
			a.Operations[0].Query[key] = "page"
		}
	})
	args, _ := json.Marshal(map[string]string{"drive": "selected", "item": "object", "page": strings.Repeat("x", 3000)})
	if _, err := c.Plan("file", args, []string{"selected"}); err == nil {
		t.Fatal("expanded query exceeded URL budget")
	}
	args, _ = json.Marshal(map[string]string{"drive": "selected", "item": "object", "page": strings.Repeat("?", 1000)})
	if _, err := c.Plan("file", args, []string{"selected"}); err == nil {
		t.Fatal("escaped query exceeded URL budget")
	}
}

func TestQueryTemplateFillsOnlyIdentifierArgumentsIntoTheQuery(t *testing.T) {
	c := testCatalog(t, func(a *Artifact) {
		a.Operations[0].QueryTemplates = map[string]string{"q": "'{drive}' in parents and trashed = false"}
	})
	p, err := c.Plan("file", json.RawMessage(`{"drive":"F1-x_y","item":"abc"}`), []string{"F1-x_y"})
	if err != nil {
		t.Fatal(err)
	}
	if p.URL.Query().Get("q") != "'F1-x_y' in parents and trashed = false" {
		t.Fatal(p.URL)
	}
	injected := "F1' or 'x' in owners or '1"
	if _, err = c.Plan("file", json.RawMessage(`{"drive":"`+injected+`","item":"abc"}`), []string{injected}); !errors.Is(err, ErrPolicy) {
		t.Fatalf("quoted argument filled a template: %v", err)
	}
}

func TestDriveCatalogPinsListingsToSelectedFoldersAndReadsTextExports(t *testing.T) {
	c := bundled(t, "google-drive-v1.json")
	const listing = `"pageSize":"2","fields":"nextPageToken,incompleteSearch,files(id,name,mimeType,createdTime,modifiedTime,version,size,webViewLink)","supportsAllDrives":"true","includeItemsFromAllDrives":"true"`
	p, err := c.Plan("files.list", json.RawMessage(`{"folder":"F1",`+listing+`}`), []string{"F1"})
	if err != nil {
		t.Fatal(err)
	}
	if p.URL.Host != "www.googleapis.com" || p.URL.Path != "/drive/v3/files" || p.URL.Query().Get("q") != "'F1' in parents and trashed = false and mimeType != 'application/vnd.google-apps.folder'" || p.Text {
		t.Fatalf("listing %s", p.URL)
	}
	if _, err = c.Plan("files.list", json.RawMessage(`{"folder":"F2",`+listing+`}`), []string{"F1"}); !errors.Is(err, ErrPolicy) {
		t.Fatalf("an unselected folder was listed: %v", err)
	}
	export, err := c.Plan("files.export", json.RawMessage(`{"file":"D1","mimeType":"text/plain"}`), []string{"F1"})
	if err != nil || !export.Text || export.URL.Path != "/drive/v3/files/D1/export" || export.MaxResponseBytes != 196608 {
		t.Fatalf("export %+v %v", export, err)
	}
	if _, err = c.Plan("files.export", json.RawMessage(`{"file":"D1","mimeType":"application/pdf"}`), []string{"F1"}); !errors.Is(err, ErrPolicy) {
		t.Fatalf("a binary export was allowed: %v", err)
	}
}

func TestGmailCatalogPinsListingsToSelectedLabels(t *testing.T) {
	c := bundled(t, "gmail-v1.json")
	p, err := c.Plan("users.messages.list", json.RawMessage(`{"label":"INBOX","maxResults":"4","pageToken":"p2"}`), []string{"INBOX"})
	if err != nil {
		t.Fatal(err)
	}
	if p.URL.String() != "https://gmail.googleapis.com/gmail/v1/users/me/messages?labelIds=INBOX&maxResults=4&pageToken=p2" {
		t.Fatalf("listing %s", p.URL)
	}
	if _, err = c.Plan("users.messages.list", json.RawMessage(`{"label":"SPAM","maxResults":"4"}`), []string{"INBOX"}); !errors.Is(err, ErrPolicy) {
		t.Fatalf("an unselected label was listed: %v", err)
	}
	read, err := c.Plan("users.messages.get", json.RawMessage(`{"message":"18c2f0a1","format":"full"}`), []string{"INBOX"})
	if err != nil || read.Text || read.URL.String() != "https://gmail.googleapis.com/gmail/v1/users/me/messages/18c2f0a1?format=full" {
		t.Fatalf("message read %+v %v", read, err)
	}
	if _, err = c.Plan("users.messages.get", json.RawMessage(`{"message":"18c2f0a1","format":"raw"}`), []string{"INBOX"}); !errors.Is(err, ErrPolicy) {
		t.Fatalf("a raw message read was allowed: %v", err)
	}
	history, err := c.Plan("users.history.list", json.RawMessage(`{"label":"INBOX","startHistoryId":"9000","maxResults":"4"}`), []string{"INBOX"})
	if err != nil || history.URL.String() != "https://gmail.googleapis.com/gmail/v1/users/me/history?labelId=INBOX&maxResults=4&startHistoryId=9000" {
		t.Fatalf("history read %+v %v", history, err)
	}
	for _, arguments := range []string{
		`{"label":"SPAM","startHistoryId":"9000","maxResults":"4"}`,
		`{"label":"INBOX","startHistoryId":"9000","maxResults":"100"}`,
	} {
		if _, err = c.Plan("users.history.list", json.RawMessage(arguments), []string{"INBOX"}); !errors.Is(err, ErrPolicy) {
			t.Fatalf("history read %s was allowed: %v", arguments, err)
		}
	}
}

func TestContainerTemplateBindsTeamAndChannelTogether(t *testing.T) {
	c := testCatalog(t, func(a *Artifact) {
		op := &a.Operations[0]
		op.Path = "/teams/{team}/channels/{channel}/messages"
		op.Arguments = json.RawMessage(`{"type":"object","properties":{"team":{"type":"string"},"channel":{"type":"string"}},"required":["team","channel"],"additionalProperties":false}`)
		op.Query, op.ContainerArgument, op.ContainerTemplate = nil, "", "{team}~{channel}"
	})
	selected := []string{"T1~19:general@thread.tacv2"}
	p, err := c.Plan("file", json.RawMessage(`{"team":"T1","channel":"19:general@thread.tacv2"}`), selected)
	if err != nil || p.URL.Path != "/teams/T1/channels/19:general@thread.tacv2/messages" || p.Container != selected[0] {
		t.Fatalf("selected channel: %v %q %v", p.URL, p.Container, err)
	}
	for _, args := range []string{`{"team":"T2","channel":"19:general@thread.tacv2"}`, `{"team":"T1","channel":"19:other@thread.tacv2"}`, `{"team":"T1~19:general@thread.tacv2","channel":""}`} {
		if _, err = c.Plan("file", json.RawMessage(args), selected); !errors.Is(err, ErrPolicy) {
			t.Fatalf("unselected pair planned: %s %v", args, err)
		}
	}
}

func TestWildcardRedirectHostMatchesOnlySubdomains(t *testing.T) {
	if !redirectAllowed([]string{"*.sharepoint.com"}, "contoso-my.sharepoint.com") || redirectAllowed([]string{"*.sharepoint.com"}, "sharepoint.com") || redirectAllowed([]string{"*.sharepoint.com"}, "evilsharepoint.com") {
		t.Fatal("wildcard redirect host matching")
	}
}

func TestMicrosoftCatalogsBindListingsToSelectedContainers(t *testing.T) {
	teams, sharepoint := bundled(t, "teams-v1.json"), bundled(t, "sharepoint-v1.json")
	channel := []string{"T1~19:general@thread.tacv2"}
	list, err := teams.Plan("messages.list", json.RawMessage(`{"team":"T1","channel":"19:general@thread.tacv2","top":"1"}`), channel)
	if err != nil || list.URL.Path != "/v1.0/teams/T1/channels/19:general@thread.tacv2/messages" {
		t.Fatalf("Teams listing %v %v", list.URL, err)
	}
	if _, err = teams.Plan("messages.list", json.RawMessage(`{"team":"T2","channel":"19:general@thread.tacv2","top":"1"}`), channel); !errors.Is(err, ErrPolicy) {
		t.Fatalf("a channel in another team was listed: %v", err)
	}
	content, err := sharepoint.Plan("drives.items.content", json.RawMessage(`{"drive":"b!lib1","file":"T1"}`), []string{"b!lib1"})
	if err != nil || !content.Text || !slices.Equal(content.RedirectHosts, []string{"*.sharepoint.com"}) {
		t.Fatalf("SharePoint download %+v %v", content, err)
	}
	if _, err = sharepoint.Plan("drives.items.content", json.RawMessage(`{"drive":"b!other","file":"T1"}`), []string{"b!lib1"}); !errors.Is(err, ErrPolicy) {
		t.Fatalf("a file in an unselected library was read: %v", err)
	}
	read, err := bundled(t, "outlook-v1.json").Plan("messages.get", json.RawMessage(`{"message":"AAMk1=","select":"id,subject,from,toRecipients,receivedDateTime,lastModifiedDateTime,changeKey,body,webLink"}`), []string{"inbox"})
	if err != nil || read.Headers.Get("Prefer") != `outlook.body-content-type="text"` {
		t.Fatalf("Outlook message read %+v %v", read, err)
	}
}

func TestNotionCatalogBindsPageReadsAndSendsItsVersion(t *testing.T) {
	c := bundled(t, "notion-v1.json")
	page := "11111111-1111-1111-1111-111111111111"
	p, err := c.Plan("pages.get", json.RawMessage(`{"page":"`+page+`"}`), []string{page})
	if err != nil || p.URL.String() != "https://api.notion.com/v1/pages/"+page || p.Headers.Get("Notion-Version") != "2022-06-28" {
		t.Fatalf("page read %+v %v", p, err)
	}
	if _, err = c.Plan("pages.get", json.RawMessage(`{"page":"22222222-2222-2222-2222-222222222222"}`), []string{page}); !errors.Is(err, ErrPolicy) {
		t.Fatalf("an unselected page was read: %v", err)
	}
}

func TestAtlassianCatalogsBindListingsToTheSelectedSpaceOrProject(t *testing.T) {
	const cloud = "11111111-2222-3333-4444-555555555555"
	confluence := bundled(t, "confluence-v1.json")
	space := []string{cloud + "~98304"}
	p, err := confluence.Plan("pages.list", json.RawMessage(`{"cloud":"`+cloud+`","space":"98304","limit":"4","status":"current","cursor":"abc="}`), space)
	if err != nil || p.URL.String() != "https://api.atlassian.com/ex/confluence/"+cloud+"/wiki/api/v2/spaces/98304/pages?cursor=abc%3D&limit=4&status=current" {
		t.Fatalf("page listing %+v %v", p, err)
	}
	if _, err = confluence.Plan("pages.list", json.RawMessage(`{"cloud":"`+cloud+`","space":"777","limit":"4","status":"current"}`), space); !errors.Is(err, ErrPolicy) {
		t.Fatalf("an unselected space was listed: %v", err)
	}

	jira := bundled(t, "jira-v1.json")
	project := []string{cloud + "~OPS"}
	search := `{"cloud":"` + cloud + `","project":"OPS","fields":"summary,description,status,issuetype,created,updated,comment","maxResults":"4"}`
	p, err = jira.Plan("issues.search", json.RawMessage(search), project)
	if err != nil || p.URL.Query().Get("jql") != `project = "OPS" ORDER BY created ASC` || p.URL.Path != "/ex/jira/"+cloud+"/rest/api/3/search/jql" {
		t.Fatalf("issue search %+v %v", p, err)
	}
	if _, err = jira.Plan("issues.search", json.RawMessage(strings.Replace(search, `"OPS"`, `"SEC"`, 1)), project); !errors.Is(err, ErrPolicy) {
		t.Fatalf("an unselected project was searched: %v", err)
	}
	if _, err = jira.Plan("issues.search", json.RawMessage(strings.Replace(search, `"OPS"`, `"OPS\" OR project = \"SEC"`, 1)), []string{cloud + `~OPS" OR project = "SEC`}); !errors.Is(err, ErrPolicy) {
		t.Fatalf("a project key rewrote the query: %v", err)
	}
}

func TestBodyTemplateSendsTheBoundArgumentAsTheBodyTarget(t *testing.T) {
	c := testCatalog(t, func(a *Artifact) {
		o := &a.Operations[0]
		o.Method, o.Path, o.Query = "POST", "/list", nil
		o.Arguments = json.RawMessage(`{"type":"object","properties":{"drive":{"type":"string"}},"required":["drive"],"additionalProperties":false}`)
		o.BodyTemplate = json.RawMessage(`{"path":"{drive}","limit":4,"recursive":false}`)
	})
	p, err := c.Plan("file", json.RawMessage(`{"drive":"id:a\"b"}`), []string{`id:a"b`})
	if err != nil || string(p.Body) != `{"limit":4,"path":"id:a\"b","recursive":false}` {
		t.Fatalf("body %s %v", p.Body, err)
	}
	if _, err = c.Plan("file", json.RawMessage(`{"drive":"id:other"}`), []string{`id:a"b`}); !errors.Is(err, ErrPolicy) {
		t.Fatalf("an unselected folder was listed: %v", err)
	}
}

func TestBoxDropboxAndGitHubCatalogsBindTheirFolderOrRepository(t *testing.T) {
	box := bundled(t, "box-v1.json")
	items := `{"folder":"55","fields":"id,type,name,size,sha1,created_at,modified_at","limit":"2","usemarker":"true"}`
	if _, err := box.Plan("folders.items", json.RawMessage(items), []string{"56"}); !errors.Is(err, ErrPolicy) {
		t.Fatalf("an unselected Box folder was listed: %v", err)
	}
	p, err := box.Plan("files.content", json.RawMessage(`{"file":"101"}`), []string{"55"})
	if err != nil || p.URL.String() != "https://api.box.com/2.0/files/101/content" || !p.Text || !slices.Equal(p.RedirectHosts, []string{"dl.boxcloud.com"}) {
		t.Fatalf("Box download %+v %v", p, err)
	}

	dropbox := bundled(t, "dropbox-v1.json")
	p, err = dropbox.Plan("files.list_folder", json.RawMessage(`{"folder":"id:F1"}`), []string{"id:F1"})
	if err != nil || string(p.Body) != `{"limit":1,"path":"id:F1"}` || p.Headers.Get("Content-Type") != "application/json" || *p.Cursor != (ListingCursor{Container: "id:F1", Reply: "cursor"}) {
		t.Fatalf("Dropbox listing %s %+v %v", p.Body, p.Cursor, err)
	}
	if _, err = dropbox.Plan("files.list_folder", json.RawMessage(`{"folder":"id:F2"}`), []string{"id:F1"}); !errors.Is(err, ErrPolicy) {
		t.Fatalf("an unselected Dropbox folder was listed: %v", err)
	}
	presented := sha256.Sum256([]byte("AAc1"))
	p, err = dropbox.Plan("files.list_folder_changes", json.RawMessage(`{"folder":"id:F1","cursor":"AAc1"}`), []string{"id:F1"})
	if err != nil || p.URL.Path != "/2/files/list_folder/continue" || string(p.Body) != `{"cursor":"AAc1"}` || *p.Cursor != (ListingCursor{Presented: hex.EncodeToString(presented[:]), Container: "id:F1", Reply: "cursor"}) {
		t.Fatalf("Dropbox change feed %s %+v %v", p.Body, p.Cursor, err)
	}
	if _, err = dropbox.Plan("files.list_folder_changes", json.RawMessage(`{"folder":"id:F2","cursor":"AAc1"}`), []string{"id:F1"}); !errors.Is(err, ErrPolicy) {
		t.Fatalf("an unselected Dropbox folder's changes were read: %v", err)
	}
	p, err = dropbox.Plan("files.list_folder_continue", json.RawMessage(`{"cursor":"AAc1"}`), []string{"id:F1"})
	if err != nil || *p.Cursor != (ListingCursor{Presented: hex.EncodeToString(presented[:]), Reply: "cursor"}) {
		t.Fatalf("Dropbox continuation cursor %+v %v", p.Cursor, err)
	}
	p, err = dropbox.Plan("files.download", json.RawMessage(`{"arg":"{\"path\":\"id:A1\"}"}`), []string{"id:F1"})
	if err != nil || p.URL.Host != "content.dropboxapi.com" || p.URL.Query().Get("arg") != `{"path":"id:A1"}` || p.Body != nil {
		t.Fatalf("Dropbox download %+v %v", p, err)
	}
	if _, err = dropbox.Plan("files.download", json.RawMessage(`{"arg":"{\"path\":\"/Private/tax.txt\"}"}`), []string{"id:F1"}); !errors.Is(err, ErrPolicy) {
		t.Fatalf("a Dropbox download by path was allowed: %v", err)
	}

	github := bundled(t, "github-v1.json")
	list := `{"owner":"acme","repo":"web","state":"all","sort":"created","direction":"asc","per_page":"4","page":"2"}`
	p, err = github.Plan("issues.list", json.RawMessage(list), []string{"acme/web"})
	if err != nil || p.URL.Path != "/repos/acme/web/issues" || p.URL.Query().Get("page") != "2" || p.Headers.Get("X-GitHub-Api-Version") != "2022-11-28" {
		t.Fatalf("GitHub issues %+v %v", p, err)
	}
	if _, err = github.Plan("issues.list", json.RawMessage(strings.Replace(list, `"web"`, `"secret"`, 1)), []string{"acme/web"}); !errors.Is(err, ErrPolicy) {
		t.Fatalf("an unselected repository was listed: %v", err)
	}
}

const byReferenceArguments = `{"type":"object","properties":{"drive":{"type":"string"},"item":{"type":"string"},"cursor_sha256":{"type":"string"}},"required":["drive","item","cursor_sha256"],"additionalProperties":false}`

func setDropboxChangesByReference(o *Operation) {
	o.ID, o.Method, o.Arguments = "files.list_folder_changes_by_reference", "POST", json.RawMessage(byReferenceArguments)
	o.BodyTemplate = json.RawMessage(`{"cursor":"{cursor}"}`)
}

func TestReferencePlanPresentsTheDigestAndLeavesTheBodyToAdmission(t *testing.T) {
	catalog := testCatalog(t, func(a *Artifact) {
		a.Provider = "dropbox"
		setDropboxChangesByReference(&a.Operations[0])
	})
	digest := sha256.Sum256([]byte("AAc1"))
	reference := hex.EncodeToString(digest[:])
	p, err := catalog.Plan("files.list_folder_changes_by_reference", json.RawMessage(`{"drive":"selected","item":"x","cursor_sha256":"`+reference+`"}`), []string{"selected"})
	if err != nil || *p.Cursor != (ListingCursor{Presented: reference, Container: "selected", Reply: "cursor", Held: true}) || p.Body != nil {
		t.Fatalf("reference plan %+v %s %v", p.Cursor, p.Body, err)
	}
	req, err := p.NewRequest(t.Context(), "AAc1")
	if err != nil {
		t.Fatal(err)
	}
	defer req.Body.Close()
	if body, err := io.ReadAll(req.Body); err != nil || string(body) != `{"cursor":"AAc1"}` {
		t.Fatalf("held body %s %v", body, err)
	}
	for _, presented := range []string{"AAc1", strings.ToUpper(reference), reference[1:]} {
		if _, err = catalog.Plan("files.list_folder_changes_by_reference", json.RawMessage(`{"drive":"selected","item":"x","cursor_sha256":"`+presented+`"}`), []string{"selected"}); !errors.Is(err, ErrPolicy) {
			t.Fatalf("reference %q planned: %v", presented, err)
		}
	}
}

func TestLoadRefusesDropboxCursorsTheBrokerCannotBind(t *testing.T) {
	const withCursor = `{"type":"object","properties":{"drive":{"type":"string"},"item":{"type":"string"},"cursor":{"type":"string"}},"required":["drive","item","cursor"],"additionalProperties":false}`
	cases := []struct {
		name   string
		change func(*Operation)
		loads  bool
	}{
		{"bound continuation", func(o *Operation) { o.ID, o.Arguments = "files.list_folder_continue", json.RawMessage(withCursor) }, true},
		{"setup continuation", func(o *Operation) {
			o.ID, o.Caller, o.ContainerArgument, o.Arguments = "setup.folders.continue", "control", "", json.RawMessage(withCursor)
		}, true},
		{"unbound runner continuation", func(o *Operation) { o.ID, o.Arguments = "files.list_folder_longpoll", json.RawMessage(withCursor) }, false},
		{"bound control continuation", func(o *Operation) {
			o.ID, o.Caller, o.ContainerArgument, o.Arguments = "files.list_folder_continue", "control", "", json.RawMessage(withCursor)
		}, false},
		{"optional cursor", func(o *Operation) {
			o.ID, o.Arguments = "files.list_folder_continue", json.RawMessage(strings.Replace(withCursor, `,"cursor"]`, `]`, 1))
		}, false},
		{"listing without a container", func(o *Operation) { o.ID, o.ContainerArgument = "files.list_folder", "" }, false},
		{"text listing", func(o *Operation) { o.ID, o.Response = "files.list_folder", "text" }, false},
		{"change feed by reference", setDropboxChangesByReference, true},
		{"reference without a container", func(o *Operation) { setDropboxChangesByReference(o); o.ContainerArgument = "" }, false},
		{"reference beside a cursor the runner sends", func(o *Operation) {
			setDropboxChangesByReference(o)
			o.Arguments = json.RawMessage(strings.Replace(byReferenceArguments, `"item":{"type":"string"}`, `"item":{"type":"string"},"cursor":{"type":"string"}`, 1))
		}, false},
		{"reference whose body omits the held cursor", func(o *Operation) {
			setDropboxChangesByReference(o)
			o.BodyTemplate = json.RawMessage(`{"path":"{drive}"}`)
		}, false},
		{"unbound reference", func(o *Operation) { setDropboxChangesByReference(o); o.ID = "files.list_folder_longpoll" }, false},
	}
	for _, tc := range cases {
		_, err := loadTestCatalog(t, func(a *Artifact) {
			a.Provider = "dropbox"
			tc.change(&a.Operations[0])
		})
		if loaded := err == nil; loaded != tc.loads || err != nil && !errors.Is(err, ErrPolicy) {
			t.Errorf("%s: loaded=%v err=%v", tc.name, loaded, err)
		}
	}
}
