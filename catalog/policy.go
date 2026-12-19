package catalog

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/zeroset-inc/nebula-connectors/protocol"
)

var ErrPolicy = errors.New("operation_not_permitted")

const maxURLBytes = 16384

// A response is held in memory until it is handed on, so these bound what
// one request can hold. A file is handed to an engine upload, never to the
// runner, and may be larger than a reply the runner parses.
const (
	MaxInlineResponseBytes = 2 << 20
	MaxFileBytes           = 64 << 20
)

// MaxOperationTimeout is the longest a catalog lets one provider request
// run. SettleGrace is what a request then has to record its outcome and
// answer, so RequestDeadline bounds a route that sends one provider request.
const (
	MaxOperationTimeout = time.Minute
	SettleGrace         = 5 * time.Second
	RequestDeadline     = MaxOperationTimeout + SettleGrace
)

type Artifact struct {
	Version    int         `json:"version"`
	Provider   string      `json:"provider"`
	Revision   string      `json:"revision"`
	Operations []Operation `json:"operations"`
}

type Operation struct {
	ID        string            `json:"id"`
	Caller    string            `json:"caller"`
	Method    string            `json:"method"`
	Host      string            `json:"host"`
	Path      string            `json:"path"`
	Arguments json.RawMessage   `json:"arguments"`
	Query     map[string]string `json:"query"`
	// QueryTemplates fill a query parameter from arguments named in braces,
	// such as Drive's q: "'{folder}' in parents". Templated arguments must look
	// like identifiers, so they cannot change the template's meaning.
	QueryTemplates map[string]string `json:"query_templates,omitempty"`
	// Response is "json" (the default), "text" for exports and plain files,
	// which reach the runner as a JSON string, or "file" for a provider file
	// stored as an original, which never reaches the runner.
	Response     string `json:"response,omitempty"`
	BodyArgument string `json:"body_argument,omitempty"`
	// BodyTemplate is a JSON object sent as a POST body, whose string values
	// "{argument}" take that argument's string, such as Dropbox's
	// {"path":"{folder}"}, so a bound argument also names the body's target.
	BodyTemplate      json.RawMessage   `json:"body_template,omitempty"`
	Headers           map[string]string `json:"headers,omitempty"`
	ResourceArguments []string          `json:"resource_arguments,omitempty"`
	ContainerArgument string            `json:"container_argument,omitempty"`
	// ContainerTemplate binds a container named by several arguments, such as
	// a Teams channel within its team: "{team}~{channel}".
	ContainerTemplate string `json:"container_template,omitempty"`
	// Recursive marks an operation that reads below its bound container, such
	// as a recursive Dropbox listing. It is admitted only for a container the
	// scope includes with its subfolders.
	Recursive bool `json:"recursive,omitempty"`
	// RedirectHosts are the hosts a response may redirect to, such as a
	// download URL; "*.sharepoint.com" allows that domain's subdomains. The
	// broker follows one redirect without the provider credential.
	RedirectHosts    []string    `json:"redirect_hosts,omitempty"`
	Credential       string      `json:"credential"`
	MaxResponseBytes int64       `json:"max_response_bytes"`
	TimeoutSeconds   int64       `json:"timeout_seconds"`
	Quotas           []QuotaRule `json:"quotas"`
}

type QuotaRule struct {
	Namespace     string `json:"namespace"`
	Scope         string `json:"scope"`
	Name          string `json:"name"`
	Cost          int64  `json:"cost"`
	Capacity      int64  `json:"capacity"`
	WindowSeconds int64  `json:"window_seconds"`
	Concurrency   int64  `json:"concurrency"`
}

type compiledOperation struct {
	definition Operation
	schema     *jsonschema.Schema
	cursor     *cursorBinding
}

// cursorBinding names the argument carrying a listing cursor the broker
// issued, empty for an operation that starts a listing, and the reply field
// carrying the cursor that continues it. When held is set, the argument is
// the cursor's SHA-256 instead, and held is the body template argument the
// broker fills with the cursor it holds.
type cursorBinding struct {
	argument, reply, held string
}

// boundCursors lists, by provider, the operations whose listing cursors name
// their container only inside an opaque value. Dropbox continues a folder's
// listing and change feed from a cursor alone, so a continuation could read a
// folder that is no longer selected unless the broker checks the cursor's
// folder itself. Every runner operation of such a provider that takes one of
// these arguments must be listed.
var boundCursors = map[string]map[string]cursorBinding{
	"dropbox": {
		"files.list_folder":                      {reply: "cursor"},
		"files.list_folder_recursive":            {reply: "cursor"},
		"files.list_folder_continue":             {argument: "cursor", reply: "cursor"},
		"files.list_folder_changes":              {argument: "cursor", reply: "cursor"},
		"files.list_folder_changes_by_reference": {argument: "cursor_sha256", reply: "cursor", held: "cursor"},
	},
}

var cursorReference = regexp.MustCompile(`^[0-9a-f]{64}$`)

// ListingCursor binds a request to the container its listing cursor lists.
// Presented is the SHA-256 of the cursor the request continues and is empty
// when it starts a listing; Container is the container the request names and
// is empty when only its cursor names one. Reply is the reply field carrying
// the next cursor. Held is set when the request names its cursor only by
// Presented, so admission must return the cursor the journal holds.
// Recursive is set when the request starts a listing below its container; a
// continuation inherits the recursion of the cursor it presents.
type ListingCursor struct {
	Presented string
	Container string
	Reply     string
	Held      bool
	Recursive bool
}
type Catalog struct {
	provider, revision, digest string
	operations                 map[string]compiledOperation
}

type Plan struct {
	Operation        string
	Caller           string
	PolicyDigest     string
	Method           string
	URL              *url.URL
	Headers          http.Header
	Body             []byte
	Credential       string
	MaxResponseBytes int64
	TimeoutSeconds   int64
	Quotas           []QuotaRule
	Resources        map[string]string
	Text             bool
	File             bool
	RedirectHosts    []string
	Cursor           *ListingCursor
	Container        string
	Recursive        bool
	// heldBody fills the body template once admission returns the held
	// cursor, for a plan whose Cursor is Held.
	heldBody func(cursor string) ([]byte, error)
}

var (
	templateArgument = regexp.MustCompile(`\{([A-Za-z_][A-Za-z0-9_]{0,63})\}`)
	templatedValue   = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,512}$`)
	redirectHost     = regexp.MustCompile(`^(\*\.)?[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?(\.[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?)+$`)
)

// RedirectAllowed reports whether host matches one of the patterns, where
// "*.example.com" matches subdomains of example.com but not example.com.
func RedirectAllowed(patterns []string, host string) bool {
	for _, pattern := range patterns {
		if suffix, wildcard := strings.CutPrefix(pattern, "*"); wildcard && strings.HasSuffix(host, suffix) && len(host) > len(suffix) || host == pattern {
			return true
		}
	}
	return false
}

// fillTemplate replaces each {argument} with its string value, which must
// satisfy valid.
func fillTemplate(template string, arguments map[string]any, valid func(string) bool) (string, bool) {
	ok := true
	filled := templateArgument.ReplaceAllStringFunc(template, func(placeholder string) string {
		value, isString := arguments[placeholder[1:len(placeholder)-1]].(string)
		if !isString || !valid(value) {
			ok = false
		}
		return value
	})
	return filled, ok
}

func wellFormedTemplate(template string) bool {
	return template != "" && len(template) <= 1024 && !strings.ContainsAny(template, "\r\n") &&
		strings.Count(template, "{") == len(templateArgument.FindAllString(template, -1)) && strings.Count(template, "}") == strings.Count(template, "{")
}

// wellFormedBody reports whether a body template is a small JSON object whose
// strings are either free of braces or exactly one "{argument}".
func wellFormedBody(template json.RawMessage) bool {
	var value any
	if len(template) > 4096 || protocol.DecodeControl(bytes.NewReader(template), &value) != nil {
		return false
	}
	if _, object := value.(map[string]any); !object {
		return false
	}
	placeholders := 0
	var walk func(any) bool
	walk = func(node any) bool {
		switch v := node.(type) {
		case map[string]any:
			for _, child := range v {
				if !walk(child) {
					return false
				}
			}
		case []any:
			for _, child := range v {
				if !walk(child) {
					return false
				}
			}
		case string:
			if v != "" && templateArgument.FindString(v) == v {
				placeholders++
			} else if strings.ContainsAny(v, "{}") {
				return false
			}
		}
		return true
	}
	return walk(value) && placeholders <= 16
}

// fillBody replaces each "{argument}" string in a body template with that
// argument's string value; JSON encoding keeps the value inside its string.
func fillBody(template json.RawMessage, arguments map[string]any) ([]byte, error) {
	var value any
	if err := json.Unmarshal(template, &value); err != nil {
		return nil, err
	}
	var fill func(any) (any, error)
	fill = func(node any) (any, error) {
		switch v := node.(type) {
		case map[string]any:
			for key, child := range v {
				filled, err := fill(child)
				if err != nil {
					return nil, err
				}
				v[key] = filled
			}
		case []any:
			for i, child := range v {
				filled, err := fill(child)
				if err != nil {
					return nil, err
				}
				v[i] = filled
			}
		case string:
			if v != "" && templateArgument.FindString(v) == v {
				argument, ok := arguments[v[1:len(v)-1]].(string)
				if !ok || argument == "" || len(argument) > 8192 {
					return nil, ErrPolicy
				}
				return argument, nil
			}
		}
		return node, nil
	}
	filled, err := fill(value)
	if err != nil {
		return nil, err
	}
	body, err := json.Marshal(filled)
	if err != nil || len(body) > 65536 {
		return nil, ErrPolicy
	}
	return body, nil
}

func LoadCatalog(data []byte, expectedSHA256 string) (*Catalog, error) {
	digest := sha256.Sum256(data)
	if hex.EncodeToString(digest[:]) != expectedSHA256 {
		return nil, ErrPolicy
	}
	var artifact Artifact
	if err := protocol.DecodeControl(bytes.NewReader(data), &artifact); err != nil {
		return nil, ErrPolicy
	}
	if artifact.Version != 1 || artifact.Provider == "" || len(artifact.Provider) > 64 || artifact.Revision == "" || len(artifact.Revision) > 128 || len(artifact.Operations) == 0 || len(artifact.Operations) > 128 {
		return nil, ErrPolicy
	}
	catalog := &Catalog{provider: artifact.Provider, revision: artifact.Revision, digest: expectedSHA256, operations: map[string]compiledOperation{}}
	for _, operation := range artifact.Operations {
		if _, duplicate := catalog.operations[operation.ID]; duplicate || operation.ID == "" || len(operation.ID) > 128 {
			return nil, ErrPolicy
		}
		if operation.Caller != "runner" && operation.Caller != "control" {
			return nil, ErrPolicy
		}
		// Control operations serve setup, which lists what may be selected, so
		// they never bind a selected container.
		if operation.Caller == "control" && (operation.ContainerArgument != "" || operation.ContainerTemplate != "") {
			return nil, ErrPolicy
		}
		if operation.Method != http.MethodGet && operation.Method != http.MethodPost {
			return nil, ErrPolicy
		}
		if operation.Credential != "bearer" && operation.Credential != "none" {
			return nil, ErrPolicy
		}
		file := operation.Response == "file"
		if file && (operation.Caller != "runner" || operation.Method != http.MethodGet) {
			return nil, ErrPolicy
		}
		responseLimit := int64(MaxInlineResponseBytes)
		if file {
			responseLimit = MaxFileBytes
		}
		if operation.MaxResponseBytes < 1 || operation.MaxResponseBytes > responseLimit || operation.TimeoutSeconds < 1 || operation.TimeoutSeconds > int64(MaxOperationTimeout/time.Second) || len(operation.Quotas) == 0 || len(operation.Quotas) > 4 {
			return nil, ErrPolicy
		}
		if operation.Path == "" || len(operation.Path) > 2048 || strings.Count(operation.Path, "/") > 32 || len(operation.Query) > 32 || operation.Path[0] != '/' || strings.ContainsAny(operation.Path, "?#%\\\r\n") || strings.Contains(operation.Path, "//") {
			return nil, ErrPolicy
		}
		if operation.Response != "" && operation.Response != "json" && operation.Response != "text" && !file || len(operation.QueryTemplates) > 8 {
			return nil, ErrPolicy
		}
		for name, template := range operation.QueryTemplates {
			if _, duplicate := operation.Query[name]; duplicate || name == "" || len(name) > 64 || !wellFormedTemplate(template) {
				return nil, ErrPolicy
			}
		}
		if operation.ContainerTemplate != "" && (operation.ContainerArgument != "" || !wellFormedTemplate(operation.ContainerTemplate) || !strings.Contains(operation.ContainerTemplate, "{")) {
			return nil, ErrPolicy
		}
		if operation.Recursive && operation.ContainerArgument == "" && operation.ContainerTemplate == "" {
			return nil, ErrPolicy
		}
		if len(operation.RedirectHosts) > 8 || len(operation.RedirectHosts) > 0 && operation.Method != http.MethodGet {
			return nil, ErrPolicy
		}
		if len(operation.BodyTemplate) > 0 && (operation.Method != http.MethodPost || operation.BodyArgument != "" || !wellFormedBody(operation.BodyTemplate)) {
			return nil, ErrPolicy
		}
		for _, host := range operation.RedirectHosts {
			if len(host) > 253 || !redirectHost.MatchString(host) {
				return nil, ErrPolicy
			}
		}
		u := &url.URL{Scheme: "https", Host: operation.Host, Path: operation.Path}
		if (Destinations{Hosts: []string{operation.Host}}).Validate(u) != nil {
			return nil, ErrPolicy
		}
		seen := map[string]bool{}
		for _, q := range operation.Quotas {
			if q.Scope != "app" && q.Scope != "account" && q.Scope != "tenant" {
				return nil, ErrPolicy
			}
			key := q.Namespace + ":" + q.Scope + ":" + q.Name
			if q.Namespace == "" || len(q.Namespace) > 64 || seen[key] || q.Name == "" || len(q.Name) > 64 || q.Cost < 1 || q.Capacity < q.Cost || q.Capacity > 1000000 || q.WindowSeconds < 1 || q.WindowSeconds > 86400 || q.Concurrency < 1 || q.Concurrency > 1024 {
				return nil, ErrPolicy
			}
			seen[key] = true
		}
		for name, value := range operation.Headers {
			if name != "Accept" && name != "Content-Type" && name != "Notion-Version" && name != "ConsistencyLevel" && name != "Prefer" && name != "X-GitHub-Api-Version" {
				return nil, ErrPolicy
			}
			if len(value) > 256 || strings.ContainsAny(value, "\r\n") {
				return nil, ErrPolicy
			}
		}
		var schemaValue any
		if err := protocol.DecodeControl(bytes.NewReader(operation.Arguments), &schemaValue); err != nil {
			return nil, ErrPolicy
		}
		root, ok := schemaValue.(map[string]any)
		if !ok || root["type"] != "object" || root["additionalProperties"] != false || hasReference(schemaValue) {
			return nil, ErrPolicy
		}
		compiler := jsonschema.NewCompiler()
		if err := compiler.AddResource("https://connector.invalid/arguments", schemaValue); err != nil {
			return nil, ErrPolicy
		}
		schema, err := compiler.Compile("https://connector.invalid/arguments")
		if err != nil {
			return nil, ErrPolicy
		}
		cursor, err := bindCursor(artifact.Provider, operation, root)
		if err != nil {
			return nil, err
		}
		catalog.operations[operation.ID] = compiledOperation{definition: operation, schema: schema, cursor: cursor}
	}
	return catalog, nil
}

// bindCursor returns an operation's cursor binding. It refuses a binding the
// operation cannot honor and a runner operation that takes a bound cursor
// argument without a binding of its own.
func bindCursor(provider string, operation Operation, arguments map[string]any) (*cursorBinding, error) {
	bindings := boundCursors[provider]
	properties, _ := arguments["properties"].(map[string]any)
	binding, bound := bindings[operation.ID]
	if !bound {
		for _, other := range bindings {
			if _, takes := properties[other.argument]; operation.Caller == "runner" && other.argument != "" && takes {
				return nil, ErrPolicy
			}
		}
		return nil, nil
	}
	required, _ := arguments["required"].([]any)
	honored := operation.Caller == "runner" && (operation.Response == "" || operation.Response == "json")
	if binding.argument == "" {
		honored = honored && operation.ContainerArgument != ""
	} else {
		honored = honored && properties[binding.argument] != nil && slices.Contains(required, any(binding.argument))
	}
	// A held cursor is found by the folder the request names, and the runner
	// cannot send a cursor of its own in its place.
	if binding.held != "" {
		honored = honored && operation.ContainerArgument != "" && properties[binding.held] == nil &&
			bytes.Contains(operation.BodyTemplate, []byte(`"{`+binding.held+`}"`))
	}
	if !honored {
		return nil, ErrPolicy
	}
	return &binding, nil
}

func hasReference(v any) bool {
	switch value := v.(type) {
	case map[string]any:
		for key, child := range value {
			if key == "$ref" || key == "$dynamicRef" || hasReference(child) {
				return true
			}
		}
	case []any:
		for _, child := range value {
			if hasReference(child) {
				return true
			}
		}
	}
	return false
}

func (c *Catalog) Provider() string { return c.provider }
func (c *Catalog) Revision() string { return c.revision }
func (c *Catalog) Plan(operation string, args json.RawMessage, containers []string) (Plan, error) {
	compiled, ok := c.operations[operation]
	if !ok {
		return Plan{}, ErrPolicy
	}
	var arguments map[string]any
	if err := protocol.DecodeControl(bytes.NewReader(args), &arguments); err != nil {
		return Plan{}, ErrPolicy
	}
	if compiled.schema.Validate(arguments) != nil {
		return Plan{}, ErrPolicy
	}
	rule := compiled.definition
	var bound string
	if rule.ContainerTemplate != "" {
		container, ok := fillTemplate(rule.ContainerTemplate, arguments, func(value string) bool {
			return value != "" && len(value) <= 512 && !strings.ContainsAny(value, "~{}")
		})
		if !ok || !slices.Contains(containers, container) {
			return Plan{}, ErrPolicy
		}
		bound = container
	}
	if rule.ContainerArgument != "" {
		container, ok := arguments[rule.ContainerArgument].(string)
		if !ok {
			return Plan{}, ErrPolicy
		}
		allowed := false
		for _, id := range containers {
			allowed = allowed || container == id
		}
		if !allowed {
			return Plan{}, ErrPolicy
		}
		bound = container
	}
	var cursor *ListingCursor
	if compiled.cursor != nil {
		cursor = &ListingCursor{Reply: compiled.cursor.reply, Held: compiled.cursor.held != "", Recursive: rule.Recursive}
		if compiled.cursor.argument != "" {
			presented, ok := arguments[compiled.cursor.argument].(string)
			if !ok || cursor.Held && !cursorReference.MatchString(presented) {
				return Plan{}, ErrPolicy
			}
			if cursor.Held {
				cursor.Presented = presented
			} else {
				digest := sha256.Sum256([]byte(presented))
				cursor.Presented = hex.EncodeToString(digest[:])
			}
		}
		if rule.ContainerArgument != "" {
			cursor.Container = arguments[rule.ContainerArgument].(string)
		}
	}
	segments := strings.Split(rule.Path, "/")
	urlBytes := len("https://") + len(rule.Host)
	for i, segment := range segments {
		if strings.HasPrefix(segment, "{") && strings.HasSuffix(segment, "}") {
			argument, ok := arguments[segment[1:len(segment)-1]].(string)
			if !ok || argument == "" || argument == "." || argument == ".." || len(argument) > 1024 || strings.ContainsAny(argument, "/%\\\x00\r\n") {
				return Plan{}, ErrPolicy
			}
			segments[i] = argument
		} else if strings.ContainsAny(segment, "{}") || segment == "." || segment == ".." {
			return Plan{}, ErrPolicy
		}
		urlBytes += len(url.PathEscape(segments[i])) + 1
		if urlBytes > maxURLBytes {
			return Plan{}, ErrPolicy
		}
	}
	u := &url.URL{Scheme: "https", Host: rule.Host, Path: strings.Join(segments, "/")}
	query := url.Values{}
	for name, argument := range rule.Query {
		v, ok := arguments[argument]
		if !ok {
			continue
		}
		encoded, ok := v.(string)
		if !ok {
			return Plan{}, ErrPolicy
		}
		if len(encoded)+len(name) > maxURLBytes {
			return Plan{}, ErrPolicy
		}
		urlBytes += len(url.QueryEscape(name)) + len(url.QueryEscape(encoded)) + 2
		if urlBytes > maxURLBytes {
			return Plan{}, ErrPolicy
		}
		query.Set(name, encoded)
	}
	for name, template := range rule.QueryTemplates {
		filled, ok := fillTemplate(template, arguments, templatedValue.MatchString)
		urlBytes += len(url.QueryEscape(name)) + len(url.QueryEscape(filled)) + 2
		if !ok || urlBytes > maxURLBytes {
			return Plan{}, ErrPolicy
		}
		query.Set(name, filled)
	}
	u.RawQuery = query.Encode()
	if (Destinations{Hosts: []string{rule.Host}}).Validate(u) != nil {
		return Plan{}, ErrPolicy
	}
	resources := map[string]string{}
	if len(rule.ResourceArguments) > 8 {
		return Plan{}, ErrPolicy
	}
	for _, argument := range rule.ResourceArguments {
		value, ok := arguments[argument].(string)
		if !ok || len(value) > 512 || len(argument) > 64 {
			return Plan{}, ErrPolicy
		}
		resources[argument] = value
	}
	var body []byte
	var heldBody func(string) ([]byte, error)
	var err error
	switch {
	case cursor != nil && cursor.Held:
		heldBody = func(held string) ([]byte, error) {
			filled := maps.Clone(arguments)
			filled[compiled.cursor.held] = held
			return fillBody(rule.BodyTemplate, filled)
		}
	case len(rule.BodyTemplate) > 0:
		if body, err = fillBody(rule.BodyTemplate, arguments); err != nil {
			return Plan{}, ErrPolicy
		}
	}
	if rule.BodyArgument != "" {
		v, ok := arguments[rule.BodyArgument]
		if !ok || rule.Method != http.MethodPost {
			return Plan{}, ErrPolicy
		}
		body, err = json.Marshal(v)
		if err != nil || len(body) > 65536 {
			return Plan{}, ErrPolicy
		}
	}
	headers := http.Header{}
	for key, value := range rule.Headers {
		headers.Set(key, value)
	}
	return Plan{Operation: operation, Caller: rule.Caller, PolicyDigest: c.digest, Method: rule.Method, URL: u, Headers: headers, Body: body, Credential: rule.Credential, MaxResponseBytes: rule.MaxResponseBytes, TimeoutSeconds: rule.TimeoutSeconds, Quotas: rule.Quotas, Resources: resources, Text: rule.Response == "text", File: rule.Response == "file", RedirectHosts: rule.RedirectHosts, Cursor: cursor, heldBody: heldBody, Container: bound, Recursive: rule.Recursive}, nil
}
