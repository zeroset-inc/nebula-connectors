package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	defaultAPI  = "https://api.zeroset.com"
	defaultAuth = "https://auth.zeroset.com/api-keys/exchange"
)

var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

// deferred reports a turn that was not stored but can be sent again unchanged.
// all is set when the service, rather than this turn, is the likely cause.
type deferred struct {
	reason string
	after  time.Duration
	all    bool
}

func (d *deferred) Error() string { return d.reason }

type nebula struct {
	api, auth, key string
	collection     string
	http           *http.Client
	log            func(format string, args ...any)

	token   string
	refresh time.Time
}

func newNebula(api, auth, key, collection string) (*nebula, error) {
	collection = strings.ToLower(collection)
	if !uuidPattern.MatchString(collection) {
		return nil, errors.New("-collection must be a collection ID (a UUID)")
	}
	if key == "" {
		return nil, errors.New("set NEBULA_API_KEY to a key that can write to the collection")
	}
	if (api == "") != (auth == "") {
		return nil, errors.New("-api-url and -auth-url must be set together, so a key goes only to its own service")
	}
	if api == "" {
		api, auth = defaultAPI, defaultAuth
	}
	for _, address := range []string{api, auth} {
		if err := trusted(address); err != nil {
			return nil, err
		}
	}
	return &nebula{
		api: strings.TrimRight(api, "/"), auth: auth, key: key, collection: collection,
		http: &http.Client{
			Timeout: 30 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		log: func(string, ...any) {},
	}, nil
}

func trusted(address string) error {
	parsed, err := url.Parse(address)
	if err != nil || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return errors.New("invalid service URL")
	}
	ip := net.ParseIP(parsed.Hostname())
	local := parsed.Hostname() == "localhost" || ip != nil && ip.IsLoopback()
	if parsed.Scheme != "https" && !(parsed.Scheme == "http" && local) {
		return errors.New("service URLs must use https")
	}
	return nil
}

func (n *nebula) destination() string { return n.api + "/" + n.collection }

type storeRequest struct {
	MemoryID string         `json:"memory_id"`
	Content  storeContent   `json:"content"`
	Metadata map[string]any `json:"metadata"`
}

type storeContent struct {
	Kind     string         `json:"kind"`
	Messages []storeMessage `json:"messages"`
}

type storeMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// request builds the memory for a turn's messages from index sent on. A replay
// must repeat the ID, content and metadata exactly, so every field here is
// fixed once the turn starts, except messages, which only grow.
func (n *nebula) request(turn Turn, sent int) storeRequest {
	hash := sha256.Sum256([]byte(digest("nebula-watch-memory-v1", n.collection, turn.ID, strconv.Itoa(sent))))
	id := hash[:16]
	id[6], id[8] = id[6]&0x0f|0x80, id[8]&0x3f|0x80

	started := turn.StartedAt.UTC().Format(time.RFC3339)
	about := "Claude Code session"
	if turn.CWD != "" {
		about += " in " + turn.CWD
	}
	if turn.GitBranch != "" {
		about += " on branch " + turn.GitBranch
	}
	// The API has no timestamp field. Without one in the text, words such as
	// "yesterday" would be read relative to when the memory was stored.
	about += ". This turn started at " + started + "."
	if turn.Trigger != "human" {
		about += " An automated " + turn.Trigger + " started it, not a person."
	}
	if sent > 0 {
		about += " These messages continue a turn stored earlier."
	}
	messages := []storeMessage{{"system", about}}
	for _, m := range turn.Messages[sent:] {
		messages = append(messages, storeMessage{m.Role, m.Text})
	}

	metadata := map[string]any{
		"source": "nebula-watch", "turn_id": turn.ID, "started_at": started, "first_message": sent,
	}
	for key, value := range map[string]string{
		"harness": turn.Harness, "harness_version": turn.HarnessVersion, "session_id": turn.SessionID,
		"trigger": turn.Trigger, "cwd": turn.CWD, "git_branch": turn.GitBranch,
	} {
		if value != "" {
			metadata[key] = cut(value, 1024)
		}
	}
	return storeRequest{
		MemoryID: fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:]),
		Content:  storeContent{"conversation", messages}, Metadata: metadata,
	}
}

// store sends the messages after the first sent ones. A nil error means the
// service holds them or never will.
func (n *nebula) store(ctx context.Context, turn Turn, sent int) error {
	if sent >= len(turn.Messages) {
		return nil
	}
	request := n.request(turn, sent)
	body, err := json.Marshal(request)
	if err != nil {
		return err
	}
	for attempt := 0; ; attempt++ {
		if err := n.authenticate(ctx); err != nil {
			return err
		}
		status, _, wait, err := n.post(ctx, n.api+"/v2/collections/"+n.collection+"/memories", n.token, body)
		if err != nil {
			return err
		}
		switch {
		case status == http.StatusAccepted:
			n.log("stored memory %s: %d messages from turn %s", request.MemoryID, len(turn.Messages)-sent, turn.ID[:8])
			return nil
		case status == http.StatusConflict:
			n.log("turn %s: Nebula already holds another version of memory %s; kept it", turn.ID[:8], request.MemoryID)
			return nil
		case status == http.StatusUnauthorized && attempt == 0:
			n.token = ""
		case status == http.StatusBadRequest || status == http.StatusRequestEntityTooLarge || status == http.StatusUnprocessableEntity:
			n.log("turn %s: Nebula refused it (HTTP %d); skipped", turn.ID[:8], status)
			return nil
		case unavailable(status):
			return &deferred{fmt.Sprintf("Nebula is unavailable (HTTP %d)", status), wait, true}
		case status >= 500:
			return &deferred{fmt.Sprintf("Nebula could not store turn %s (HTTP %d)", turn.ID[:8], status), time.Minute, false}
		default:
			return fmt.Errorf("Nebula refused to store in collection %s (HTTP %d); check the ID, the key and its permissions", n.collection, status)
		}
	}
}

// unavailable reports statuses that pass without a change to the request.
func unavailable(status int) bool {
	switch status {
	case http.StatusMisdirectedRequest, http.StatusTooManyRequests, http.StatusBadGateway,
		http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

// authenticate exchanges the API key for the short-lived token requests carry.
func (n *nebula) authenticate(ctx context.Context) error {
	if n.token != "" && time.Now().Before(n.refresh) {
		return nil
	}
	body, err := json.Marshal(map[string]string{"api_key": n.key})
	if err != nil {
		return err
	}
	status, reply, wait, err := n.post(ctx, n.auth, "", body)
	if err != nil {
		return err
	}
	if status == http.StatusUnauthorized {
		return errors.New("Nebula does not accept this API key")
	}
	if unavailable(status) || status >= 500 {
		return &deferred{fmt.Sprintf("Nebula sign-in is unavailable (HTTP %d)", status), wait, true}
	}
	var token struct {
		Token   string `json:"access_token"`
		Type    string `json:"token_type"`
		Expires int64  `json:"expires_at"`
	}
	if status != http.StatusOK || json.Unmarshal(reply, &token) != nil || token.Token == "" || token.Type != "Bearer" ||
		!time.Unix(token.Expires, 0).After(time.Now()) {
		return fmt.Errorf("unexpected reply from Nebula sign-in (HTTP %d)", status)
	}
	expires := time.Unix(token.Expires, 0)
	n.token, n.refresh = token.Token, expires.Add(-min(time.Minute, time.Until(expires)/2))
	return nil
}

func (n *nebula) post(ctx context.Context, address, token string, body []byte) (int, []byte, time.Duration, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, address, bytes.NewReader(body))
	if err != nil {
		return 0, nil, 0, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json")
	request.Header.Set("User-Agent", "nebula-watch")
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	response, err := n.http.Do(request)
	if err != nil {
		return 0, nil, 0, &deferred{"cannot reach Nebula at " + request.URL.Host, 0, true}
	}
	defer response.Body.Close()
	reply, err := io.ReadAll(io.LimitReader(response.Body, 64<<10))
	if err != nil {
		return 0, nil, 0, &deferred{"lost the connection to Nebula at " + request.URL.Host, 0, true}
	}
	seconds, _ := strconv.Atoi(response.Header.Get("Retry-After"))
	return response.StatusCode, reply, time.Duration(min(max(seconds, 0), 3600)) * time.Second, nil
}
