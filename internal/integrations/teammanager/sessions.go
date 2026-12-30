// Package teammanager calls team-manager's internal API
// (resources/contracts/http/team-manager-internal.v1.yaml).
package teammanager

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/switchyard-hq/usage-ledger/internal/platform"
)

const (
	sessionCheckPath = "/internal/v1/session-check"
	// requestTimeout bounds one check; a person is waiting for a page.
	requestTimeout = 5 * time.Second
	// maxAnswerBytes is far more than an answer needs.
	maxAnswerBytes = 64 << 10
)

var errUnexpectedStatus = errors.New("team-manager answered with an unexpected status")

// Sessions asks team-manager who console sessions belong to. Nothing is
// kept, so signing out or removing a person counts at once.
type Sessions struct {
	url    string
	token  platform.Secret
	client *http.Client
}

// NewSessions returns a client for the team-manager at baseURL, called with
// the service token.
func NewSessions(baseURL string, serviceToken platform.Secret) *Sessions {
	return &Sessions{
		url: strings.TrimSuffix(baseURL, "/") + sessionCheckPath, token: serviceToken,
		client: &http.Client{Timeout: requestTimeout},
	}
}

// sessionCheck is the request.
type sessionCheck struct {
	Session string `json:"session"`
}

// checkedSession is the answer; Person is null when nobody is signed in.
type checkedSession struct {
	Person *struct {
		ID string `json:"id"`
	} `json:"person"`
}

// SignedIn reports whether someone is signed in with session.
func (s *Sessions) SignedIn(ctx context.Context, session string) (bool, error) {
	body, err := json.Marshal(sessionCheck{Session: session})
	if err != nil {
		return false, fmt.Errorf("check a session: %w", err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return false, fmt.Errorf("check a session: %w", err)
	}
	request.Header.Set("Authorization", "Bearer "+s.token.Reveal())
	request.Header.Set("Content-Type", "application/json")
	response, err := s.client.Do(request)
	if err != nil {
		return false, fmt.Errorf("check a session: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return false, fmt.Errorf("check a session: %w: %d", errUnexpectedStatus, response.StatusCode)
	}
	var checked checkedSession
	if err := json.NewDecoder(io.LimitReader(response.Body, maxAnswerBytes)).Decode(&checked); err != nil {
		return false, fmt.Errorf("check a session: %w", err)
	}
	return checked.Person != nil, nil
}
