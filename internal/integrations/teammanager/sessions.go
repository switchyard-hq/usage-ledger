// Package teammanager calls team-manager's internal API
// (resources/contracts/http/team-manager-internal.v1.yaml).
package teammanager

import (
	"context"
	"fmt"
	"net/http"

	"github.com/hammadallauddin/go-service-kit/httpclient"
)

// Sessions asks team-manager who console sessions belong to. Nothing is
// kept, so signing out or removing a person counts at once.
type Sessions struct {
	client *httpclient.Client
}

// NewSessions returns the session check over client, which calls team-manager
// with the service token.
func NewSessions(client *httpclient.Client) *Sessions { return &Sessions{client: client} }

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
	var checked checkedSession
	request := sessionCheck{Session: session}
	if err := s.client.Do(ctx, http.MethodPost, "/internal/v1/session-check", request, &checked); err != nil {
		return false, fmt.Errorf("check a session: %w", err)
	}
	return checked.Person != nil, nil
}
