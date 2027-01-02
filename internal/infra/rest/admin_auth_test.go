package rest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/hammadallauddin/go-service-kit/httpapi"
	"github.com/stretchr/testify/assert"
)

const testAdminToken = "test-admin-token-0123456789abcdef"

// fakeAuditor records failed logins.
type fakeAuditor struct {
	mu  sync.Mutex
	ips []string
	err error
}

func (f *fakeAuditor) RecordAuthFailure(_ context.Context, clientIP string, _ time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ips = append(f.ips, clientIP)
	return f.err
}

// fakeSessions answers every session check the same.
type fakeSessions struct {
	signedIn bool
	err      error
}

func (f fakeSessions) SignedIn(context.Context, string) (bool, error) { return f.signedIn, f.err }

func TestAdminAuth_Sessions(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		sessions fakeSessions
		want     int
		code     string
	}{
		"signed in":         {fakeSessions{signedIn: true}, http.StatusOK, `"data"`},
		"session over":      {fakeSessions{}, http.StatusUnauthorized, httpapi.CodeUnauthorized},
		"team-manager down": {fakeSessions{err: errors.New("refused")}, http.StatusServiceUnavailable, codeSignInUnavailable},
	}
	for name, testCase := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/admin/v1/keys/last-used", nil)
			request.Header.Set("Cookie", sessionCookie+"=session")
			recorder := httptest.NewRecorder()
			newLedgerHandler(t, handlerOptions{sessions: testCase.sessions}).ServeHTTP(recorder, request)
			assert.Equal(t, testCase.want, recorder.Code)
			assert.Contains(t, recorder.Body.String(), testCase.code)
		})
	}
}
