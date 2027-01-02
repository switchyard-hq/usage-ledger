package teammanager

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/hammadallauddin/go-service-kit/httpclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const person = `{"person":{"id":"0193f1c2-9d3e-7ee2-8c5a-3f4e5d6c7b8a","email":"sara@example.com","role":"member"}}`

func newSessions(baseURL string) *Sessions {
	return NewSessions(httpclient.New(httpclient.Options{BaseURL: baseURL, Token: "service-token"}))
}

func TestSessions_SignedIn(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		status  int
		answer  string
		want    bool
		wantErr string
	}{
		"signed in":          {http.StatusOK, person, true, ""},
		"nobody":             {http.StatusOK, `{"person":null}`, false, ""},
		"wrong token":        {http.StatusUnauthorized, person, false, "unexpected status 401"},
		"not an answer":      {http.StatusOK, `<html>`, false, "check a session"},
		"answer without end": {http.StatusOK, `{"person":`, false, "check a session"},
	}
	for name, testCase := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				assert.Equal(t, "POST /internal/v1/session-check", r.Method+" "+r.URL.Path)
				assert.Equal(t, "Bearer service-token", r.Header.Get("Authorization"))
				assert.JSONEq(t, `{"session":"a \"session\""}`, string(body))
				w.WriteHeader(testCase.status)
				_, _ = io.WriteString(w, testCase.answer)
			}))
			defer server.Close()
			got, err := newSessions(server.URL).SignedIn(t.Context(), `a "session"`)
			assert.Equal(t, testCase.want, got)
			if testCase.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, testCase.wantErr)
			}
		})
	}
}

func TestSessions_TeamManagerDown(t *testing.T) {
	t.Parallel()
	// Nothing listens on port 1; a closed server's port can go to a parallel test.
	_, err := newSessions("http://127.0.0.1:1").SignedIn(t.Context(), "session")
	require.ErrorContains(t, err, "check a session")
}
