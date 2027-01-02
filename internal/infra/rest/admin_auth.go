package rest

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/hammadallauddin/go-service-kit/httpapi"
	"github.com/hammadallauddin/go-service-kit/secret"
)

// sessionCookie holds the session of a person signed in to the console;
// team-manager sets it.
const sessionCookie = "switchyard_session"

// sessionChecker knows whether someone is signed in to the console;
// teammanager.Sessions is one.
type sessionChecker interface {
	SignedIn(ctx context.Context, session string) (bool, error)
}

// AdminAuth guards the admin API. People send the session cookie they got
// by signing in to the console; scripts send "Authorization: Bearer <admin
// token>". The ledger's admin API only reads, which every role may.
// A session is too long to guess, so an unknown one is just answered 401.
type AdminAuth struct {
	adminToken *httpapi.AdminTokenAuth
	sessions   sessionChecker
	logger     *slog.Logger
}

// NewAdminAuth returns the guard for the admin token and the sessions.
// maxFailures is the bad tokens an IP may send per minute; zero means 5.
func NewAdminAuth(
	token secret.Value, sessions sessionChecker, maxFailures int, auditor httpapi.AuthFailureAuditor,
	now func() time.Time, logger *slog.Logger,
) (*AdminAuth, error) {
	adminToken, err := httpapi.NewAdminTokenAuth(token, maxFailures, auditor, now, logger)
	if err != nil {
		return nil, fmt.Errorf("admin token: %w", err)
	}
	return &AdminAuth{
		adminToken: adminToken, sessions: sessions, logger: logger,
	}, nil
}

// guard lets a request through to next with the admin token or a session.
func (a *AdminAuth) guard(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var allowed bool
		if r.Header.Get("Authorization") != "" {
			allowed = a.adminToken.Check(WriteError, w, r)
		} else {
			allowed = a.checkSession(w, r)
		}
		if allowed {
			next(w, r)
		}
	}
}

// checkSession reports whether someone is signed in; if not, or if
// team-manager cannot say, it has answered the request.
func (a *AdminAuth) checkSession(w http.ResponseWriter, r *http.Request) bool {
	cookie, err := r.Cookie(sessionCookie)
	if err != nil {
		httpapi.WriteUnauthorized(WriteError, w, "sign in, or send the admin token")
		return false
	}
	signedIn, err := a.sessions.SignedIn(r.Context(), cookie.Value)
	if err != nil {
		if r.Context().Err() != nil {
			w.WriteHeader(httpapi.StatusClientClosed)
			return false
		}
		a.logger.ErrorContext(r.Context(), "session check failed", slog.Any("error", err))
		w.Header().Set("Retry-After", "1")
		WriteError(w, http.StatusServiceUnavailable, codeSignInUnavailable, "who is signed in cannot be checked now")
		return false
	}
	if !signedIn {
		httpapi.WriteUnauthorized(WriteError, w, "the session is over; sign in again")
		return false
	}
	return true
}
