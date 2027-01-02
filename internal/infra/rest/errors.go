package rest

import (
	"log/slog"
	"net/http"

	"github.com/hammadallauddin/go-service-kit/httpapi"
)

// Error codes the usage ledger returns, in the shape every Switchyard
// service uses (OpenAI's error shape).
const (
	codeInvalidRequest    = "invalid_request"
	codeSignInUnavailable = "sign_in_unavailable"
)

// Error types, by status class.
const (
	typeInvalidRequest = "invalid_request_error"
	typeServer         = "server_error"
)

// errorBody is every error answer.
type errorBody struct {
	Error jsonError `json:"error"`
} //	@name	ErrorResponse

// jsonError says what went wrong.
type jsonError struct {
	Message string `json:"message"`
	Type    string `enums:"invalid_request_error,server_error" json:"type"`
	// invalid_request, unauthorized, too_many_attempts, sign_in_unavailable, invalid_service_token,
	// not_found, method_not_allowed or internal_error.
	Code string `json:"code"`
} //	@name	Error

// writeError writes an error answer.
func writeError(w http.ResponseWriter, status int, code, message string) {
	httpapi.WriteJSON(w, status, errorBody{Error: jsonError{Message: message, Type: errorType(status), Code: code}})
}

// writeInternalError answers 500 and logs the cause, which it keeps from the
// client. A client that left first is no failure: that is recorded as 499.
func writeInternalError(w http.ResponseWriter, r *http.Request, log *slog.Logger, failed string, err error) {
	if r.Context().Err() != nil {
		w.WriteHeader(httpapi.StatusClientClosed)
		return
	}
	log.ErrorContext(r.Context(), failed, slog.Any("error", err))
	writeError(w, http.StatusInternalServerError, httpapi.CodeInternal, "internal error")
}

// errorType is the error type for an HTTP status.
func errorType(status int) string {
	if status < http.StatusInternalServerError {
		return typeInvalidRequest
	}
	return typeServer
}
