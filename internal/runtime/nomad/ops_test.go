package nomad

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/hashicorp/nomad/api"
)

// TestClassifyError_NilPassthrough confirms classifyError handles a nil error.
func TestClassifyError_NilPassthrough(t *testing.T) {
	if got := classifyError(nil); got != nil {
		t.Errorf("classifyError(nil) = %v, want nil", got)
	}
}

// TestClassifyError_ContextErrorsPassthrough confirms cancellation and
// deadline errors are returned unchanged so callers can compare them with
// errors.Is(err, context.Canceled) as usual.
func TestClassifyError_ContextErrorsPassthrough(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{"canceled", context.Canceled},
		{"deadline", context.DeadlineExceeded},
		{"wrapped canceled", fmt.Errorf("outer: %w", context.Canceled)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyError(tc.err)
			if !errors.Is(got, tc.err) {
				t.Errorf("errors.Is(got, %v) = false, want true (got %v)", tc.err, got)
			}
			if errors.Is(got, ErrNomadTransient) || errors.Is(got, ErrNomadFatal) || errors.Is(got, ErrNomadNotFound) {
				t.Errorf("context error was wrapped as nomad error: %v", got)
			}
		})
	}
}

// TestClassifyError_HTTPStatusMapping exercises classifyError against real
// UnexpectedResponseError values produced by the nomad/api client talking to
// a stub HTTP server. This is the only way to construct UnexpectedResponseError
// — its fields are unexported.
func TestClassifyError_HTTPStatusMapping(t *testing.T) {
	tests := []struct {
		name    string
		status  int
		wantErr error
		wantNot []error
	}{
		{
			name:    "404 maps to not found",
			status:  http.StatusNotFound,
			wantErr: ErrNomadNotFound,
			wantNot: []error{ErrNomadTransient, ErrNomadFatal},
		},
		{
			name:    "500 maps to transient",
			status:  http.StatusInternalServerError,
			wantErr: ErrNomadTransient,
			wantNot: []error{ErrNomadNotFound, ErrNomadFatal},
		},
		{
			name:    "502 maps to transient",
			status:  http.StatusBadGateway,
			wantErr: ErrNomadTransient,
			wantNot: []error{ErrNomadNotFound, ErrNomadFatal},
		},
		{
			name:    "503 maps to transient",
			status:  http.StatusServiceUnavailable,
			wantErr: ErrNomadTransient,
			wantNot: []error{ErrNomadNotFound, ErrNomadFatal},
		},
		{
			name:    "504 maps to transient",
			status:  http.StatusGatewayTimeout,
			wantErr: ErrNomadTransient,
			wantNot: []error{ErrNomadNotFound, ErrNomadFatal},
		},
		{
			name:    "400 maps to fatal",
			status:  http.StatusBadRequest,
			wantErr: ErrNomadFatal,
			wantNot: []error{ErrNomadNotFound, ErrNomadTransient},
		},
		{
			name:    "403 maps to fatal",
			status:  http.StatusForbidden,
			wantErr: ErrNomadFatal,
			wantNot: []error{ErrNomadNotFound, ErrNomadTransient},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte("synthetic response body"))
			}))
			defer srv.Close()

			cfg := api.DefaultConfig()
			cfg.Address = srv.URL
			client, err := api.NewClient(cfg)
			if err != nil {
				t.Fatalf("api.NewClient: %v", err)
			}
			ops := &realNomadOps{client: client}

			// Any read endpoint produces UnexpectedResponseError when the
			// server returns a non-2xx status; getNode is convenient because
			// it has a single-string parameter and a simple response shape.
			_, err = ops.getNode(context.Background(), "any-node")
			if err == nil {
				t.Fatalf("getNode unexpectedly succeeded against status %d server", tc.status)
			}
			if !errors.Is(err, tc.wantErr) {
				t.Errorf("errors.Is(err, %v) = false; err = %v", tc.wantErr, err)
			}
			for _, neg := range tc.wantNot {
				if errors.Is(err, neg) {
					t.Errorf("errors.Is(err, %v) = true, want false; err = %v", neg, err)
				}
			}

			// The wrapped error preserves the original UnexpectedResponseError
			// so callers that need richer detail (status text, body) can
			// errors.As to it.
			var ure api.UnexpectedResponseError
			if !errors.As(err, &ure) {
				t.Errorf("errors.As to UnexpectedResponseError failed; err = %v", err)
			} else if ure.StatusCode() != tc.status {
				t.Errorf("ure.StatusCode() = %d, want %d", ure.StatusCode(), tc.status)
			}
		})
	}
}

// TestClassifyError_NonHTTPMapsToTransient confirms transport errors
// (connection refused, malformed JSON) classify as transient since the
// request never reached a definitive Nomad answer.
func TestClassifyError_NonHTTPMapsToTransient(t *testing.T) {
	cfg := api.DefaultConfig()
	// Point at a port nothing is listening on. Using 1 ensures connection
	// refused without going through DNS.
	cfg.Address = "http://127.0.0.1:1"
	client, err := api.NewClient(cfg)
	if err != nil {
		t.Fatalf("api.NewClient: %v", err)
	}
	ops := &realNomadOps{client: client}

	_, err = ops.getNode(context.Background(), "any-node")
	if err == nil {
		t.Fatalf("getNode unexpectedly succeeded against unreachable address")
	}
	if !errors.Is(err, ErrNomadTransient) {
		t.Errorf("errors.Is(err, ErrNomadTransient) = false; err = %v", err)
	}
}

// TestNewRealNomadOps_RequiresAddress confirms newRealNomadOps refuses to
// silently default to localhost when NOMAD_ADDR is unset — the production
// deployment is off-cluster, so misconfiguration should surface eagerly.
func TestNewRealNomadOps_RequiresAddress(t *testing.T) {
	t.Setenv("NOMAD_ADDR", "")
	t.Setenv("NOMAD_TOKEN", "")
	_, err := newRealNomadOps()
	if err == nil {
		t.Fatalf("newRealNomadOps unexpectedly succeeded with no NOMAD_ADDR")
	}
}

// TestNewRealNomadOps_UsesAddressFromEnv confirms NOMAD_ADDR is honored.
func TestNewRealNomadOps_UsesAddressFromEnv(t *testing.T) {
	t.Setenv("NOMAD_ADDR", "http://nomad.example.com:4646")
	t.Setenv("NOMAD_TOKEN", "secret-token")
	ops, err := newRealNomadOps()
	if err != nil {
		t.Fatalf("newRealNomadOps: %v", err)
	}
	if got := ops.client.Address(); got != "http://nomad.example.com:4646" {
		t.Errorf("client.Address() = %q, want http://nomad.example.com:4646", got)
	}
}
