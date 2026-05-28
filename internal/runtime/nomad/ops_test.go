package nomad

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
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
	_, err := newRealNomadOps("", "")
	if err == nil {
		t.Fatalf("newRealNomadOps unexpectedly succeeded with no NOMAD_ADDR")
	}
}

// TestNewRealNomadOps_UsesAddressFromEnv confirms NOMAD_ADDR is honored.
func TestNewRealNomadOps_UsesAddressFromEnv(t *testing.T) {
	t.Setenv("NOMAD_ADDR", "http://nomad.example.com:4646")
	t.Setenv("NOMAD_TOKEN", "secret-token")
	ops, err := newRealNomadOps("", "")
	if err != nil {
		t.Fatalf("newRealNomadOps: %v", err)
	}
	if got := ops.client.Address(); got != "http://nomad.example.com:4646" {
		t.Errorf("client.Address() = %q, want http://nomad.example.com:4646", got)
	}
}

// TestNewRealNomadOps_AddressFromConfigAndEnv covers the four address
// resolution cases for a config-supplied (NomadConfig) address: config-only,
// env-only, both (env wins, so ops can override per-machine), and neither
// (errors instead of silently defaulting to localhost).
func TestNewRealNomadOps_AddressFromConfigAndEnv(t *testing.T) {
	const (
		envAddr = "http://env.example:4646"
		cfgAddr = "http://cfg.example:4646"
	)
	t.Run("config used when env unset", func(t *testing.T) {
		t.Setenv("NOMAD_ADDR", "")
		t.Setenv("NOMAD_TOKEN", "")
		ops, err := newRealNomadOps(cfgAddr, "")
		if err != nil {
			t.Fatalf("newRealNomadOps: %v", err)
		}
		if got := ops.client.Address(); got != cfgAddr {
			t.Errorf("client.Address() = %q, want config address %q", got, cfgAddr)
		}
	})
	t.Run("env used when config unset", func(t *testing.T) {
		t.Setenv("NOMAD_ADDR", envAddr)
		t.Setenv("NOMAD_TOKEN", "")
		ops, err := newRealNomadOps("", "")
		if err != nil {
			t.Fatalf("newRealNomadOps: %v", err)
		}
		if got := ops.client.Address(); got != envAddr {
			t.Errorf("client.Address() = %q, want env address %q", got, envAddr)
		}
	})
	t.Run("env wins when both set", func(t *testing.T) {
		t.Setenv("NOMAD_ADDR", envAddr)
		t.Setenv("NOMAD_TOKEN", "")
		ops, err := newRealNomadOps(cfgAddr, "")
		if err != nil {
			t.Fatalf("newRealNomadOps: %v", err)
		}
		if got := ops.client.Address(); got != envAddr {
			t.Errorf("client.Address() = %q, want env address %q to win", got, envAddr)
		}
	})
	t.Run("error when both unset", func(t *testing.T) {
		t.Setenv("NOMAD_ADDR", "")
		t.Setenv("NOMAD_TOKEN", "")
		if _, err := newRealNomadOps("", ""); err == nil {
			t.Fatal("newRealNomadOps succeeded with no address from env or config")
		} else if !strings.Contains(err.Error(), "NOMAD_ADDR") {
			t.Errorf("error = %v, want NOMAD_ADDR mention", err)
		}
	})
}

// TestResolveNomadConn_TokenPrecedence verifies the ACL token follows the same
// env-wins-over-config rule as the address. The api client exposes no token
// getter, so the resolution is checked through resolveNomadConn directly.
func TestResolveNomadConn_TokenPrecedence(t *testing.T) {
	const addr = "http://nomad.example:4646"
	t.Run("config token used when env unset", func(t *testing.T) {
		t.Setenv("NOMAD_ADDR", "")
		t.Setenv("NOMAD_TOKEN", "")
		_, tok, err := resolveNomadConn(addr, "cfg-token")
		if err != nil {
			t.Fatalf("resolveNomadConn: %v", err)
		}
		if tok != "cfg-token" {
			t.Errorf("token = %q, want config token", tok)
		}
	})
	t.Run("env token wins when both set", func(t *testing.T) {
		t.Setenv("NOMAD_ADDR", "")
		t.Setenv("NOMAD_TOKEN", "env-token")
		_, tok, err := resolveNomadConn(addr, "cfg-token")
		if err != nil {
			t.Fatalf("resolveNomadConn: %v", err)
		}
		if tok != "env-token" {
			t.Errorf("token = %q, want env token to win", tok)
		}
	})
}
