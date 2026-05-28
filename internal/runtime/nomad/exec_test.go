package nomad

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/hashicorp/nomad/api"
)

// TestExecCapture_HappyPath confirms stdout is captured and returned, and
// that stdin is plumbed through to the exec callback.
func TestExecCapture_HappyPath(t *testing.T) {
	f := newFakeNomadOps()
	f.execFunc = func(_, task string, cmd []string, stdin io.Reader, stdout, _ io.Writer) (int, error) {
		if task != "agent" {
			return 1, nil
		}
		if got, want := strings.Join(cmd, " "), "echo hi"; got != want {
			t.Errorf("cmd = %q, want %q", got, want)
		}
		in, _ := io.ReadAll(stdin)
		if string(in) != "from-stdin" {
			t.Errorf("stdin = %q, want %q", in, "from-stdin")
		}
		_, _ = stdout.Write([]byte("captured-output"))
		return 0, nil
	}

	out, err := execCapture(
		context.Background(),
		f,
		&api.Allocation{ID: "alloc-1"},
		"agent",
		[]string{"echo", "hi"},
		strings.NewReader("from-stdin"),
	)
	if err != nil {
		t.Fatalf("execCapture: %v", err)
	}
	if out != "captured-output" {
		t.Errorf("out = %q, want %q", out, "captured-output")
	}
}

// TestExecCapture_NilStdin confirms a nil stdin is acceptable — common for
// commands that don't need input (tmux has-session, capture-pane, etc.).
func TestExecCapture_NilStdin(t *testing.T) {
	f := newFakeNomadOps()
	f.execFunc = func(_, _ string, _ []string, stdin io.Reader, stdout, _ io.Writer) (int, error) {
		if stdin != nil {
			// Reading nil-as-io.Reader would panic; ensure callers never see it
			// dereferenced. The wrapper passes whatever the user gave us, so
			// nil means nil — caller (execFunc) must tolerate it.
			t.Errorf("stdin = %T, want nil", stdin)
		}
		_, _ = stdout.Write([]byte("ok"))
		return 0, nil
	}

	out, err := execCapture(
		context.Background(),
		f,
		&api.Allocation{ID: "alloc-1"},
		"agent",
		[]string{"tmux", "has-session"},
		nil,
	)
	if err != nil {
		t.Fatalf("execCapture: %v", err)
	}
	if out != "ok" {
		t.Errorf("out = %q, want %q", out, "ok")
	}
}

// TestExecCapture_NonZeroExitIsError confirms the wrapper translates a clean
// non-zero exit (no underlying err) into an error so callers can branch on
// err alone — the K8s execInPod pattern.
func TestExecCapture_NonZeroExitIsError(t *testing.T) {
	f := newFakeNomadOps()
	f.execFunc = func(_, _ string, _ []string, _ io.Reader, stdout, stderr io.Writer) (int, error) {
		_, _ = stdout.Write([]byte("partial-stdout"))
		_, _ = stderr.Write([]byte("command failed"))
		return 7, nil
	}

	out, err := execCapture(
		context.Background(),
		f,
		&api.Allocation{ID: "alloc-xyz"},
		"agent",
		[]string{"false"},
		nil,
	)
	if err == nil {
		t.Fatal("expected error for exit code 7")
	}
	if out != "partial-stdout" {
		t.Errorf("partial stdout lost; got %q", out)
	}
	msg := err.Error()
	if !strings.Contains(msg, "alloc-xyz") {
		t.Errorf("error missing alloc ID: %q", msg)
	}
	if !strings.Contains(msg, "agent") {
		t.Errorf("error missing task name: %q", msg)
	}
	if !strings.Contains(msg, "exit 7") {
		t.Errorf("error missing exit code: %q", msg)
	}
	if !strings.Contains(msg, "command failed") {
		t.Errorf("error missing stderr text: %q", msg)
	}
}

// TestExecCapture_NonZeroExitWithoutStderr confirms the error is still useful
// when the failing command wrote nothing to stderr.
func TestExecCapture_NonZeroExitWithoutStderr(t *testing.T) {
	f := newFakeNomadOps()
	f.execFunc = func(_, _ string, _ []string, _ io.Reader, _, _ io.Writer) (int, error) {
		return 1, nil
	}

	_, err := execCapture(
		context.Background(),
		f,
		&api.Allocation{ID: "alloc-1"},
		"agent",
		[]string{"false"},
		nil,
	)
	if err == nil {
		t.Fatal("expected error for exit 1")
	}
	if !strings.Contains(err.Error(), "exit 1") {
		t.Errorf("error missing exit code: %v", err)
	}
}

// TestExecCapture_UnderlyingErrorPropagates confirms transport-level errors
// (classified by classifyError) come through wrapped — and that errors.Is
// against the original sentinel still works so callers can detect retriable
// vs fatal failures.
func TestExecCapture_UnderlyingErrorPropagates(t *testing.T) {
	f := newFakeNomadOps()
	underlying := ErrNomadTransient
	f.execFunc = func(_, _ string, _ []string, _ io.Reader, stdout, stderr io.Writer) (int, error) {
		_, _ = stdout.Write([]byte("some-output"))
		_, _ = stderr.Write([]byte("oh no"))
		return -2, underlying
	}

	out, err := execCapture(
		context.Background(),
		f,
		&api.Allocation{ID: "alloc-42"},
		"agent",
		[]string{"tmux", "send-keys"},
		nil,
	)
	if err == nil {
		t.Fatal("expected error")
	}
	if !errors.Is(err, ErrNomadTransient) {
		t.Errorf("errors.Is(err, ErrNomadTransient) = false; err = %v", err)
	}
	if out != "some-output" {
		t.Errorf("partial output lost; got %q", out)
	}
	if !strings.Contains(err.Error(), "oh no") {
		t.Errorf("error missing stderr text: %v", err)
	}
	if !strings.Contains(err.Error(), "alloc-42") {
		t.Errorf("error missing alloc ID: %v", err)
	}
}

// TestExecCapture_UnderlyingErrorWithoutStderr confirms the error format when
// the lower-level call failed but nothing was written to stderr.
func TestExecCapture_UnderlyingErrorWithoutStderr(t *testing.T) {
	f := newFakeNomadOps()
	underlying := errors.New("connection refused")
	f.execFunc = func(_, _ string, _ []string, _ io.Reader, _, _ io.Writer) (int, error) {
		return -2, underlying
	}

	_, err := execCapture(
		context.Background(),
		f,
		&api.Allocation{ID: "alloc-1"},
		"agent",
		[]string{"tmux", "ls"},
		nil,
	)
	if err == nil {
		t.Fatal("expected error")
	}
	if !errors.Is(err, underlying) {
		t.Errorf("errors.Is to underlying err failed: %v", err)
	}
}

// TestExecCapture_ContextCancellation confirms a canceled context surfaces
// the cancellation error unchanged (classifyError passes ctx errs through,
// and execCapture must not bury them under "exit N" framing).
func TestExecCapture_ContextCancellation(t *testing.T) {
	f := newFakeNomadOps()
	f.execFunc = func(_, _ string, _ []string, _ io.Reader, _, _ io.Writer) (int, error) {
		// Simulate the lower-level returning ctx.Err() — the api.Client's
		// execSession.run does exactly this when ctx is canceled.
		return -2, context.Canceled
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := execCapture(
		ctx,
		f,
		&api.Allocation{ID: "alloc-1"},
		"agent",
		[]string{"tmux", "ls"},
		nil,
	)
	if err == nil {
		t.Fatal("expected error")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("errors.Is(err, context.Canceled) = false; err = %v", err)
	}
}

// TestExecCapture_RecordsCall confirms execCapture goes through the ops
// interface so fake call recording sees it — necessary for provider-level
// tests to assert exec invocations.
func TestExecCapture_RecordsCall(t *testing.T) {
	f := newFakeNomadOps()
	_, err := execCapture(
		context.Background(),
		f,
		&api.Allocation{ID: "alloc-1"},
		"agent",
		[]string{"tmux", "ls"},
		nil,
	)
	if err != nil {
		t.Fatalf("execCapture: %v", err)
	}
	calls := f.methodCalls()
	if len(calls) != 1 || calls[0] != "execInAlloc" {
		t.Errorf("calls = %v, want [execInAlloc]", calls)
	}
}

// TestExecCapture_NilAlloc confirms the wrapper produces a sensible error
// rather than panicking when handed a nil allocation. Callers should never
// pass nil, but defensive labeling is cheap.
func TestExecCapture_NilAlloc(t *testing.T) {
	f := newFakeNomadOps()
	f.execFunc = func(_, _ string, _ []string, _ io.Reader, _, _ io.Writer) (int, error) {
		return 1, nil
	}

	_, err := execCapture(
		context.Background(),
		f,
		nil,
		"agent",
		[]string{"false"},
		nil,
	)
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "<nil>") {
		t.Errorf("error should label nil alloc; got %v", err)
	}
}
