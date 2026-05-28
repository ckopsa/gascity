package nomad

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"testing"

	"github.com/hashicorp/nomad/api"
)

// TestFake_RegisterAndStopJob exercises the happy path: a job is registered,
// listed (well, fetched), and stopped. Confirms the recorded call list and
// the in-memory job map both track state.
func TestFake_RegisterAndStopJob(t *testing.T) {
	f := newFakeNomadOps()
	ctx := context.Background()

	id := "gc-session-foo"
	job := &api.Job{ID: &id}
	resp, err := f.registerJob(ctx, job)
	if err != nil {
		t.Fatalf("registerJob: %v", err)
	}
	if resp == nil || resp.EvalID == "" {
		t.Fatalf("expected non-empty EvalID, got %+v", resp)
	}

	evalID, err := f.stopJob(ctx, id, true)
	if err != nil {
		t.Fatalf("stopJob: %v", err)
	}
	if evalID == "" {
		t.Errorf("expected non-empty stop eval ID")
	}

	// Job map should be empty after a purge stop.
	if _, ok := f.jobs[id]; ok {
		t.Errorf("job %q still present after purge stop", id)
	}

	wantCalls := []string{"registerJob", "stopJob"}
	if got := f.methodCalls(); !reflect.DeepEqual(got, wantCalls) {
		t.Errorf("calls = %v, want %v", got, wantCalls)
	}
}

// TestFake_StopJobNotFound confirms the fake surfaces ErrNomadNotFound when
// stopping a non-existent job — the same contract realNomadOps offers.
func TestFake_StopJobNotFound(t *testing.T) {
	f := newFakeNomadOps()
	_, err := f.stopJob(context.Background(), "does-not-exist", false)
	if err == nil {
		t.Fatal("stopJob unexpectedly succeeded for missing job")
	}
	if !errors.Is(err, ErrNomadNotFound) {
		t.Errorf("errors.Is(err, ErrNomadNotFound) = false; err = %v", err)
	}
}

// TestFake_ConfigurableError confirms tests can inject specific errors per
// method without rewriting the fake.
func TestFake_ConfigurableError(t *testing.T) {
	f := newFakeNomadOps()
	wantErr := errors.New("synthetic register failure")
	f.registerErr = wantErr

	id := "x"
	_, err := f.registerJob(context.Background(), &api.Job{ID: &id})
	if !errors.Is(err, wantErr) {
		t.Errorf("registerJob err = %v, want %v", err, wantErr)
	}
	// Even though it failed, the call must be recorded for assertions.
	if got := f.methodCalls(); len(got) != 1 || got[0] != "registerJob" {
		t.Errorf("calls = %v, want [registerJob]", got)
	}
}

// TestFake_ListAllocsFiltering exercises the minimal go-bexpr subset that
// the fake implements — enough for provider tests to assert routing.
func TestFake_ListAllocsFiltering(t *testing.T) {
	f := newFakeNomadOps()
	f.allocs["a1"] = &api.Allocation{ID: "a1", JobID: "job-a", TaskGroup: "agent", ClientStatus: "running"}
	f.allocs["a2"] = &api.Allocation{ID: "a2", JobID: "job-b", TaskGroup: "agent", ClientStatus: "complete"}
	f.allocs["a3"] = &api.Allocation{ID: "a3", JobID: "job-a", TaskGroup: "sidecar", ClientStatus: "running"}

	stubs, _, err := f.listAllocs(context.Background(), `JobID == "job-a"`, nil)
	if err != nil {
		t.Fatalf("listAllocs: %v", err)
	}
	if len(stubs) != 2 {
		t.Errorf("len(stubs) = %d, want 2", len(stubs))
	}

	stubs, _, err = f.listAllocs(context.Background(), `ClientStatus == "running"`, nil)
	if err != nil {
		t.Fatalf("listAllocs: %v", err)
	}
	if len(stubs) != 2 {
		t.Errorf("len(stubs) = %d, want 2", len(stubs))
	}

	stubs, _, err = f.listAllocs(context.Background(), "", nil)
	if err != nil {
		t.Fatalf("listAllocs: %v", err)
	}
	if len(stubs) != 3 {
		t.Errorf("empty filter returned %d, want 3 (all)", len(stubs))
	}
}

// TestFake_ExecInAlloc confirms the exec hook receives stdin and can write
// to stdout/stderr — the contract callers like le-nno1.3 will rely on.
func TestFake_ExecInAlloc(t *testing.T) {
	f := newFakeNomadOps()
	f.execFunc = func(_, task string, _ []string, stdin io.Reader, stdout, _ io.Writer) (int, error) {
		if task != "agent" {
			return 1, fmt.Errorf("unexpected task %q", task)
		}
		buf, _ := io.ReadAll(stdin)
		_, _ = stdout.Write([]byte("got:" + string(buf)))
		return 42, nil
	}

	var stdout bytes.Buffer
	exit, err := f.execInAlloc(
		context.Background(),
		&api.Allocation{ID: "a1"},
		"agent",
		[]string{"echo", "hi"},
		false,
		strings.NewReader("from-stdin"),
		&stdout,
		io.Discard,
	)
	if err != nil {
		t.Fatalf("execInAlloc: %v", err)
	}
	if exit != 42 {
		t.Errorf("exit = %d, want 42", exit)
	}
	if got := stdout.String(); got != "got:from-stdin" {
		t.Errorf("stdout = %q, want %q", got, "got:from-stdin")
	}
}

// TestFake_StreamAllocLogsDefault confirms the default behavior — closed
// frames channel — so tests not configuring logsFunc don't hang.
func TestFake_StreamAllocLogsDefault(t *testing.T) {
	f := newFakeNomadOps()
	frames, errs := f.streamAllocLogs(
		context.Background(),
		&api.Allocation{ID: "a1"},
		"agent", "stdout", "end", 0, false, make(chan struct{}),
	)
	if frames == nil || errs == nil {
		t.Fatal("nil channel returned")
	}
	// Reading from a closed channel yields zero value immediately.
	if _, ok := <-frames; ok {
		t.Errorf("expected closed frames channel; got an entry")
	}
}
