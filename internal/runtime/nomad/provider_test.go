package nomad

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/nomad/api"

	"github.com/gastownhall/gascity/internal/runtime"
)

// --- helpers ---

// newFakeProvider returns a Provider wired to a fakeNomadOps with sensible
// defaults. Tests override fake fields directly to script behavior.
func newFakeProvider(t *testing.T) (*Provider, *fakeNomadOps) {
	t.Helper()
	ops := newFakeNomadOps()
	p := newProviderWithOps(ops)
	p.image = "test-image:latest"
	p.namespace = "default"
	// postStartSettle=0 keeps Start tests fast.
	p.postStartSettle = 0
	return p, ops
}

// seedRunningAlloc registers a fake job + alloc for the given session and
// returns the alloc ID. Most provider methods need a discoverable running
// alloc; this helper avoids the boilerplate.
func seedRunningAlloc(t *testing.T, ops *fakeNomadOps, sessionName string) string {
	t.Helper()
	jobID := SanitizeJobID(sessionName)
	allocID := "alloc-" + jobID
	idCopy := jobID
	ops.mu.Lock()
	ops.jobs[jobID] = &api.Job{
		ID:        &idCopy,
		Name:      stringPtr(sessionName),
		Namespace: stringPtr("default"),
		Type:      stringPtr("service"),
		Meta: map[string]string{
			"gc_session":      SanitizeMetaValue(sessionName),
			"gc-session-name": sessionName,
		},
	}
	ops.allocs[allocID] = &api.Allocation{
		ID:           allocID,
		JobID:        jobID,
		TaskGroup:    taskGroupName,
		ClientStatus: api.AllocClientStatusRunning,
		CreateTime:   time.Now().UnixNano(),
		TaskStates: map[string]*api.TaskState{
			taskNameAgent: {State: "running"},
		},
	}
	ops.mu.Unlock()
	return allocID
}

// scriptExec returns an execFunc that responds to exec calls based on the
// command tokens. Calls not matched by any rule return exit 0 with no
// output (the same default behavior as the bare fake).
type execRule struct {
	match  func(task string, cmd []string) bool
	stdout string
	stderr string
	exit   int
	err    error
}

func scriptExec(rules ...execRule) func(allocID, task string, cmd []string, stdin io.Reader, stdout, stderr io.Writer) (int, error) {
	return func(_ string, task string, cmd []string, _ io.Reader, stdout, stderr io.Writer) (int, error) {
		for _, r := range rules {
			if r.match(task, cmd) {
				if r.stdout != "" && stdout != nil {
					_, _ = stdout.Write([]byte(r.stdout))
				}
				if r.stderr != "" && stderr != nil {
					_, _ = stderr.Write([]byte(r.stderr))
				}
				return r.exit, r.err
			}
		}
		return 0, nil
	}
}

func cmdHasPrefix(want ...string) func(task string, cmd []string) bool {
	return func(_ string, cmd []string) bool {
		if len(cmd) < len(want) {
			return false
		}
		for i := range want {
			if cmd[i] != want[i] {
				return false
			}
		}
		return true
	}
}

// --- Provider method tests ---

func TestProviderImplementsRuntimeProvider(_ *testing.T) {
	// Compile-time assertion duplicated for explicit coverage — keeps the
	// signature drift visible if Provider gains or loses a method.
	var _ runtime.Provider = (*Provider)(nil)
	var _ runtime.SleepCapabilityProvider = (*Provider)(nil)
}

func TestCapabilitiesReportsActivityOnly(t *testing.T) {
	p, _ := newFakeProvider(t)
	caps := p.Capabilities()
	if !caps.CanReportActivity {
		t.Errorf("CanReportActivity = false, want true")
	}
	if caps.CanReportAttachment {
		t.Errorf("CanReportAttachment = true, want false")
	}
}

func TestSleepCapabilityIsTimedOnly(t *testing.T) {
	p, _ := newFakeProvider(t)
	if got := p.SleepCapability("any"); got != runtime.SessionSleepCapabilityTimedOnly {
		t.Errorf("SleepCapability = %q, want %q", got, runtime.SessionSleepCapabilityTimedOnly)
	}
}

func TestStopDeregistersJobWithPurge(t *testing.T) {
	p, ops := newFakeProvider(t)
	seedRunningAlloc(t, ops, "claude-le-foo")
	jobID := SanitizeJobID("claude-le-foo")

	if err := p.Stop("claude-le-foo"); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	// Look for the stopJob call with purge=true.
	var found bool
	for _, c := range ops.calls {
		if c.method == "stopJob" && c.jobID == jobID && c.purge {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("stopJob(%s, purge=true) not called; calls=%v", jobID, ops.methodCalls())
	}
}

func TestStopIsIdempotentForAbsentJob(t *testing.T) {
	p, _ := newFakeProvider(t)
	if err := p.Stop("does-not-exist"); err != nil {
		t.Errorf("Stop on absent job returned %v, want nil", err)
	}
}

func TestInterruptSendsCtrlCToAgentTask(t *testing.T) {
	p, ops := newFakeProvider(t)
	seedRunningAlloc(t, ops, "claude-le-foo")
	if err := p.Interrupt("claude-le-foo"); err != nil {
		t.Fatalf("Interrupt: %v", err)
	}
	// Verify a tmux send-keys C-c was sent against the agent task.
	var found bool
	for _, c := range ops.calls {
		if c.method != "execInAlloc" || c.task != taskNameAgent {
			continue
		}
		if len(c.cmd) >= 5 && c.cmd[0] == "tmux" && c.cmd[1] == "send-keys" &&
			c.cmd[2] == "-t" && c.cmd[4] == "C-c" {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("tmux send-keys C-c not exec'd; calls=%v", ops.methodCalls())
	}
}

func TestInterruptIsBestEffortForAbsentSession(t *testing.T) {
	p, _ := newFakeProvider(t)
	if err := p.Interrupt("does-not-exist"); err != nil {
		t.Errorf("Interrupt absent session returned %v, want nil", err)
	}
}

func TestIsRunningRequiresAliveTmux(t *testing.T) {
	p, ops := newFakeProvider(t)
	seedRunningAlloc(t, ops, "claude-le-foo")

	// Default: every exec succeeds → tmux has-session succeeds → true.
	if !p.IsRunning("claude-le-foo") {
		t.Fatalf("IsRunning = false, want true with healthy tmux")
	}

	// Make tmux has-session fail; IsRunning should report false even with running alloc.
	ops.execFunc = scriptExec(execRule{
		match: cmdHasPrefix("tmux", "has-session"),
		exit:  1,
		err:   errors.New("no server running"),
	})
	if p.IsRunning("claude-le-foo") {
		t.Errorf("IsRunning = true, want false when tmux has-session fails")
	}
}

func TestIsRunningFalseForAbsentSession(t *testing.T) {
	p, _ := newFakeProvider(t)
	if p.IsRunning("nope") {
		t.Errorf("IsRunning(nope) = true, want false")
	}
}

func TestIsAttachedParsesSessionAttachedFlag(t *testing.T) {
	p, ops := newFakeProvider(t)
	seedRunningAlloc(t, ops, "claude-le-foo")
	ops.execFunc = scriptExec(execRule{
		match:  cmdHasPrefix("tmux", "display-message"),
		stdout: "1\n",
	})
	if !p.IsAttached("claude-le-foo") {
		t.Errorf("IsAttached = false, want true when tmux reports session_attached=1")
	}

	ops.execFunc = scriptExec(execRule{
		match:  cmdHasPrefix("tmux", "display-message"),
		stdout: "0\n",
	})
	if p.IsAttached("claude-le-foo") {
		t.Errorf("IsAttached = true, want false when tmux reports session_attached=0")
	}
}

func TestProcessAliveTrueForEmptyNames(t *testing.T) {
	p, ops := newFakeProvider(t)
	seedRunningAlloc(t, ops, "claude-le-foo")
	if !p.ProcessAlive("claude-le-foo", nil) {
		t.Errorf("ProcessAlive with no names = false, want true")
	}
	if !p.ProcessAlive("claude-le-foo", []string{}) {
		t.Errorf("ProcessAlive with empty slice = false, want true")
	}
}

func TestProcessAlivePgrepsInsideAlloc(t *testing.T) {
	p, ops := newFakeProvider(t)
	seedRunningAlloc(t, ops, "claude-le-foo")
	var pgrepSeen string
	var mu sync.Mutex
	ops.execFunc = func(_, task string, cmd []string, _ io.Reader, _, _ io.Writer) (int, error) {
		if len(cmd) >= 1 && cmd[0] == "pgrep" {
			mu.Lock()
			pgrepSeen = strings.Join(cmd, " ")
			mu.Unlock()
			if len(cmd) >= 3 && cmd[2] == "node" {
				return 0, nil // found
			}
			return 1, errors.New("not found")
		}
		_ = task
		return 0, nil
	}
	if !p.ProcessAlive("claude-le-foo", []string{"node"}) {
		t.Errorf("ProcessAlive(node) = false, want true when pgrep matches")
	}
	if !strings.Contains(pgrepSeen, "pgrep -f node") {
		t.Errorf("pgrep call = %q, want 'pgrep -f node'", pgrepSeen)
	}
	if p.ProcessAlive("claude-le-foo", []string{"missing"}) {
		t.Errorf("ProcessAlive(missing) = true, want false when pgrep returns exit 1")
	}
}

func TestProcessAliveFalseForDrainingAlloc(t *testing.T) {
	p, ops := newFakeProvider(t)
	allocID := seedRunningAlloc(t, ops, "claude-le-foo")
	ops.mu.Lock()
	ops.allocs[allocID].DesiredStatus = api.AllocDesiredStatusStop
	ops.mu.Unlock()
	if p.ProcessAlive("claude-le-foo", []string{"node"}) {
		t.Errorf("ProcessAlive = true for draining alloc, want false")
	}
}

func TestNudgeSendsMessageThenEnter(t *testing.T) {
	p, ops := newFakeProvider(t)
	seedRunningAlloc(t, ops, "claude-le-foo")

	if err := p.Nudge("claude-le-foo", runtime.TextContent("hello world")); err != nil {
		t.Fatalf("Nudge: %v", err)
	}
	var sendKeysLiteral, sendKeysEnter bool
	for _, c := range ops.calls {
		if c.method != "execInAlloc" {
			continue
		}
		if len(c.cmd) == 6 && c.cmd[0] == "tmux" && c.cmd[1] == "send-keys" &&
			c.cmd[4] == "-l" && c.cmd[5] == "hello world" {
			sendKeysLiteral = true
		}
		if len(c.cmd) == 5 && c.cmd[0] == "tmux" && c.cmd[1] == "send-keys" &&
			c.cmd[4] == "Enter" {
			sendKeysEnter = true
		}
	}
	if !sendKeysLiteral {
		t.Errorf("missing tmux send-keys -l literal call")
	}
	if !sendKeysEnter {
		t.Errorf("missing tmux send-keys Enter call")
	}
}

func TestNudgeNoopForEmptyContent(t *testing.T) {
	p, ops := newFakeProvider(t)
	seedRunningAlloc(t, ops, "claude-le-foo")
	if err := p.Nudge("claude-le-foo", nil); err != nil {
		t.Fatalf("Nudge: %v", err)
	}
	// No exec calls because the message flattens to empty.
	for _, c := range ops.calls {
		if c.method == "execInAlloc" {
			t.Errorf("Nudge with empty content exec'd %v", c.cmd)
		}
	}
}

func TestSendKeysSendsBareKeystrokes(t *testing.T) {
	p, ops := newFakeProvider(t)
	seedRunningAlloc(t, ops, "claude-le-foo")
	if err := p.SendKeys("claude-le-foo", "Down", "Enter"); err != nil {
		t.Fatalf("SendKeys: %v", err)
	}
	var found bool
	for _, c := range ops.calls {
		if c.method != "execInAlloc" {
			continue
		}
		if len(c.cmd) == 6 && c.cmd[0] == "tmux" && c.cmd[1] == "send-keys" &&
			c.cmd[2] == "-t" && c.cmd[4] == "Down" && c.cmd[5] == "Enter" {
			found = true
		}
	}
	if !found {
		t.Errorf("expected tmux send-keys Down Enter; calls=%v", ops.calls)
	}
}

func TestRunLiveIsNoop(t *testing.T) {
	p, _ := newFakeProvider(t)
	if err := p.RunLive("any", runtime.Config{}); err != nil {
		t.Errorf("RunLive: %v", err)
	}
}

func TestSetMetaUsesTmuxSetEnvironment(t *testing.T) {
	p, ops := newFakeProvider(t)
	seedRunningAlloc(t, ops, "claude-le-foo")
	if err := p.SetMeta("claude-le-foo", "GC_DRAIN", "1"); err != nil {
		t.Fatalf("SetMeta: %v", err)
	}
	want := []string{"tmux", "set-environment", "-t", tmuxSession, "GC_DRAIN", "1"}
	if !execContainsCmd(ops.calls, want) {
		t.Errorf("missing tmux set-environment call %v; calls=%v", want, ops.calls)
	}
}

func TestGetMetaParsesTmuxShowEnvironment(t *testing.T) {
	p, ops := newFakeProvider(t)
	seedRunningAlloc(t, ops, "claude-le-foo")
	ops.execFunc = scriptExec(execRule{
		match:  cmdHasPrefix("tmux", "show-environment"),
		stdout: "GC_DRAIN=1\n",
	})
	got, err := p.GetMeta("claude-le-foo", "GC_DRAIN")
	if err != nil {
		t.Fatalf("GetMeta: %v", err)
	}
	if got != "1" {
		t.Errorf("GetMeta = %q, want %q", got, "1")
	}
}

func TestGetMetaReturnsEmptyForUnsetKey(t *testing.T) {
	p, ops := newFakeProvider(t)
	seedRunningAlloc(t, ops, "claude-le-foo")
	ops.execFunc = scriptExec(execRule{
		match:  cmdHasPrefix("tmux", "show-environment"),
		stdout: "-GC_DRAIN\n",
	})
	got, err := p.GetMeta("claude-le-foo", "GC_DRAIN")
	if err != nil {
		t.Fatalf("GetMeta: %v", err)
	}
	if got != "" {
		t.Errorf("GetMeta unset = %q, want empty", got)
	}
}

func TestRemoveMetaUsesTmuxSetEnvironmentUnset(t *testing.T) {
	p, ops := newFakeProvider(t)
	seedRunningAlloc(t, ops, "claude-le-foo")
	if err := p.RemoveMeta("claude-le-foo", "GC_DRAIN"); err != nil {
		t.Fatalf("RemoveMeta: %v", err)
	}
	want := []string{"tmux", "set-environment", "-t", tmuxSession, "-u", "GC_DRAIN"}
	if !execContainsCmd(ops.calls, want) {
		t.Errorf("missing tmux set-environment -u call %v", want)
	}
}

func TestPeekWithLinesPassesNegativeSArg(t *testing.T) {
	p, ops := newFakeProvider(t)
	seedRunningAlloc(t, ops, "claude-le-foo")
	ops.execFunc = scriptExec(execRule{
		match:  cmdHasPrefix("tmux", "capture-pane"),
		stdout: "hello\nworld\n",
	})
	got, err := p.Peek("claude-le-foo", 100)
	if err != nil {
		t.Fatalf("Peek: %v", err)
	}
	if got != "hello\nworld\n" {
		t.Errorf("Peek = %q, want %q", got, "hello\nworld\n")
	}
	// Verify the -S argument is "-100" (negative line count).
	var sArg string
	for _, c := range ops.calls {
		if c.method != "execInAlloc" {
			continue
		}
		for i, t := range c.cmd {
			if t == "-S" && i+1 < len(c.cmd) {
				sArg = c.cmd[i+1]
			}
		}
	}
	if sArg != "-100" {
		t.Errorf("capture-pane -S arg = %q, want %q", sArg, "-100")
	}
}

func TestPeekWithZeroLinesCapturesAll(t *testing.T) {
	p, ops := newFakeProvider(t)
	seedRunningAlloc(t, ops, "claude-le-foo")
	if _, err := p.Peek("claude-le-foo", 0); err != nil {
		t.Fatalf("Peek: %v", err)
	}
	// -S "-" means "from the beginning of history".
	var sArg string
	for _, c := range ops.calls {
		if c.method != "execInAlloc" {
			continue
		}
		for i, t := range c.cmd {
			if t == "-S" && i+1 < len(c.cmd) {
				sArg = c.cmd[i+1]
			}
		}
	}
	if sArg != "-" {
		t.Errorf("Peek(0) -S arg = %q, want %q", sArg, "-")
	}
}

func TestGetLastActivityParsesEpochSeconds(t *testing.T) {
	p, ops := newFakeProvider(t)
	seedRunningAlloc(t, ops, "claude-le-foo")
	ops.execFunc = scriptExec(execRule{
		match:  cmdHasPrefix("tmux", "display-message"),
		stdout: "1700000000\n",
	})
	got, err := p.GetLastActivity("claude-le-foo")
	if err != nil {
		t.Fatalf("GetLastActivity: %v", err)
	}
	if got.Unix() != 1700000000 {
		t.Errorf("GetLastActivity = %v, want unix 1700000000", got.Unix())
	}
}

func TestGetLastActivityReturnsZeroForBadOutput(t *testing.T) {
	p, ops := newFakeProvider(t)
	seedRunningAlloc(t, ops, "claude-le-foo")
	ops.execFunc = scriptExec(execRule{
		match:  cmdHasPrefix("tmux", "display-message"),
		stdout: "garbage\n",
	})
	got, err := p.GetLastActivity("claude-le-foo")
	if err != nil {
		t.Fatalf("GetLastActivity: %v", err)
	}
	if !got.IsZero() {
		t.Errorf("GetLastActivity = %v, want zero for non-numeric output", got)
	}
}

func TestClearScrollbackInvokesTmuxClearHistory(t *testing.T) {
	p, ops := newFakeProvider(t)
	seedRunningAlloc(t, ops, "claude-le-foo")
	if err := p.ClearScrollback("claude-le-foo"); err != nil {
		t.Fatalf("ClearScrollback: %v", err)
	}
	if !execContainsCmd(ops.calls, []string{"tmux", "clear-history", "-t", tmuxSession}) {
		t.Errorf("missing tmux clear-history call; calls=%v", ops.calls)
	}
}

// --- ListRunning ---

func TestListRunningFiltersByPrefixAndRunningSummary(t *testing.T) {
	p, ops := newFakeProvider(t)
	// Three gc jobs: one running matches prefix, one running doesn't match,
	// one matches prefix but no running alloc.
	seedRunningAlloc(t, ops, "claude-le-foo")
	seedRunningAlloc(t, ops, "claude-le-bar")
	seedRunningAlloc(t, ops, "controller")
	// Mark claude-le-bar as not running.
	ops.mu.Lock()
	for _, a := range ops.allocs {
		if a.JobID == SanitizeJobID("claude-le-bar") {
			a.ClientStatus = api.AllocClientStatusComplete
		}
	}
	// Add a non-gc job to verify discrimination.
	id := "other-job"
	ops.jobs[id] = &api.Job{
		ID:   stringPtr(id),
		Name: stringPtr("other-job"),
		Meta: map[string]string{"unrelated": "true"},
	}
	ops.allocs["other-alloc"] = &api.Allocation{
		ID:           "other-alloc",
		JobID:        id,
		TaskGroup:    taskGroupName,
		ClientStatus: api.AllocClientStatusRunning,
	}
	ops.mu.Unlock()

	names, err := p.ListRunning("claude-le-")
	if err != nil {
		t.Fatalf("ListRunning: %v", err)
	}
	sortNames(names)
	want := []string{"claude-le-foo"}
	if !sliceEqual(names, want) {
		t.Errorf("ListRunning = %v, want %v", names, want)
	}
}

func TestListRunningEmptyPrefixReturnsAllRunningGcSessions(t *testing.T) {
	p, ops := newFakeProvider(t)
	seedRunningAlloc(t, ops, "alpha")
	seedRunningAlloc(t, ops, "beta")

	names, err := p.ListRunning("")
	if err != nil {
		t.Fatalf("ListRunning: %v", err)
	}
	sortNames(names)
	want := []string{"alpha", "beta"}
	if !sliceEqual(names, want) {
		t.Errorf("ListRunning empty prefix = %v, want %v", names, want)
	}
}

func TestListRunningSurfacesListJobsError(t *testing.T) {
	p, ops := newFakeProvider(t)
	ops.listJobsErr = errors.New("nomad down")
	if _, err := p.ListRunning(""); err == nil {
		t.Error("ListRunning succeeded despite listJobs error")
	}
}

// --- CopyTo ---

func TestCopyToTarsSingleFileIntoAgentTask(t *testing.T) {
	p, ops := newFakeProvider(t)
	seedRunningAlloc(t, ops, "claude-le-foo")

	dir := t.TempDir()
	src := path.Join(dir, "hello.txt")
	if err := writeFile(src, "hi\n"); err != nil {
		t.Fatal(err)
	}

	captured := captureTarToFakeFs(ops)
	if err := p.CopyTo("claude-le-foo", src, "subdir/hello.txt"); err != nil {
		t.Fatalf("CopyTo: %v", err)
	}
	if got := captured.files["/workspace/subdir/hello.txt"]; got != "hi\n" {
		t.Errorf("staged file content = %q, want %q", got, "hi\n")
	}
	// Verify all tar-related execs targeted the agent task.
	for _, task := range captured.tasksSeen {
		if task != taskNameAgent {
			t.Errorf("CopyTo exec routed to task %q, want %q", task, taskNameAgent)
		}
	}
}

func TestCopyToBestEffortForAbsentSession(t *testing.T) {
	p, _ := newFakeProvider(t)
	if err := p.CopyTo("does-not-exist", "/tmp/whatever", ""); err != nil {
		t.Errorf("CopyTo absent session returned %v, want nil", err)
	}
}

// --- Start ---

func TestStartRequiresImage(t *testing.T) {
	p, _ := newFakeProvider(t)
	p.image = ""
	err := p.Start(context.Background(), "claude-le-foo", runtime.Config{})
	if err == nil {
		t.Fatal("Start with empty image succeeded")
	}
	if !strings.Contains(err.Error(), "image is required") {
		t.Errorf("Start error = %v, want 'image is required'", err)
	}
}

func TestNewProviderRequiresNomadAddr(t *testing.T) {
	t.Setenv("NOMAD_ADDR", "")
	if _, err := NewProvider("", ""); err == nil {
		t.Fatal("NewProvider with empty NOMAD_ADDR succeeded")
	} else if !strings.Contains(err.Error(), "NOMAD_ADDR") {
		t.Errorf("NewProvider error = %v, want NOMAD_ADDR mention", err)
	}
}

func TestNewProviderDefaults(t *testing.T) {
	clearNomadEnv(t)
	t.Setenv("NOMAD_ADDR", "http://nomad.example.test:4646")

	p, err := NewProvider("", "")
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}

	if p.namespace != "default" {
		t.Errorf("namespace = %q, want default", p.namespace)
	}
	if p.region != "global" {
		t.Errorf("region = %q, want global", p.region)
	}
	if len(p.datacenters) != 1 || p.datacenters[0] != "*" {
		t.Errorf("datacenters = %v, want [*]", p.datacenters)
	}
	if p.jobPriority != 50 {
		t.Errorf("jobPriority = %d, want 50", p.jobPriority)
	}
	if p.cpuMHz != 500 {
		t.Errorf("cpuMHz = %d, want 500", p.cpuMHz)
	}
	if p.memoryMB != 1024 {
		t.Errorf("memoryMB = %d, want 1024", p.memoryMB)
	}
	if p.diskMB != 1024 {
		t.Errorf("diskMB = %d, want 1024", p.diskMB)
	}
	if p.killTimeout != 15*time.Second {
		t.Errorf("killTimeout = %s, want 15s", p.killTimeout)
	}
	if p.managedDoltHost != allocManagedDoltHost {
		t.Errorf("managedDoltHost = %q, want %q", p.managedDoltHost, allocManagedDoltHost)
	}
	if p.managedDoltPort != allocManagedDoltPort {
		t.Errorf("managedDoltPort = %q, want %q", p.managedDoltPort, allocManagedDoltPort)
	}
	if p.prebaked {
		t.Error("prebaked = true, want false")
	}
	if p.image != "" {
		t.Errorf("image = %q, want empty (validated only at Start time)", p.image)
	}
	if p.serviceName != "" {
		t.Errorf("serviceName = %q, want empty", p.serviceName)
	}
}

func TestNewProviderEnvOverrides(t *testing.T) {
	clearNomadEnv(t)
	t.Setenv("NOMAD_ADDR", "http://nomad.example.test:4646")
	t.Setenv("NOMAD_NAMESPACE", "client-ns")  // client default; overridden by GC_NOMAD_NAMESPACE
	t.Setenv("NOMAD_REGION", "client-region") // overridden by GC_NOMAD_REGION
	t.Setenv("GC_NOMAD_NAMESPACE", "gc-jobs")
	t.Setenv("GC_NOMAD_REGION", "us-east")
	t.Setenv("GC_NOMAD_DATACENTERS", "dc1, dc2 ,dc3")
	t.Setenv("GC_NOMAD_IMAGE", "gc-agent:v9")
	t.Setenv("GC_NOMAD_PRIORITY", "75")
	t.Setenv("GC_NOMAD_CPU_MHZ", "2000")
	t.Setenv("GC_NOMAD_MEMORY_MB", "4096")
	t.Setenv("GC_NOMAD_DISK_MB", "8192")
	t.Setenv("GC_NOMAD_PREBAKED", "true")
	t.Setenv("GC_NOMAD_KILL_TIMEOUT", "45s")
	t.Setenv("GC_NOMAD_DOLT_HOST", "dolt-prod.consul")
	t.Setenv("GC_NOMAD_DOLT_PORT", "3308")
	t.Setenv("GC_NOMAD_SERVICE_NAME", "gc-agent")
	t.Setenv("GC_NOMAD_SERVICE_TAGS", "env=prod, team=platform")

	p, err := NewProvider("", "")
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}

	if p.namespace != "gc-jobs" {
		t.Errorf("namespace = %q, want gc-jobs", p.namespace)
	}
	if p.region != "us-east" {
		t.Errorf("region = %q, want us-east", p.region)
	}
	wantDCs := []string{"dc1", "dc2", "dc3"}
	if len(p.datacenters) != len(wantDCs) {
		t.Errorf("datacenters = %v, want %v", p.datacenters, wantDCs)
	} else {
		for i, dc := range wantDCs {
			if p.datacenters[i] != dc {
				t.Errorf("datacenters[%d] = %q, want %q", i, p.datacenters[i], dc)
			}
		}
	}
	if p.image != "gc-agent:v9" {
		t.Errorf("image = %q, want gc-agent:v9", p.image)
	}
	if p.jobPriority != 75 {
		t.Errorf("jobPriority = %d, want 75", p.jobPriority)
	}
	if p.cpuMHz != 2000 {
		t.Errorf("cpuMHz = %d, want 2000", p.cpuMHz)
	}
	if p.memoryMB != 4096 {
		t.Errorf("memoryMB = %d, want 4096", p.memoryMB)
	}
	if p.diskMB != 8192 {
		t.Errorf("diskMB = %d, want 8192", p.diskMB)
	}
	if !p.prebaked {
		t.Error("prebaked = false, want true")
	}
	if p.killTimeout != 45*time.Second {
		t.Errorf("killTimeout = %s, want 45s", p.killTimeout)
	}
	if p.managedDoltHost != "dolt-prod.consul" {
		t.Errorf("managedDoltHost = %q, want dolt-prod.consul", p.managedDoltHost)
	}
	if p.managedDoltPort != "3308" {
		t.Errorf("managedDoltPort = %q, want 3308", p.managedDoltPort)
	}
	if p.serviceName != "gc-agent" {
		t.Errorf("serviceName = %q, want gc-agent", p.serviceName)
	}
	wantTags := []string{"env=prod", "team=platform"}
	if len(p.serviceTags) != len(wantTags) {
		t.Errorf("serviceTags = %v, want %v", p.serviceTags, wantTags)
	} else {
		for i, tag := range wantTags {
			if p.serviceTags[i] != tag {
				t.Errorf("serviceTags[%d] = %q, want %q", i, p.serviceTags[i], tag)
			}
		}
	}
}

func TestNewProviderFallsBackToNomadNamespaceWhenGcUnset(t *testing.T) {
	clearNomadEnv(t)
	t.Setenv("NOMAD_ADDR", "http://nomad.example.test:4646")
	t.Setenv("NOMAD_NAMESPACE", "client-ns")
	t.Setenv("NOMAD_REGION", "client-region")

	p, err := NewProvider("", "")
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	if p.namespace != "client-ns" {
		t.Errorf("namespace = %q, want client-ns (fallback to NOMAD_NAMESPACE)", p.namespace)
	}
	if p.region != "client-region" {
		t.Errorf("region = %q, want client-region (fallback to NOMAD_REGION)", p.region)
	}
}

func TestNewProviderInvalidIntRejected(t *testing.T) {
	clearNomadEnv(t)
	t.Setenv("NOMAD_ADDR", "http://nomad.example.test:4646")
	t.Setenv("GC_NOMAD_CPU_MHZ", "not-a-number")

	if _, err := NewProvider("", ""); err == nil {
		t.Fatal("NewProvider succeeded with invalid GC_NOMAD_CPU_MHZ")
	} else if !strings.Contains(err.Error(), "GC_NOMAD_CPU_MHZ") {
		t.Errorf("error = %v, want GC_NOMAD_CPU_MHZ mention", err)
	}
}

func TestNewProviderInvalidDurationRejected(t *testing.T) {
	clearNomadEnv(t)
	t.Setenv("NOMAD_ADDR", "http://nomad.example.test:4646")
	t.Setenv("GC_NOMAD_KILL_TIMEOUT", "forever")

	if _, err := NewProvider("", ""); err == nil {
		t.Fatal("NewProvider succeeded with invalid GC_NOMAD_KILL_TIMEOUT")
	} else if !strings.Contains(err.Error(), "GC_NOMAD_KILL_TIMEOUT") {
		t.Errorf("error = %v, want GC_NOMAD_KILL_TIMEOUT mention", err)
	}
}

func TestNewProviderRejectsPartialDoltAlias(t *testing.T) {
	clearNomadEnv(t)
	t.Setenv("NOMAD_ADDR", "http://nomad.example.test:4646")
	t.Setenv("GC_NOMAD_DOLT_HOST", "dolt-prod.consul")
	// GC_NOMAD_DOLT_PORT intentionally unset.

	if _, err := NewProvider("", ""); err == nil {
		t.Fatal("NewProvider succeeded with only GC_NOMAD_DOLT_HOST set")
	} else if !strings.Contains(err.Error(), "GC_NOMAD_DOLT_HOST") || !strings.Contains(err.Error(), "GC_NOMAD_DOLT_PORT") {
		t.Errorf("error = %v, want mention of both host+port", err)
	}
}

// TestNewProviderDoltServiceMode covers the Nomad-native service discovery
// path: GC_NOMAD_DOLT_SERVICE alone selects template-rendered host/port and
// leaves the static managed fields empty so the controller skips static
// projection at buildJob time.
func TestNewProviderDoltServiceMode(t *testing.T) {
	clearNomadEnv(t)
	t.Setenv("NOMAD_ADDR", "http://nomad.example.test:4646")
	t.Setenv("GC_NOMAD_DOLT_SERVICE", "dolt")

	p, err := NewProvider("", "")
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	if p.doltServiceName != "dolt" {
		t.Errorf("doltServiceName = %q, want dolt", p.doltServiceName)
	}
	if p.managedDoltHost != "" {
		t.Errorf("managedDoltHost = %q, want empty (service mode defers to template)", p.managedDoltHost)
	}
	if p.managedDoltPort != "" {
		t.Errorf("managedDoltPort = %q, want empty (service mode defers to template)", p.managedDoltPort)
	}
}

// TestNewProviderStaticModeRejectsServiceCombo covers the fail-fast
// mutual-exclusion check: setting GC_NOMAD_DOLT_SERVICE alongside either
// GC_NOMAD_DOLT_HOST or GC_NOMAD_DOLT_PORT is rejected at NewProvider.
func TestNewProviderStaticModeRejectsServiceCombo(t *testing.T) {
	cases := []struct {
		name  string
		host  string
		port  string
		match string
	}{
		{name: "service+host", host: "dolt-prod.consul", port: "", match: "GC_NOMAD_DOLT_HOST"},
		{name: "service+port", host: "", port: "3307", match: "GC_NOMAD_DOLT_PORT"},
		{name: "service+host+port", host: "dolt-prod.consul", port: "3307", match: "GC_NOMAD_DOLT_SERVICE"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clearNomadEnv(t)
			t.Setenv("NOMAD_ADDR", "http://nomad.example.test:4646")
			t.Setenv("GC_NOMAD_DOLT_SERVICE", "dolt")
			if tc.host != "" {
				t.Setenv("GC_NOMAD_DOLT_HOST", tc.host)
			}
			if tc.port != "" {
				t.Setenv("GC_NOMAD_DOLT_PORT", tc.port)
			}

			_, err := NewProvider("", "")
			if err == nil {
				t.Fatalf("NewProvider succeeded with GC_NOMAD_DOLT_SERVICE plus host=%q port=%q", tc.host, tc.port)
			}
			if !strings.Contains(err.Error(), tc.match) {
				t.Errorf("error = %v, want mention of %s", err, tc.match)
			}
		})
	}
}

// clearNomadEnv unsets every NOMAD_* and GC_NOMAD_* var so each test starts
// from a known baseline. t.Setenv handles restoration on test completion.
func clearNomadEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		"NOMAD_ADDR", "NOMAD_TOKEN", "NOMAD_NAMESPACE", "NOMAD_REGION",
		"GC_NOMAD_NAMESPACE", "GC_NOMAD_REGION", "GC_NOMAD_DATACENTERS",
		"GC_NOMAD_IMAGE", "GC_NOMAD_PRIORITY", "GC_NOMAD_CPU_MHZ",
		"GC_NOMAD_MEMORY_MB", "GC_NOMAD_DISK_MB", "GC_NOMAD_PREBAKED",
		"GC_NOMAD_KILL_TIMEOUT", "GC_NOMAD_DOLT_HOST", "GC_NOMAD_DOLT_PORT",
		"GC_NOMAD_DOLT_SERVICE",
		"GC_NOMAD_SERVICE_NAME", "GC_NOMAD_SERVICE_TAGS",
		"GC_NOMAD_CLAUDE_CREDENTIALS_VAR",
		"GC_NOMAD_CLAUDE_PASS_CLI_PAT_VAR",
	} {
		t.Setenv(k, "")
	}
}

// TestNewProviderClaudeCredentialsVar covers the env-driven attachment of
// the claude credentials template: when GC_NOMAD_CLAUDE_CREDENTIALS_VAR is
// set, NewProvider must populate claudeCredentialsVar and append the
// template to secretTemplates so buildJob projects it into the alloc.
func TestNewProviderClaudeCredentialsVar(t *testing.T) {
	clearNomadEnv(t)
	t.Setenv("NOMAD_ADDR", "http://nomad.example.test:4646")
	t.Setenv("GC_NOMAD_CLAUDE_CREDENTIALS_VAR", "nomad/jobs/agents/claude")

	p, err := NewProvider("", "")
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	if p.claudeCredentialsVar != "nomad/jobs/agents/claude" {
		t.Errorf("claudeCredentialsVar = %q, want nomad/jobs/agents/claude", p.claudeCredentialsVar)
	}
	if len(p.secretTemplates) != 1 {
		t.Fatalf("len(secretTemplates) = %d, want 1", len(p.secretTemplates))
	}
	tmpl := p.secretTemplates[0]
	if tmpl.DestPath == nil || *tmpl.DestPath != "secrets/claude/.credentials.json" {
		t.Errorf("DestPath = %v, want secrets/claude/.credentials.json", tmpl.DestPath)
	}
}

func TestNewProviderClaudeCredentialsVarUnsetSkipsTemplate(t *testing.T) {
	clearNomadEnv(t)
	t.Setenv("NOMAD_ADDR", "http://nomad.example.test:4646")

	p, err := NewProvider("", "")
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	if p.claudeCredentialsVar != "" {
		t.Errorf("claudeCredentialsVar = %q, want empty", p.claudeCredentialsVar)
	}
	if len(p.secretTemplates) != 0 {
		t.Errorf("len(secretTemplates) = %d, want 0 (no claude var → no template)", len(p.secretTemplates))
	}
}

// TestNewProviderClaudeCredentialModes covers the three credential-projection
// modes:
//   - direct-creds-set: GC_NOMAD_CLAUDE_CREDENTIALS_VAR alone → attaches the
//     credentials_json template, leaves PAT mode off.
//   - pat-set: GC_NOMAD_CLAUDE_PASS_CLI_PAT_VAR alone → attaches the PAT
//     env-template and records the var for later static-env projection.
//   - both-set: setting both env vars at NewProvider time is rejected up
//     front, before any provider state is constructed.
func TestNewProviderClaudeCredentialModes(t *testing.T) {
	t.Run("direct-creds-set", func(t *testing.T) {
		clearNomadEnv(t)
		t.Setenv("NOMAD_ADDR", "http://nomad.example.test:4646")
		t.Setenv("GC_NOMAD_CLAUDE_CREDENTIALS_VAR", "nomad/jobs/agents/claude")

		p, err := NewProvider("", "")
		if err != nil {
			t.Fatalf("NewProvider: %v", err)
		}
		if p.claudeCredentialsVar != "nomad/jobs/agents/claude" {
			t.Errorf("claudeCredentialsVar = %q, want nomad/jobs/agents/claude", p.claudeCredentialsVar)
		}
		if p.claudePassCliPATVar != "" {
			t.Errorf("claudePassCliPATVar = %q, want empty", p.claudePassCliPATVar)
		}
		if len(p.secretTemplates) != 1 {
			t.Fatalf("len(secretTemplates) = %d, want 1", len(p.secretTemplates))
		}
		tmpl := p.secretTemplates[0]
		if tmpl.DestPath == nil || *tmpl.DestPath != "secrets/claude/.credentials.json" {
			t.Errorf("DestPath = %v, want secrets/claude/.credentials.json", tmpl.DestPath)
		}
	})

	t.Run("pat-set", func(t *testing.T) {
		clearNomadEnv(t)
		t.Setenv("NOMAD_ADDR", "http://nomad.example.test:4646")
		t.Setenv("GC_NOMAD_CLAUDE_PASS_CLI_PAT_VAR", "nomad/jobs/agents/proton-pass")

		p, err := NewProvider("", "")
		if err != nil {
			t.Fatalf("NewProvider: %v", err)
		}
		if p.claudePassCliPATVar != "nomad/jobs/agents/proton-pass" {
			t.Errorf("claudePassCliPATVar = %q, want nomad/jobs/agents/proton-pass", p.claudePassCliPATVar)
		}
		if p.claudeCredentialsVar != "" {
			t.Errorf("claudeCredentialsVar = %q, want empty", p.claudeCredentialsVar)
		}
		if len(p.secretTemplates) != 1 {
			t.Fatalf("len(secretTemplates) = %d, want 1", len(p.secretTemplates))
		}
		tmpl := p.secretTemplates[0]
		if tmpl.DestPath == nil || *tmpl.DestPath != "secrets/proton-pass-pat.env" {
			t.Errorf("DestPath = %v, want secrets/proton-pass-pat.env", tmpl.DestPath)
		}
		if tmpl.Envvars == nil || !*tmpl.Envvars {
			t.Errorf("Envvars = %v, want true (PAT rendered as env)", tmpl.Envvars)
		}
		if tmpl.EmbeddedTmpl == nil {
			t.Fatal("EmbeddedTmpl is nil")
		}
		body := *tmpl.EmbeddedTmpl
		if !strings.Contains(body, `nomadVar "nomad/jobs/agents/proton-pass"`) {
			t.Errorf("template body missing nomadVar lookup; got: %s", body)
		}
		if !strings.Contains(body, "PROTON_PASS_PERSONAL_ACCESS_TOKEN=") {
			t.Errorf("template body missing PROTON_PASS_PERSONAL_ACCESS_TOKEN= prefix; got: %s", body)
		}
		if !strings.Contains(body, ".pat") {
			t.Errorf("template body missing .pat item access; got: %s", body)
		}
	})

	t.Run("both-set", func(t *testing.T) {
		clearNomadEnv(t)
		t.Setenv("NOMAD_ADDR", "http://nomad.example.test:4646")
		t.Setenv("GC_NOMAD_CLAUDE_CREDENTIALS_VAR", "nomad/jobs/agents/claude")
		t.Setenv("GC_NOMAD_CLAUDE_PASS_CLI_PAT_VAR", "nomad/jobs/agents/proton-pass")

		_, err := NewProvider("", "")
		if err == nil {
			t.Fatal("NewProvider succeeded with both credential vars set")
		}
		if !strings.Contains(err.Error(), "GC_NOMAD_CLAUDE_CREDENTIALS_VAR") ||
			!strings.Contains(err.Error(), "GC_NOMAD_CLAUDE_PASS_CLI_PAT_VAR") {
			t.Errorf("error = %v, want mention of both env vars", err)
		}
	})
}

func TestStartReturnsSessionExistsForLiveTmux(t *testing.T) {
	p, ops := newFakeProvider(t)
	seedRunningAlloc(t, ops, "claude-le-foo")
	// Default execFunc returns success — has-session passes.
	err := p.Start(context.Background(), "claude-le-foo", runtime.Config{})
	if err == nil {
		t.Fatal("Start succeeded with existing live session")
	}
	if !errors.Is(err, runtime.ErrSessionExists) {
		t.Errorf("Start error = %v, want ErrSessionExists", err)
	}
}

func TestStartReturnsInitializingDuringGracePeriod(t *testing.T) {
	p, ops := newFakeProvider(t)
	allocID := seedRunningAlloc(t, ops, "claude-le-foo")
	// Fresh alloc (CreateTime set by seedRunningAlloc to now) + dead tmux
	// → still within grace period.
	ops.execFunc = scriptExec(execRule{
		match: cmdHasPrefix("tmux", "has-session"),
		exit:  1,
		err:   errors.New("no server"),
	})

	err := p.Start(context.Background(), "claude-le-foo", runtime.Config{})
	if err == nil {
		t.Fatal("Start succeeded during initialization window")
	}
	if !errors.Is(err, runtime.ErrSessionInitializing) {
		t.Errorf("Start error = %v, want ErrSessionInitializing", err)
	}
	_ = allocID
}

func TestStartPurgesStaleJobBeforeRegistering(t *testing.T) {
	p, ops := newFakeProvider(t)
	allocID := seedRunningAlloc(t, ops, "claude-le-foo")
	// Backdate the alloc past the grace period and kill tmux so Start treats
	// the existing job as stale.
	ops.mu.Lock()
	ops.allocs[allocID].CreateTime = time.Now().Add(-30 * time.Minute).UnixNano()
	ops.mu.Unlock()

	// Track exec sequence: first has-session returns error (stale), then
	// during Start's wait-for-tmux phase it succeeds.
	var tmuxAttempt atomic.Int32
	ops.execFunc = func(_, task string, cmd []string, _ io.Reader, _, _ io.Writer) (int, error) {
		if len(cmd) >= 3 && cmd[0] == "tmux" && cmd[1] == "has-session" {
			n := tmuxAttempt.Add(1)
			if n == 1 {
				return 1, errors.New("no server")
			}
			return 0, nil
		}
		_ = task
		return 0, nil
	}

	// Drive Start: registerJob → fakes add the job; after registering, the
	// existing alloc still exists. Start uses waitForAllocPlaced which
	// returns whichever alloc is present. Then waitForMainTaskRunning sees
	// TaskStates["agent"].State == "running" and returns immediately.
	jobID := SanitizeJobID("claude-le-foo")
	if err := p.Start(context.Background(), "claude-le-foo", runtime.Config{}); err != nil {
		t.Fatalf("Start after stale purge: %v", err)
	}

	// Verify stopJob(jobID, purge=true) was called before the second
	// registerJob in Start.
	purgeIdx, registerIdx := -1, -1
	for i, c := range ops.calls {
		if c.method == "stopJob" && c.jobID == jobID && c.purge {
			purgeIdx = i
		}
		if c.method == "registerJob" && c.jobID == jobID && registerIdx < 0 {
			registerIdx = i
		}
	}
	if purgeIdx < 0 || registerIdx < 0 {
		t.Fatalf("missing purge or register call: purge=%d register=%d calls=%v", purgeIdx, registerIdx, ops.methodCalls())
	}
	if purgeIdx > registerIdx {
		t.Errorf("purge happened after register (purge=%d register=%d)", purgeIdx, registerIdx)
	}
}

func TestStartFreshJobRegistersAndWaitsForTmux(t *testing.T) {
	p, ops := newFakeProvider(t)
	jobID := SanitizeJobID("fresh")

	// Seed environment so buildAllocEnv succeeds without GC_DOLT mismatch.
	cfg := runtime.Config{
		Env: map[string]string{
			"GC_CITY":         "/host/city",
			"GC_BEADS_PREFIX": "le",
		},
	}
	// On registerJob, materialize a running alloc so waitForAllocPlaced sees it.
	allocID := "alloc-fresh"
	hookRegister := func() {
		ops.mu.Lock()
		ops.allocs[allocID] = &api.Allocation{
			ID:           allocID,
			JobID:        jobID,
			TaskGroup:    taskGroupName,
			ClientStatus: api.AllocClientStatusRunning,
			CreateTime:   time.Now().UnixNano(),
			TaskStates: map[string]*api.TaskState{
				taskNameAgent: {State: "running"},
			},
		}
		ops.mu.Unlock()
	}
	// Wrap the default register with a side effect.
	originalAllocs := len(ops.allocs)
	_ = originalAllocs
	ops.execFunc = func(_, _ string, cmd []string, _ io.Reader, _, _ io.Writer) (int, error) {
		// pretend tmux is already up.
		_ = cmd
		return 0, nil
	}

	// Run Start in a goroutine and trigger the alloc registration after a
	// short delay so waitForAllocPlaced doesn't fail.
	done := make(chan error, 1)
	go func() {
		done <- p.Start(context.Background(), "fresh", cfg)
	}()
	time.Sleep(50 * time.Millisecond)
	hookRegister()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Start did not complete in 10s")
	}

	if !methodCallSeen(ops, "registerJob") {
		t.Errorf("registerJob not called")
	}
}

func TestStartCleansUpOnAllocPlacementTimeout(t *testing.T) {
	p, ops := newFakeProvider(t)
	jobID := SanitizeJobID("never")
	// Use a short ctx so waitForAllocPlaced returns quickly via ctx
	// cancellation instead of the 120s wall-clock timeout.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	err := p.Start(ctx, "never", runtime.Config{})
	if err == nil {
		t.Fatal("Start succeeded with no placed alloc")
	}
	// Verify cleanup purge happened.
	var purged bool
	for _, c := range ops.calls {
		if c.method == "stopJob" && c.jobID == jobID && c.purge {
			purged = true
		}
	}
	if !purged {
		t.Errorf("stopJob purge not called after placement timeout; calls=%v", ops.methodCalls())
	}
}

// --- findRunningAlloc helpers ---

func TestFindRunningAllocFiltersByJobIDAndStatus(t *testing.T) {
	p, ops := newFakeProvider(t)
	seedRunningAlloc(t, ops, "claude-le-foo")
	alloc, err := p.findRunningAlloc(context.Background(), "claude-le-foo")
	if err != nil {
		t.Fatalf("findRunningAlloc: %v", err)
	}
	if alloc == nil {
		t.Fatal("findRunningAlloc returned nil")
	}
	if alloc.JobID != SanitizeJobID("claude-le-foo") {
		t.Errorf("returned alloc JobID = %q, want %q", alloc.JobID, SanitizeJobID("claude-le-foo"))
	}
}

func TestFindRunningAllocErrorWhenNoneAvailable(t *testing.T) {
	p, _ := newFakeProvider(t)
	if _, err := p.findRunningAlloc(context.Background(), "no-such-session"); err == nil {
		t.Error("findRunningAlloc returned no error for absent session")
	}
}

func TestAllocFilterByJobIDQuotesValue(t *testing.T) {
	got := allocFilterByJobID("claude-le-foo")
	want := `JobID == "claude-le-foo"`
	if got != want {
		t.Errorf("allocFilterByJobID = %q, want %q", got, want)
	}
}

// --- helpers used by the tests above ---

func execContainsCmd(calls []fakeNomadCall, want []string) bool {
	for _, c := range calls {
		if c.method != "execInAlloc" {
			continue
		}
		if len(c.cmd) != len(want) {
			continue
		}
		match := true
		for i := range c.cmd {
			if c.cmd[i] != want[i] {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

func methodCallSeen(ops *fakeNomadOps, method string) bool {
	for _, c := range ops.calls {
		if c.method == method {
			return true
		}
	}
	return false
}

func writeFile(path, content string) error {
	return os.WriteFile(path, []byte(content), 0o644)
}

func sortNames(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

func sliceEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// capturedTarFs records tar extractions performed against the fake's
// execInAlloc. Lets CopyTo / Start tests assert what would have been written
// inside the alloc.
type capturedTarFs struct {
	files     map[string]string
	tasksSeen []string
}

func captureTarToFakeFs(ops *fakeNomadOps) *capturedTarFs {
	captured := &capturedTarFs{files: make(map[string]string)}
	prev := ops.execFunc
	ops.execFunc = func(allocID, task string, cmd []string, stdin io.Reader, stdout, stderr io.Writer) (int, error) {
		captured.tasksSeen = append(captured.tasksSeen, task)
		// Default: respond as the prior func would (or success).
		if len(cmd) == 5 && cmd[0] == "tar" && cmd[1] == "xf" && cmd[2] == "-" && cmd[3] == "-C" && stdin != nil {
			// Extract tar payload into the fake fs.
			if err := extractTarToMap(stdin, cmd[4], captured.files); err != nil {
				return 1, err
			}
			return 0, nil
		}
		if prev != nil {
			return prev(allocID, task, cmd, stdin, stdout, stderr)
		}
		return 0, nil
	}
	return captured
}

// extractTarToMap reads a tar stream and stores entries under dstPrefix.
func extractTarToMap(r io.Reader, dstPrefix string, files map[string]string) error {
	tr := tar.NewReader(r)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if hdr.FileInfo().IsDir() {
			continue
		}
		var buf bytes.Buffer
		if _, err := io.Copy(&buf, tr); err != nil {
			return err
		}
		files[path.Join(dstPrefix, hdr.Name)] = buf.String()
	}
}
