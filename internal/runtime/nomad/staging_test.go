package nomad

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/runtime"
	"github.com/hashicorp/nomad/api"
)

func TestTarDirStripsOwnership(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "sub", "file.txt"), []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	if err := tarDir(dir, &buf); err != nil {
		t.Fatal(err)
	}

	tr := tar.NewReader(&buf)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if hdr.Uid != 0 || hdr.Gid != 0 {
			t.Errorf("entry %q: want UID/GID 0/0, got %d/%d", hdr.Name, hdr.Uid, hdr.Gid)
		}
		if hdr.Uname != "" || hdr.Gname != "" {
			t.Errorf("entry %q: want empty Uname/Gname, got %q/%q", hdr.Name, hdr.Uname, hdr.Gname)
		}
	}
}

func tarEntryNames(t *testing.T, buf *bytes.Buffer) map[string]bool {
	t.Helper()
	names := map[string]bool{}
	tr := tar.NewReader(buf)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		names[hdr.Name] = true
	}
	return names
}

func TestAllocCitySkip(t *testing.T) {
	// Heavy controller-only trees the alloc reaches remotely or regenerates.
	skipped := []string{
		".gc", ".gc/runtime", ".gc/runtime/events.jsonl",
		".beads/dolt", ".beads/dolt/hq", ".beads/dolt/hq/data.bin",
		".beads/backup", ".beads/backup/2026.tar",
		".beads/interactions.jsonl",
	}
	// Lightweight config the alloc genuinely needs — including names that share
	// a prefix with skipped paths but are not the same segment.
	kept := []string{
		"city.toml", "pack.toml", ".mcp.json",
		".beads", ".beads/metadata.json", ".beads/config.yaml",
		".git", ".git/config",
		"agents/scribe/agent.toml", "voice/app.kt",
		".gconfig", ".beads/doltignore",
	}
	for _, rel := range skipped {
		if !allocCitySkip(rel, false) {
			t.Errorf("allocCitySkip(%q) = false, want true (should be excluded)", rel)
		}
	}
	for _, rel := range kept {
		if allocCitySkip(rel, false) {
			t.Errorf("allocCitySkip(%q) = true, want false (should be copied)", rel)
		}
	}
}

func TestTarDirFilteredExcludesHeavyCityTrees(t *testing.T) {
	dir := t.TempDir()
	write := func(rel, content string) {
		t.Helper()
		p := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	// Heavy trees the alloc never reads.
	write(".gc/runtime/events.jsonl", "x")
	write(".beads/dolt/hq/data.bin", "x")
	write(".beads/backup/2026.tar", "x")
	write(".beads/interactions.jsonl", "x")
	// Lightweight config the alloc needs.
	write("city.toml", "x")
	write(".beads/metadata.json", "x")
	write(".beads/config.yaml", "x")
	write(".git/config", "x")

	var buf bytes.Buffer
	if err := tarDirFiltered(dir, &buf, allocCitySkip); err != nil {
		t.Fatal(err)
	}
	names := tarEntryNames(t, &buf)

	for _, want := range []string{"city.toml", ".beads/metadata.json", ".beads/config.yaml", ".git/config"} {
		if !names[want] {
			t.Errorf("archive missing %q (should be copied)", want)
		}
	}
	for _, bad := range []string{
		".gc", ".gc/runtime/events.jsonl",
		".beads/dolt", ".beads/dolt/hq/data.bin",
		".beads/backup", ".beads/backup/2026.tar",
		".beads/interactions.jsonl",
	} {
		if names[bad] {
			t.Errorf("archive contains %q (should be excluded)", bad)
		}
	}
}

func TestTarFileStripsOwnership(t *testing.T) {
	f := filepath.Join(t.TempDir(), "test.txt")
	if err := os.WriteFile(f, []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}

	info, err := os.Stat(f)
	if err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	if err := tarFile(f, info, "test.txt", &buf); err != nil {
		t.Fatal(err)
	}

	tr := tar.NewReader(&buf)
	hdr, err := tr.Next()
	if err != nil {
		t.Fatal(err)
	}
	if hdr.Uid != 0 || hdr.Gid != 0 {
		t.Errorf("want UID/GID 0/0, got %d/%d", hdr.Uid, hdr.Gid)
	}
	if hdr.Uname != "" || hdr.Gname != "" {
		t.Errorf("want empty Uname/Gname, got %q/%q", hdr.Uname, hdr.Gname)
	}
}

func TestStageFilesStagesKiroPackOverlayAtWorkspaceRoot(t *testing.T) {
	workDir := t.TempDir()
	projectInstructions := filepath.Join(workDir, "AGENTS.md")
	if err := os.WriteFile(projectInstructions, []byte("project instructions"), 0o600); err != nil {
		t.Fatalf("WriteFile(%q): %v", projectInstructions, err)
	}

	packOverlay := t.TempDir()
	agentConfig := filepath.Join(packOverlay, "per-provider", "kiro", ".kiro", "agents", "gascity.json")
	if err := os.MkdirAll(filepath.Dir(agentConfig), 0o755); err != nil {
		t.Fatalf("MkdirAll(%q): %v", filepath.Dir(agentConfig), err)
	}
	if err := os.WriteFile(agentConfig, []byte(`{"name":"gascity"}`), 0o644); err != nil {
		t.Fatalf("WriteFile(%q): %v", agentConfig, err)
	}
	fallbackInstructions := filepath.Join(packOverlay, "per-provider", "kiro", "AGENTS.md")
	if err := os.WriteFile(fallbackInstructions, []byte("fallback instructions"), 0o644); err != nil {
		t.Fatalf("WriteFile(%q): %v", fallbackInstructions, err)
	}

	ops := newCapturingStageOps()
	alloc := stageAlloc()
	err := stageFiles(context.Background(), ops, alloc, runtime.Config{
		WorkDir:         workDir,
		ProviderName:    "kiro",
		PackOverlayDirs: []string{packOverlay},
	}, "", io.Discard)
	if err != nil {
		t.Fatalf("stageFiles: %v", err)
	}

	if got := ops.files["/workspace/.kiro/agents/gascity.json"]; got != `{"name":"gascity"}` {
		t.Fatalf("staged Kiro agent config = %q, want root gascity config", got)
	}
	if _, ok := ops.files["/workspace/per-provider/kiro/.kiro/agents/gascity.json"]; ok {
		t.Fatal("Kiro provider overlay should be flattened, not staged under per-provider/kiro")
	}
	if got := ops.files["/workspace/AGENTS.md"]; got != "project instructions" {
		t.Fatalf("staged AGENTS.md = %q, want project instructions preserved", got)
	}
}

func TestStageFilesStagesKiroPackOverlayAtAllocWorkDirForRigWorkDir(t *testing.T) {
	cityRoot := t.TempDir()
	workDir := filepath.Join(cityRoot, "rigs", "team")
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		t.Fatalf("MkdirAll(%q): %v", workDir, err)
	}
	rigInstructions := filepath.Join(workDir, "AGENTS.md")
	if err := os.WriteFile(rigInstructions, []byte("rig instructions"), 0o600); err != nil {
		t.Fatalf("WriteFile(%q): %v", rigInstructions, err)
	}
	rigFile := filepath.Join(workDir, "task.txt")
	if err := os.WriteFile(rigFile, []byte("rig payload"), 0o644); err != nil {
		t.Fatalf("WriteFile(%q): %v", rigFile, err)
	}

	packOverlay := t.TempDir()
	agentConfig := filepath.Join(packOverlay, "per-provider", "kiro", ".kiro", "agents", "gascity.json")
	if err := os.MkdirAll(filepath.Dir(agentConfig), 0o755); err != nil {
		t.Fatalf("MkdirAll(%q): %v", filepath.Dir(agentConfig), err)
	}
	if err := os.WriteFile(agentConfig, []byte(`{"name":"gascity"}`), 0o644); err != nil {
		t.Fatalf("WriteFile(%q): %v", agentConfig, err)
	}
	fallbackInstructions := filepath.Join(packOverlay, "per-provider", "kiro", "AGENTS.md")
	if err := os.WriteFile(fallbackInstructions, []byte("fallback instructions"), 0o644); err != nil {
		t.Fatalf("WriteFile(%q): %v", fallbackInstructions, err)
	}

	ops := newCapturingStageOps()
	alloc := stageAlloc()
	err := stageFiles(context.Background(), ops, alloc, runtime.Config{
		WorkDir:         workDir,
		ProviderName:    "kiro",
		PackOverlayDirs: []string{packOverlay},
	}, cityRoot, io.Discard)
	if err != nil {
		t.Fatalf("stageFiles: %v", err)
	}

	if got := ops.files["/workspace/rigs/team/.kiro/agents/gascity.json"]; got != `{"name":"gascity"}` {
		t.Fatalf("staged Kiro agent config = %q, want rig workdir gascity config", got)
	}
	if _, ok := ops.files["/workspace/.kiro/agents/gascity.json"]; ok {
		t.Fatal("rig-mode Kiro agent config should be staged under alloc workdir, not workspace root")
	}
	if _, ok := ops.files["/workspace/per-provider/kiro/.kiro/agents/gascity.json"]; ok {
		t.Fatal("Kiro provider overlay should be flattened, not staged under per-provider/kiro")
	}
	if got := ops.files["/workspace/rigs/team/AGENTS.md"]; got != "rig instructions" {
		t.Fatalf("staged rig AGENTS.md = %q, want rig instructions preserved", got)
	}
	if got := ops.files["/workspace/rigs/team/task.txt"]; got != "rig payload" {
		t.Fatalf("staged rig workdir payload = %q, want copied under rig-relative workspace path", got)
	}
}

func TestStageFilesUsesConcreteProviderOverlayName(t *testing.T) {
	workDir := t.TempDir()
	packOverlay := t.TempDir()

	kiroConfig := filepath.Join(packOverlay, "per-provider", "kiro", ".kiro", "agents", "gascity.json")
	if err := os.MkdirAll(filepath.Dir(kiroConfig), 0o755); err != nil {
		t.Fatalf("MkdirAll(%q): %v", filepath.Dir(kiroConfig), err)
	}
	if err := os.WriteFile(kiroConfig, []byte(`{"name":"gascity"}`), 0o644); err != nil {
		t.Fatalf("WriteFile(%q): %v", kiroConfig, err)
	}
	claudeInstructions := filepath.Join(packOverlay, "per-provider", "claude", "CLAUDE.md")
	if err := os.MkdirAll(filepath.Dir(claudeInstructions), 0o755); err != nil {
		t.Fatalf("MkdirAll(%q): %v", filepath.Dir(claudeInstructions), err)
	}
	if err := os.WriteFile(claudeInstructions, []byte("claude instructions"), 0o644); err != nil {
		t.Fatalf("WriteFile(%q): %v", claudeInstructions, err)
	}

	ops := newCapturingStageOps()
	alloc := stageAlloc()
	err := stageFiles(context.Background(), ops, alloc, runtime.Config{
		WorkDir:             workDir,
		ProviderName:        "claude",
		ProviderOverlayName: "kiro",
		PackOverlayDirs:     []string{packOverlay},
	}, "", io.Discard)
	if err != nil {
		t.Fatalf("stageFiles: %v", err)
	}

	if got := ops.files["/workspace/.kiro/agents/gascity.json"]; got != `{"name":"gascity"}` {
		t.Fatalf("staged Kiro agent config = %q, want root gascity config", got)
	}
	if _, ok := ops.files["/workspace/CLAUDE.md"]; ok {
		t.Fatal("staged Claude overlay for Kiro provider inheriting Claude launch behavior")
	}
}

func TestStageFilesSurfacesKiroPreservationWarning(t *testing.T) {
	workDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(workDir, "AGENTS.md"), []byte("project instructions"), 0o600); err != nil {
		t.Fatalf("write project instructions: %v", err)
	}

	packOverlay := t.TempDir()
	fallbackInstructions := filepath.Join(packOverlay, "per-provider", "kiro", "AGENTS.md")
	if err := os.MkdirAll(filepath.Dir(fallbackInstructions), 0o755); err != nil {
		t.Fatalf("mkdir Kiro fallback instructions: %v", err)
	}
	if err := os.WriteFile(fallbackInstructions, []byte("fallback instructions"), 0o644); err != nil {
		t.Fatalf("write Kiro fallback instructions: %v", err)
	}

	var warnings bytes.Buffer
	ops := newCapturingStageOps()
	alloc := stageAlloc()
	err := stageFiles(context.Background(), ops, alloc, runtime.Config{
		WorkDir:         workDir,
		ProviderName:    "kiro",
		PackOverlayDirs: []string{packOverlay},
	}, "", &warnings)
	if err != nil {
		t.Fatalf("stageFiles: %v", err)
	}
	if got := ops.files["/workspace/AGENTS.md"]; got != "project instructions" {
		t.Fatalf("staged AGENTS.md = %q, want project instructions preserved", got)
	}
	if got := warnings.String(); !strings.Contains(got, "overlay: preserving existing") || !strings.Contains(got, "AGENTS.md") {
		t.Fatalf("warnings = %q, want Kiro preservation warning", got)
	}
}

func TestStageFilesPropagatesFatalProviderOverlayError(t *testing.T) {
	workDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(workDir, "AGENTS.md"), []byte("project instructions"), 0o600); err != nil {
		t.Fatalf("write project instructions: %v", err)
	}

	packOverlay := t.TempDir()
	nestedInstructions := filepath.Join(packOverlay, "per-provider", "kiro", "AGENTS.md", "nested.md")
	if err := os.MkdirAll(filepath.Dir(nestedInstructions), 0o755); err != nil {
		t.Fatalf("mkdir Kiro nested instructions: %v", err)
	}
	if err := os.WriteFile(nestedInstructions, []byte("nested instructions"), 0o644); err != nil {
		t.Fatalf("write Kiro nested instructions: %v", err)
	}

	var warnings bytes.Buffer
	ops := newCapturingStageOps()
	alloc := stageAlloc()
	err := stageFiles(context.Background(), ops, alloc, runtime.Config{
		WorkDir:         workDir,
		ProviderName:    "kiro",
		PackOverlayDirs: []string{packOverlay},
	}, "", &warnings)
	if err == nil {
		t.Fatal("stageFiles succeeded, want fatal provider overlay error")
	}
	if got := err.Error(); !strings.Contains(got, "staging pack overlay") || !strings.Contains(got, "AGENTS.md") {
		t.Fatalf("stageFiles error = %q, want pack overlay AGENTS.md context", got)
	}
	if strings.Contains(warnings.String(), "staging pack overlay") {
		t.Fatalf("fatal provider overlay error was demoted to warning: %q", warnings.String())
	}
}

func TestStageFilesTouchesGcReadyOnStagingTask(t *testing.T) {
	ops := newCapturingStageOps()
	alloc := stageAlloc()
	if err := stageFiles(context.Background(), ops, alloc, runtime.Config{}, "", io.Discard); err != nil {
		t.Fatalf("stageFiles: %v", err)
	}
	if !ops.touched {
		t.Fatal("stageFiles did not touch /workspace/.gc-ready")
	}
	for _, c := range ops.execCalls {
		if c.task != taskNameStage {
			t.Errorf("exec routed to task %q, want %q", c.task, taskNameStage)
		}
	}
}

func TestWaitForStagingTaskTimesOut(t *testing.T) {
	if testing.Short() {
		t.Skip("polling test sleeps ~1s; skip under -short")
	}
	ops := newCapturingStageOps()
	ops.allocState = "pending" // never becomes "running"
	alloc := stageAlloc()
	err := waitForStagingTask(context.Background(), ops, alloc, 10*time.Millisecond)
	if err == nil {
		t.Fatal("waitForStagingTask succeeded with non-running task")
	}
	if !strings.Contains(err.Error(), "not running") {
		t.Errorf("err = %v, want 'not running' diagnostic", err)
	}
}

func TestWaitForStagingTaskAcceptsDeadState(t *testing.T) {
	ops := newCapturingStageOps()
	ops.allocState = "dead"
	alloc := stageAlloc()
	if err := waitForStagingTask(context.Background(), ops, alloc, time.Second); err != nil {
		t.Fatalf("waitForStagingTask: %v", err)
	}
}

func TestWaitForStagingTaskRejectsNilAlloc(t *testing.T) {
	ops := newCapturingStageOps()
	if err := waitForStagingTask(context.Background(), ops, nil, time.Second); err == nil {
		t.Fatal("waitForStagingTask succeeded with nil alloc")
	}
}

// stageAlloc returns a minimal *api.Allocation suitable for stageFiles tests.
func stageAlloc() *api.Allocation {
	return &api.Allocation{
		ID: "alloc-stage",
		TaskStates: map[string]*api.TaskState{
			taskNameStage: {State: "running"},
		},
	}
}

// capturingStageOps implements nomadOps for staging tests: getAlloc returns
// a configurable task state so waitForStagingTask succeeds, and execInAlloc
// extracts incoming tar payloads into an in-memory file map.
type capturingStageOps struct {
	files     map[string]string
	touched   bool
	execCalls []capturedExec
	// allocState controls the state reported for the staging task. Defaults
	// to "running" so happy-path tests work without configuration.
	allocState string
}

type capturedExec struct {
	task string
	cmd  []string
}

func newCapturingStageOps() *capturingStageOps {
	return &capturingStageOps{files: make(map[string]string)}
}

func (o *capturingStageOps) registerJob(context.Context, *api.Job) (*api.JobRegisterResponse, error) {
	return nil, nil
}

func (o *capturingStageOps) stopJob(context.Context, string, bool) (string, error) {
	return "", nil
}

func (o *capturingStageOps) listAllocs(context.Context, string, *api.QueryOptions) ([]*api.AllocationListStub, *api.QueryMeta, error) {
	return nil, nil, nil
}

func (o *capturingStageOps) getAlloc(_ context.Context, id string, _ *api.QueryOptions) (*api.Allocation, *api.QueryMeta, error) {
	state := o.allocState
	if state == "" {
		state = "running"
	}
	return &api.Allocation{
		ID: id,
		TaskStates: map[string]*api.TaskState{
			taskNameStage: {State: state},
		},
	}, &api.QueryMeta{LastIndex: 1}, nil
}

func (o *capturingStageOps) stopAlloc(context.Context, *api.Allocation) (*api.AllocStopResponse, error) {
	return nil, nil
}

func (o *capturingStageOps) execInAlloc(_ context.Context, _ *api.Allocation, task string, cmd []string, _ bool, stdin io.Reader, _, _ io.Writer) (int, error) {
	o.execCalls = append(o.execCalls, capturedExec{task: task, cmd: append([]string(nil), cmd...)})
	if len(cmd) == 2 && cmd[0] == "touch" && cmd[1] == "/workspace/.gc-ready" {
		o.touched = true
	}
	if len(cmd) == 5 && cmd[0] == "tar" && cmd[1] == "xf" && cmd[2] == "-" && cmd[3] == "-C" && stdin != nil {
		tr := tar.NewReader(stdin)
		for {
			hdr, err := tr.Next()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return 1, err
			}
			if hdr.FileInfo().IsDir() {
				continue
			}
			data, err := io.ReadAll(tr)
			if err != nil {
				return 1, err
			}
			o.files[path.Join(cmd[4], hdr.Name)] = string(data)
		}
	}
	return 0, nil
}

func (o *capturingStageOps) streamAllocLogs(context.Context, *api.Allocation, string, string, string, int64, bool, chan struct{}) (<-chan *api.StreamFrame, <-chan error) {
	frames := make(chan *api.StreamFrame)
	errs := make(chan error, 1)
	close(frames)
	return frames, errs
}

func (o *capturingStageOps) getNode(context.Context, string) (*api.Node, error) {
	return nil, nil
}

func (o *capturingStageOps) listJobs(context.Context, *api.QueryOptions) ([]*api.JobListStub, *api.QueryMeta, error) {
	return nil, nil, nil
}
