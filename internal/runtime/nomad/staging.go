package nomad

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/gastownhall/gascity/internal/runtime"
	"github.com/hashicorp/nomad/api"
)

// stageFiles copies overlay, copy_files, and rig workdir into the alloc's
// staging task via tar-over-exec, then signals the task to exit by touching
// the .gc-ready sentinel. Mirror of k8s/staging.go's stageFiles; only the
// exec primitive changes (Nomad alloc exec instead of kubectl exec).
func stageFiles(ctx context.Context, ops nomadOps, alloc *api.Allocation, cfg runtime.Config, ctrlCity string, warn io.Writer) error {
	// Wait for the prestart task to be running (up to 60s).
	if err := waitForStagingTask(ctx, ops, alloc, 60*time.Second); err != nil {
		return err
	}

	// Copy rig work_dir into the alloc.
	allocWorkDir := "/workspace"
	if ctrlCity != "" && cfg.WorkDir != "" && cfg.WorkDir != ctrlCity {
		if rel, ok := strings.CutPrefix(cfg.WorkDir, ctrlCity+"/"); ok {
			allocWorkDir = "/workspace/" + rel
		}
	}
	if cfg.WorkDir != "" && cfg.WorkDir != ctrlCity {
		if err := copyDirToAlloc(ctx, ops, alloc, cfg.WorkDir, allocWorkDir); err != nil {
			fmt.Fprintf(warn, "gc: warning: staging workdir %s to %s: %v\n", cfg.WorkDir, allocWorkDir, err) //nolint:errcheck
		}
	}

	if err := stageProviderOverlaysToAlloc(ctx, ops, alloc, cfg, allocWorkDir, warn); err != nil {
		return err
	}

	// Copy each copy_files entry.
	for _, entry := range cfg.CopyFiles {
		dst := "/workspace"
		if entry.RelDst != "" {
			dst = "/workspace/" + entry.RelDst
		}
		if err := copyToAlloc(ctx, ops, alloc, entry.Src, dst); err != nil {
			fmt.Fprintf(warn, "gc: warning: staging copy_file %s → %s: %v\n", entry.Src, dst, err) //nolint:errcheck
		}
	}

	// Mirror .gc/ into city volume when GC_CITY differs from work_dir.
	if ctrlCity != "" && ctrlCity != cfg.WorkDir {
		_, _ = execCapture(ctx, ops, alloc, taskNameStage,
			[]string{"sh", "-c", "cp -a /workspace/.gc /city-stage/.gc 2>/dev/null || true"}, nil)
	}

	// Signal prestart task to exit.
	_, err := execCapture(ctx, ops, alloc, taskNameStage,
		[]string{"touch", "/workspace/.gc-ready"}, nil)
	return err
}

func stageProviderOverlaysToAlloc(ctx context.Context, ops nomadOps, alloc *api.Allocation, cfg runtime.Config, allocWorkDir string, warn io.Writer) error {
	if len(cfg.PackOverlayDirs) == 0 && cfg.OverlayDir == "" {
		return nil
	}
	if allocWorkDir == "" {
		allocWorkDir = "/workspace"
	}

	stageDir, err := os.MkdirTemp("", "gc-nomad-overlays-")
	if err != nil {
		return fmt.Errorf("preparing provider overlays: %w", err)
	}
	defer os.RemoveAll(stageDir) //nolint:errcheck

	seedExistingInstructions(cfg.WorkDir, stageDir, warn)
	providers := runtime.OverlayProviderNames(cfg)
	for _, od := range cfg.PackOverlayDirs {
		if err := stageProviderOverlay(od, stageDir, providers, "pack overlay", warn); err != nil {
			return err
		}
	}
	if cfg.OverlayDir != "" {
		if err := stageProviderOverlay(cfg.OverlayDir, stageDir, providers, "overlay", warn); err != nil {
			return err
		}
	}
	if err := copyDirToAlloc(ctx, ops, alloc, stageDir, allocWorkDir); err != nil {
		return fmt.Errorf("staging provider overlays: %w", err)
	}
	return nil
}

func seedExistingInstructions(workDir, stageDir string, warn io.Writer) {
	if workDir == "" {
		return
	}
	src := filepath.Join(workDir, "AGENTS.md")
	if _, err := os.Stat(src); os.IsNotExist(err) {
		return
	} else if err != nil {
		fmt.Fprintf(warn, "gc: warning: checking existing AGENTS.md: %v\n", err) //nolint:errcheck
		return
	}
	if err := runtime.StagePath(src, filepath.Join(stageDir, "AGENTS.md")); err != nil {
		fmt.Fprintf(warn, "gc: warning: preserving existing AGENTS.md: %v\n", err) //nolint:errcheck
	}
}

func stageProviderOverlay(srcDir, dstDir string, providers []string, label string, warn io.Writer) error {
	var warnings bytes.Buffer
	if err := runtime.StageProviderOverlayDir(srcDir, dstDir, providers, &warnings); err != nil {
		return fmt.Errorf("staging %s %s: %w", label, srcDir, err)
	}
	if warnings.Len() > 0 {
		fmt.Fprintf(warn, "gc: warning: staging %s %s: %s\n", label, srcDir, strings.TrimSpace(warnings.String())) //nolint:errcheck
	}
	return nil
}

// waitForStagingTask polls until the alloc's prestart task is running. Nomad
// reports per-task state under Allocation.TaskStates, keyed by task name.
// "running" means the driver has started the process; "dead" with no events
// can happen for already-finished tasks (rare, since the prestart task
// blocks on the sentinel file).
func waitForStagingTask(ctx context.Context, ops nomadOps, alloc *api.Allocation, timeout time.Duration) error {
	if alloc == nil {
		return errors.New("waitForStagingTask: nil alloc")
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		latest, _, err := ops.getAlloc(ctx, alloc.ID, nil)
		if err != nil {
			// Allow transient errors to retry within the deadline; only ctx
			// cancellation aborts immediately.
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			time.Sleep(time.Second)
			continue
		}
		if state, ok := latest.TaskStates[taskNameStage]; ok {
			if state.State == "running" {
				return nil
			}
			if state.State == "dead" {
				// Already finished (shouldn't happen since it waits for sentinel).
				return nil
			}
		}
		time.Sleep(time.Second)
	}
	return fmt.Errorf("staging task %s not running in alloc %s after %s", taskNameStage, alloc.ID, timeout)
}

// copyDirToAlloc copies a local directory into the alloc via tar-based exec.
func copyDirToAlloc(ctx context.Context, ops nomadOps, alloc *api.Allocation, srcDir, dstDir string) error {
	info, err := os.Stat(srcDir)
	if err != nil || !info.IsDir() {
		return nil // skip silently if not a directory
	}

	// Create destination directory in the alloc.
	_, _ = execCapture(ctx, ops, alloc, taskNameStage,
		[]string{"mkdir", "-p", dstDir}, nil)

	// Build tar archive of the source directory.
	var buf bytes.Buffer
	if err := tarDir(srcDir, &buf); err != nil {
		return fmt.Errorf("creating tar of %s: %w", srcDir, err)
	}

	// Extract in the alloc.
	_, err = execCapture(ctx, ops, alloc, taskNameStage,
		[]string{"tar", "xf", "-", "-C", dstDir}, &buf)
	return err
}

// copyToAlloc copies a single file or directory to the alloc.
func copyToAlloc(ctx context.Context, ops nomadOps, alloc *api.Allocation, src, dst string) error {
	info, err := os.Stat(src)
	if err != nil {
		return nil // skip silently if source doesn't exist
	}

	if info.IsDir() {
		return copyDirToAlloc(ctx, ops, alloc, src, dst)
	}

	// Single file: create parent dir, write via tar.
	parentDir := filepath.Dir(dst)
	_, _ = execCapture(ctx, ops, alloc, taskNameStage,
		[]string{"mkdir", "-p", parentDir}, nil)

	var buf bytes.Buffer
	if err := tarFile(src, info, filepath.Base(dst), &buf); err != nil {
		return fmt.Errorf("creating tar of %s: %w", src, err)
	}
	_, err = execCapture(ctx, ops, alloc, taskNameStage,
		[]string{"tar", "xf", "-", "-C", parentDir}, &buf)
	return err
}

// tarDir creates a tar archive of a directory's contents.
func tarDir(dir string, w io.Writer) error {
	return tarDirFiltered(dir, w, nil)
}

// tarDirFiltered is tarDir with an optional skip predicate. skip receives each
// entry's path relative to dir and whether it is a directory; returning true
// omits that entry — and, for a directory, its entire subtree — from the
// archive. A nil skip archives everything, making tarDir a thin wrapper.
func tarDirFiltered(dir string, w io.Writer, skip func(rel string, isDir bool) bool) error {
	tw := tar.NewWriter(w)
	defer func() { _ = tw.Close() }()

	return filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}

		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}

		if skip != nil && skip(rel, info.IsDir()) {
			if info.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}

		// Dereference symlinks: use the resolved path for both stat and open
		// to avoid TOCTOU issues if the symlink target changes.
		if info.Mode()&os.ModeSymlink != 0 {
			resolved, err := filepath.EvalSymlinks(path)
			if err != nil {
				return nil // skip broken symlinks
			}
			info, err = os.Stat(resolved)
			if err != nil {
				return nil
			}
			path = resolved
		}

		// Skip sockets and other special file types unsupported by tar.
		if info.Mode()&(os.ModeSocket|os.ModeNamedPipe|os.ModeDevice) != 0 {
			return nil
		}

		header, err := tar.FileInfoHeader(info, "")
		if err != nil {
			return err
		}
		header.Name = rel
		header.Uid = 0
		header.Gid = 0
		header.Uname = ""
		header.Gname = ""

		if err := tw.WriteHeader(header); err != nil {
			return err
		}

		if info.IsDir() {
			return nil
		}

		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer func() { _ = f.Close() }()
		// Limit copy to declared header size to avoid "write too long" if
		// the file grew between stat and read (e.g., events.jsonl).
		_, err = io.CopyN(tw, f, header.Size)
		return err
	})
}

// tarFile creates a tar archive containing a single file.
func tarFile(path string, info os.FileInfo, name string, w io.Writer) error {
	tw := tar.NewWriter(w)
	defer func() { _ = tw.Close() }()

	header, err := tar.FileInfoHeader(info, "")
	if err != nil {
		return err
	}
	header.Name = name
	header.Uid = 0
	header.Gid = 0
	header.Uname = ""
	header.Gname = ""

	if err := tw.WriteHeader(header); err != nil {
		return err
	}

	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	_, err = io.Copy(tw, f)
	return err
}
