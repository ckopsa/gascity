package nomad

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/hashicorp/nomad/api"
)

// execCapture runs cmd inside the allocation's named task and returns the
// command's captured stdout. It is the higher-level wrapper that gc's provider
// flows use — mirror of internal/runtime/k8s/exec.go execInPod, which returns
// (stdout, error) and folds non-zero exit codes into the error.
//
// nomadOps.execInAlloc is the low-level primitive (writer-based, exit code +
// error separately). The Nomad client handles all the frame-delimited JSON
// multiplexing, heartbeats, exit-code retrieval, and connection lifecycle
// behind that primitive. This wrapper adds the buffering and exit-to-error
// translation that callers always want.
//
// On a non-zero exit or an underlying error, the returned string still contains
// whatever stdout was captured before the failure, so callers can inspect
// partial output if needed. Stderr, when non-empty, is embedded in the error
// message for diagnostics.
func execCapture(
	ctx context.Context,
	ops nomadOps,
	alloc *api.Allocation,
	task string,
	cmd []string,
	stdin io.Reader,
) (string, error) {
	var stdout, stderr bytes.Buffer
	exit, err := ops.execInAlloc(ctx, alloc, task, cmd, false, stdin, &stdout, &stderr)
	if err != nil {
		return stdout.String(), wrapExecErr(allocLabel(alloc), task, exit, &stderr, err)
	}
	if exit != 0 {
		return stdout.String(), wrapExecErr(allocLabel(alloc), task, exit, &stderr, nil)
	}
	return stdout.String(), nil
}

// wrapExecErr builds the error returned by execCapture. Layout matches the
// K8s execInPod style: include the alloc/task identity, any stderr text, the
// exit code (when non-zero), and the underlying error (when present).
func wrapExecErr(allocID, task string, exit int, stderr *bytes.Buffer, cause error) error {
	stderrMsg := strings.TrimSpace(stderr.String())
	prefix := fmt.Sprintf("exec in alloc %s task %s", allocID, task)

	switch {
	case cause != nil && stderrMsg != "":
		return fmt.Errorf("%s: %s: %w", prefix, stderrMsg, cause)
	case cause != nil:
		return fmt.Errorf("%s: %w", prefix, cause)
	case stderrMsg != "":
		return fmt.Errorf("%s: exit %d: %s", prefix, exit, stderrMsg)
	default:
		return fmt.Errorf("%s: exit %d", prefix, exit)
	}
}

// allocLabel returns a human-readable identifier for the alloc — its ID when
// available, "<nil>" otherwise. Used only for error messages.
func allocLabel(alloc *api.Allocation) string {
	if alloc == nil {
		return "<nil>"
	}
	return alloc.ID
}
