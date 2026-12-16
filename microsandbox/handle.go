package microsandbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/nomad/plugins/drivers"
	msb "github.com/superradcompany/microsandbox/sdk/go"
)

type taskHandle struct {
	TaskState
	taskConfig *drivers.TaskConfig
	logsDone   <-chan struct{}
	jobDone    chan struct{}
	logger     hclog.Logger
	done       chan struct{}
	// Published once by closing done.
	result      *drivers.ExitResult
	completedAt time.Time
}

func (h *taskHandle) TaskStatus() *drivers.TaskStatus {
	status := &drivers.TaskStatus{
		ID: h.taskConfig.ID, Name: h.taskConfig.Name, State: drivers.TaskStateRunning, StartedAt: h.StartedAt,
		DriverAttributes: map[string]string{"sandbox_name": h.SandboxName, "sandbox_id": h.SandboxID, "job_id": h.JobID},
	}
	if !h.IsRunning() {
		status.CompletedAt = h.completedAt
		status.State = drivers.TaskStateExited
		status.ExitResult = h.result
	}
	return status
}

func (h *taskHandle) IsRunning() bool {
	select {
	case <-h.done:
		return false
	default:
		return true
	}
}

func (h *taskHandle) sandbox(ctx context.Context) (*msb.Sandbox, error) {
	sb, err := msb.GetSandbox(ctx, h.SandboxName)
	if err != nil {
		return nil, err
	}
	if sb.ID() != h.SandboxID {
		sb.Close()
		return nil, fmt.Errorf("sandbox %q was replaced", h.SandboxName)
	}
	return sb, nil
}

func (h *taskHandle) run(ctx context.Context) {
	code, err := h.monitor(ctx)
	if ctx.Err() != nil {
		return
	}
	h.result = &drivers.ExitResult{ExitCode: code, Err: err}
	h.completedAt = time.Now()
	close(h.done)
}

func (h *taskHandle) monitor(ctx context.Context) (int, error) {
	sb, err := h.sandbox(ctx)
	if err != nil {
		return -1, err
	}
	defer sb.Close()
	status, err := sb.Status(ctx)
	if err != nil {
		return -1, err
	}
	if !isRunning(status) {
		return -1, errors.New("sandbox stopped before job recovery")
	}

	job, err := sb.GetJob(ctx, h.JobID)
	if err != nil {
		return -1, fmt.Errorf("recover guest job: %w", err)
	}
	defer job.Close()
	exit, err := job.Wait(ctx)
	if err != nil {
		return -1, fmt.Errorf("wait for guest job: %w", err)
	}
	if h.logsDone != nil {
		select {
		case <-ctx.Done():
			return -1, ctx.Err()
		case <-h.logsDone:
		case <-time.After(2 * time.Second):
			h.logger.Warn("timed out draining guest logs")
		}
	}
	close(h.jobDone)
	if !h.StopOnExit {
		_, err = sb.WaitUntilStopped(ctx)
		return 0, err
	}
	if err := sb.Stop(ctx); err != nil && ctx.Err() == nil {
		h.logger.Warn("stop sandbox after job exit", "err", err)
	}
	return exit.Code, nil
}
