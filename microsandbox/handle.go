package microsandbox

import (
	"context"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/nomad/plugins/drivers"

	msb "github.com/superradcompany/microsandbox/sdk/go"
)

// taskHandle tracks one running microVM. Because the sandbox is detached and
// its state lives on disk under MSB_HOME, the handle only needs the sandbox
// name to drive it — everything else is recoverable via msb.GetSandbox(name).
type taskHandle struct {
	// stateLock guards the mutable fields below.
	stateLock sync.RWMutex

	logger      hclog.Logger
	sandboxName string
	taskConfig  *drivers.TaskConfig
	procState   drivers.TaskState
	startedAt   time.Time
	completedAt time.Time
	exitResult  *drivers.ExitResult

	// primaryExitCode, when non-nil, is the exit code of the primary command
	// captured by runPrimaryCommand under stop_on_exit. run() reports it as the
	// task's exit code instead of the VM's stop result, so batch tasks surface
	// the workload's real exit status.
	primaryExitCode *int
}

func (h *taskHandle) TaskStatus() *drivers.TaskStatus {
	h.stateLock.RLock()
	defer h.stateLock.RUnlock()

	return &drivers.TaskStatus{
		ID:          h.taskConfig.ID,
		Name:        h.taskConfig.Name,
		State:       h.procState,
		StartedAt:   h.startedAt,
		CompletedAt: h.completedAt,
		ExitResult:  h.exitResult,
		DriverAttributes: map[string]string{
			"sandbox_name": h.sandboxName,
		},
	}
}

func (h *taskHandle) IsRunning() bool {
	h.stateLock.RLock()
	defer h.stateLock.RUnlock()
	return h.procState == drivers.TaskStateRunning
}

// run blocks until the sandbox reaches a terminal state, then records the exit
// result. It is started as a goroutine from StartTask and RecoverTask so that
// WaitTask has a populated exitResult to report.
//
// driverCtx is the plugin's lifetime context; cancelling it (plugin shutdown)
// stops the monitor without marking the task exited — Nomad will recover it.
func (h *taskHandle) run(driverCtx context.Context) {
	h.stateLock.Lock()
	if h.exitResult == nil {
		h.exitResult = &drivers.ExitResult{}
	}
	name := h.sandboxName
	h.stateLock.Unlock()

	res, err := waitForSandboxStop(driverCtx, name)

	h.stateLock.Lock()
	defer h.stateLock.Unlock()

	h.completedAt = time.Now()
	switch {
	case driverCtx.Err() != nil:
		// Plugin is shutting down — leave the task running; it will be
		// recovered. Do not record an exit.
		return
	case err != nil:
		// The sandbox vanished (e.g. host reboot killed the VM and its state)
		// or the runtime errored. Treat as a non-clean exit so Nomad acts.
		h.procState = drivers.TaskStateExited
		h.exitResult.Err = err
		h.exitResult.ExitCode = -1
	default:
		h.procState = drivers.TaskStateExited
		switch {
		case h.primaryExitCode != nil:
			// stop_on_exit: the VM was stopped because the primary command
			// exited; report the command's exit code, not the VM stop result.
			h.exitResult.ExitCode = *h.primaryExitCode
		case res != nil:
			if res.ExitCode != nil {
				h.exitResult.ExitCode = *res.ExitCode
			}
			if res.Signal != nil {
				h.exitResult.Signal = *res.Signal
			}
		}
	}
}

// waitForSandboxStop blocks until the named sandbox is observed stopped. If the
// sandbox is already gone, it returns ErrSandboxNotFound via the SDK.
func waitForSandboxStop(ctx context.Context, name string) (*msb.SandboxStopResult, error) {
	handle, err := msb.GetSandbox(ctx, name)
	if err != nil {
		return nil, err
	}
	return handle.WaitUntilStopped(ctx)
}
