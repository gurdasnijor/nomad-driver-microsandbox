package microsandbox

import (
	"context"
	"os"

	"github.com/hashicorp/go-hclog"

	msb "github.com/superradcompany/microsandbox/sdk/go"
)

// openTaskLogs opens the Nomad task's stdout/stderr log fifos for writing.
// O_WRONLY on a fifo blocks until logmon attaches a reader, which it does right
// after StartTask returns — so this is called from the forwarding goroutine.
func openTaskLogs(stdoutPath, stderrPath string) (stdoutF, stderrF *os.File) {
	if stdoutPath != "" {
		if f, err := os.OpenFile(stdoutPath, os.O_WRONLY, 0); err == nil {
			stdoutF = f
		}
	}
	if stderrPath != "" {
		if f, err := os.OpenFile(stderrPath, os.O_WRONLY, 0); err == nil {
			stderrF = f
		}
	}
	return stdoutF, stderrF
}

// runPrimaryCommand runs the task's workload as the sandbox's PRIMARY exec
// session (the first session opened into a freshly-booted bare VM), which is
// the only session microsandbox captures to its log store. It streams the
// session's stdout/stderr straight to the Nomad task log fifos so
// `nomad alloc logs` works, and the same output is persisted by the runtime so
// RecoverTask can resume forwarding via streamLogs.
//
// When the command exits the VM stays running (warm, for attach); the task is
// only completed when the VM itself stops (see taskHandle.run).
func runPrimaryCommand(ctx context.Context, sandboxName string, command []string, stdoutPath, stderrPath string, logger hclog.Logger) {
	sbHandle, err := msb.GetSandbox(ctx, sandboxName)
	if err != nil {
		logger.Warn("primary command: sandbox lookup failed", "sandbox", sandboxName, "err", err)
		return
	}
	sb, err := sbHandle.Connect(ctx)
	if err != nil {
		logger.Warn("primary command: connect failed", "sandbox", sandboxName, "err", err)
		return
	}
	defer sb.Detach(ctx)

	execHandle, err := sb.ExecStream(ctx, command[0], command[1:])
	if err != nil {
		logger.Warn("primary command: exec start failed", "sandbox", sandboxName, "err", err)
		return
	}
	defer execHandle.Close()

	stdoutF, stderrF := openTaskLogs(stdoutPath, stderrPath)
	if stdoutF != nil {
		defer stdoutF.Close()
	}
	if stderrF != nil {
		defer stderrF.Close()
	}

	for {
		ev, e := execHandle.Recv(ctx)
		if e != nil {
			return
		}
		switch ev.Kind {
		case msb.ExecEventStdout:
			if stdoutF != nil {
				_, _ = stdoutF.Write(ev.Data)
			}
		case msb.ExecEventStderr:
			if stderrF != nil {
				_, _ = stderrF.Write(ev.Data)
			}
		case msb.ExecEventExited, msb.ExecEventFailed, msb.ExecEventDone:
			return
		}
	}
}

// streamLogs follows a sandbox's captured output from the runtime log store and
// writes it to the Nomad task's stdout/stderr log fifos. Used by RecoverTask to
// resume `nomad alloc logs` forwarding after an agent restart, when the live
// primary exec stream is gone but the output is still persisted.
func streamLogs(ctx context.Context, sandboxName, stdoutPath, stderrPath string, logger hclog.Logger) {
	if stdoutPath == "" && stderrPath == "" {
		return
	}

	handle, err := msb.GetSandbox(ctx, sandboxName)
	if err != nil {
		logger.Warn("log stream: sandbox lookup failed", "sandbox", sandboxName, "err", err)
		return
	}
	stream, err := handle.LogStream(ctx, msb.LogStreamOptions{Follow: true})
	if err != nil {
		logger.Warn("log stream: subscribe failed", "sandbox", sandboxName, "err", err)
		return
	}
	defer stream.Close()

	stdoutF, stderrF := openTaskLogs(stdoutPath, stderrPath)
	if stdoutF != nil {
		defer stdoutF.Close()
	}
	if stderrF != nil {
		defer stderrF.Close()
	}

	for {
		entry, e := stream.Recv(ctx)
		if e != nil {
			return
		}
		if entry == nil || len(entry.Data) == 0 {
			continue
		}
		w := stdoutF
		if entry.Source == msb.LogSourceStderr {
			w = stderrF
		}
		if w != nil {
			_, _ = w.Write(entry.Data)
		}
	}
}
