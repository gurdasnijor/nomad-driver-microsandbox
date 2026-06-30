package microsandbox

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/hashicorp/nomad/plugins/drivers"
	"github.com/hashicorp/nomad/plugins/drivers/proto"

	msb "github.com/superradcompany/microsandbox/sdk/go"
)

// ExecTaskStreamingRaw backs `nomad alloc exec` — the interactive attach path
// into a running microVM. It bridges Nomad's bidirectional exec stream to the
// microsandbox streaming-exec session: Nomad stdin -> sandbox stdin, and
// sandbox stdout/stderr/exit -> Nomad.
//
// tty is best-effort: the microsandbox streaming exec is not a PTY (a true PTY
// needs Sandbox.Attach with a real terminal, which gRPC streaming lacks), so
// interactive sessions are line-oriented without terminal control sequences.
func (d *Driver) ExecTaskStreamingRaw(
	ctx context.Context,
	taskID string,
	command []string,
	tty bool,
	stream drivers.ExecTaskStream,
) error {
	if len(command) == 0 {
		return errors.New("command must have at least one value")
	}
	handle, ok := d.tasks.Get(taskID)
	if !ok {
		return drivers.ErrTaskNotFound
	}

	sbHandle, err := msb.GetSandbox(ctx, handle.sandboxName)
	if err != nil {
		return fmt.Errorf("failed to look up sandbox %q: %w", handle.sandboxName, err)
	}
	sb, err := sbHandle.Connect(ctx)
	if err != nil {
		return fmt.Errorf("failed to connect to sandbox %q: %w", handle.sandboxName, err)
	}
	defer sb.Detach(ctx)

	execHandle, err := sb.ExecStream(ctx, command[0], command[1:], msb.WithExecStdinPipe())
	if err != nil {
		return fmt.Errorf("failed to start exec: %w", err)
	}
	defer execHandle.Close()

	// stdin pump: Nomad client stdin -> sandbox process stdin. Runs until the
	// request stream ends (io.EOF) or ctx is cancelled.
	stdin := execHandle.TakeStdin()
	go func() {
		for {
			req, rerr := stream.Recv()
			if rerr != nil {
				return // io.EOF on stream completion, or a transport error
			}
			if req.Stdin == nil || stdin == nil {
				continue
			}
			if len(req.Stdin.Data) > 0 {
				if _, werr := stdin.Write(req.Stdin.Data); werr != nil {
					return
				}
			}
			if req.Stdin.Close {
				_ = stdin.Close()
			}
		}
	}()

	// output pump: sandbox events -> Nomad client. Returns when the process
	// exits (or the stream is done).
	for {
		ev, rerr := execHandle.Recv(ctx)
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				return nil
			}
			return rerr
		}
		switch ev.Kind {
		case msb.ExecEventStdout:
			if serr := stream.Send(&drivers.ExecTaskStreamingResponseMsg{
				Stdout: &proto.ExecTaskStreamingIOOperation{Data: ev.Data},
			}); serr != nil {
				return serr
			}
		case msb.ExecEventStderr:
			if serr := stream.Send(&drivers.ExecTaskStreamingResponseMsg{
				Stderr: &proto.ExecTaskStreamingIOOperation{Data: ev.Data},
			}); serr != nil {
				return serr
			}
		case msb.ExecEventExited:
			return stream.Send(&drivers.ExecTaskStreamingResponseMsg{
				Exited: true,
				Result: &proto.ExitResult{ExitCode: int32(ev.ExitCode)},
			})
		case msb.ExecEventFailed:
			msg := "exec failed to start"
			if ev.Failure != nil {
				msg = fmt.Sprintf("exec failed to start: %v", ev.Failure)
			}
			if serr := stream.Send(&drivers.ExecTaskStreamingResponseMsg{
				Stderr: &proto.ExecTaskStreamingIOOperation{Data: []byte(msg + "\n")},
			}); serr != nil {
				return serr
			}
			return stream.Send(&drivers.ExecTaskStreamingResponseMsg{
				Exited: true,
				Result: &proto.ExitResult{ExitCode: 1},
			})
		case msb.ExecEventDone:
			return nil
		}
	}
}
