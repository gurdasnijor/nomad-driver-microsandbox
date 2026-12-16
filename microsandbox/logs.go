package microsandbox

import (
	"fmt"
	"os"
	"os/exec"
	"sync"
	"syscall"

	"github.com/hashicorp/nomad/client/lib/fifo"
	"github.com/hashicorp/nomad/plugins/drivers"
	msb "github.com/superradcompany/microsandbox/sdk/go"
)

// Nomad's log monitor stops reading a FIFO on EOF. Pass each descriptor to
// the runtime's follower so a plugin restart never closes the last writer.
// Followers finish with the guest job. Recovery must not start a second pair.
func (d *Driver) followLogs(cfg *drivers.TaskConfig, state TaskState) (<-chan struct{}, error) {
	runtime, err := msb.ResolveRuntime(msb.RuntimeConfig{})
	if err != nil {
		return nil, err
	}
	var wg sync.WaitGroup
	for source, path := range map[string]string{"stdout": cfg.StdoutPath, "stderr": cfg.StderrPath} {
		if path == "" || path == os.DevNull {
			continue
		}
		pipe, err := fifo.OpenWriter(path)
		if err != nil {
			return nil, fmt.Errorf("open %s: %w", source, err)
		}
		cmd := exec.Command(runtime.MSBPath, "logs", "--local", "--follow", "--job", state.JobID, "--source", source, state.SandboxName)
		cmd.Stdout = pipe
		cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
		err = cmd.Start()
		pipe.Close()
		if err != nil {
			return nil, fmt.Errorf("start %s follower: %w", source, err)
		}
		wg.Go(func() {
			if err := cmd.Wait(); err != nil {
				d.logger.Warn("guest log follower exited", "source", source, "sandbox", state.SandboxName, "err", err)
			}
		})
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	return done, nil
}
