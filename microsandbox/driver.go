package microsandbox

import (
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/nomad/drivers/shared/eventer"
	"github.com/hashicorp/nomad/plugins/base"
	"github.com/hashicorp/nomad/plugins/drivers"
	"github.com/hashicorp/nomad/plugins/drivers/fsisolation"
	"github.com/hashicorp/nomad/plugins/shared/hclspec"
	"github.com/hashicorp/nomad/plugins/shared/structs"

	msb "github.com/superradcompany/microsandbox/sdk/go"
)

const (
	pluginName    = "microsandbox"
	pluginVersion = "v0.1.0"

	fingerprintPeriod = 30 * time.Second

	// reconcilePeriod is how often the orphan reconciler runs after its initial
	// pass. orphanGracePeriod doubles as the reconciler's startup delay (giving
	// Nomad time to call RecoverTask for known tasks) and the minimum age a
	// sandbox must reach before it can be reaped — so a sandbox a concurrent
	// StartTask just created, but hasn't yet registered, is never mistaken for
	// an orphan.
	reconcilePeriod   = 5 * time.Minute
	orphanGracePeriod = 2 * time.Minute

	// taskHandleVersion is the version of the persisted TaskState schema. Bump
	// it if TaskState changes in an incompatible way.
	taskHandleVersion = 1

	// labelAllocID / labelTaskName are sandbox labels we attach so RecoverTask
	// (and orphan reconciliation) can find a task's sandbox after a restart.
	labelAllocID  = "nomad.alloc_id"
	labelTaskName = "nomad.task_name"
	labelTaskID   = "nomad.task_id"
)

var (
	pluginInfo = &base.PluginInfoResponse{
		Type:              base.PluginTypeDriver,
		PluginApiVersions: []string{drivers.ApiVersion010},
		PluginVersion:     pluginVersion,
		Name:              pluginName,
	}

	// configSpec validates the `plugin "microsandbox" { config { ... } }` block
	// in the Nomad client configuration.
	configSpec = hclspec.NewObject(map[string]*hclspec.Spec{
		// msb_home is the shared MSB_HOME directory (libkrun runtime + sandbox
		// state). Must be writable by the Nomad client user and survive agent
		// restarts so detached sandboxes can be recovered.
		"msb_home": hclspec.NewDefault(
			hclspec.NewAttr("msb_home", "string", false),
			hclspec.NewLiteral(`"/opt/microsandbox"`),
		),
		// enabled lets an operator disable the driver on a node without removing
		// the binary.
		"enabled": hclspec.NewDefault(
			hclspec.NewAttr("enabled", "bool", false),
			hclspec.NewLiteral("true"),
		),
		// default_cpus / default_memory_mb are used when a task does not set
		// them and Nomad resources do not provide a usable value.
		"default_cpus": hclspec.NewDefault(
			hclspec.NewAttr("default_cpus", "number", false),
			hclspec.NewLiteral("1"),
		),
		"default_memory_mb": hclspec.NewDefault(
			hclspec.NewAttr("default_memory_mb", "number", false),
			hclspec.NewLiteral("512"),
		),
		// auto_install lets the driver materialize the microsandbox runtime
		// (msb + libkrunfw) under MSB_HOME on startup if it isn't already
		// present. Runs in the background; the driver fingerprints unhealthy
		// until it completes.
		"auto_install": hclspec.NewDefault(
			hclspec.NewAttr("auto_install", "bool", false),
			hclspec.NewLiteral("true"),
		),
		// Optional registry credentials for pulling private OCI images.
		"registry_user":     hclspec.NewAttr("registry_user", "string", false),
		"registry_password": hclspec.NewAttr("registry_password", "string", false),
	})

	// taskConfigSpec validates a task's `config { ... }` block.
	taskConfigSpec = hclspec.NewObject(map[string]*hclspec.Spec{
		"image":   hclspec.NewAttr("image", "string", true),
		"cpus":    hclspec.NewAttr("cpus", "number", false),
		"memory":  hclspec.NewAttr("memory", "number", false), // MiB
		"workdir": hclspec.NewAttr("workdir", "string", false),
		// command overrides the image entrypoint, e.g.
		// command = ["/bin/sh", "-c", "..."]. By default the VM stays warm after
		// the command exits (so you can `nomad alloc exec` in); set stop_on_exit
		// to get run-to-completion batch semantics instead.
		"command": hclspec.NewAttr("command", "list(string)", false),
		// stop_on_exit, when true, stops the microVM as soon as the primary
		// command exits, completing the task with the command's exit code
		// (run-to-completion batch semantics). Defaults to false — the VM stays
		// warm until it is stopped externally.
		"stop_on_exit": hclspec.NewDefault(
			hclspec.NewAttr("stop_on_exit", "bool", false),
			hclspec.NewLiteral("false"),
		),
		// env: extra environment variables merged on top of Nomad's task env.
		"env": hclspec.NewAttr("env", "list(map(string))", false),
		// labels: extra sandbox labels (merged with the nomad.* labels).
		"labels": hclspec.NewAttr("labels", "list(map(string))", false),
		// ports: "hostPort:guestPort" strings, published on the host loopback
		// so the existing tailnet/public reconcilers can proxy to them.
		"ports": hclspec.NewAttr("ports", "list(string)", false),
		// network: one of public-only (default), allow-all, none, non-local.
		"network": hclspec.NewDefault(
			hclspec.NewAttr("network", "string", false),
			hclspec.NewLiteral(`"public-only"`),
		),
	})

	capabilities = &drivers.Capabilities{
		SendSignals: false,
		Exec:        true,
		FSIsolation: fsisolation.Image,
		// The cluster runs host networking; the microVM gets its own stack but
		// publishes ports onto the host. Advertise host + none.
		NetIsolationModes: []drivers.NetIsolationMode{
			drivers.NetIsolationModeHost,
			drivers.NetIsolationModeNone,
		},
		MountConfigs: drivers.MountConfigSupportNone,
	}

	// sandboxNameInvalid strips characters not safe for a sandbox name.
	sandboxNameInvalid = regexp.MustCompile(`[^a-zA-Z0-9_-]+`)
)

// Config is the decoded plugin configuration (configSpec).
type Config struct {
	MsbHome         string `codec:"msb_home"`
	Enabled         bool   `codec:"enabled"`
	DefaultCPUs     int    `codec:"default_cpus"`
	DefaultMemoryMB int    `codec:"default_memory_mb"`
	AutoInstall     bool   `codec:"auto_install"`
	// Registry credentials for pulling private OCI images. The headless hosts
	// have no OS keyring, so `msb registry login` can't be used; the driver
	// passes these to CreateSandbox instead (WithRegistryAuth).
	RegistryUser     string `codec:"registry_user"`
	RegistryPassword string `codec:"registry_password"`
}

// TaskConfig is the decoded per-task configuration (taskConfigSpec).
type TaskConfig struct {
	Image      string              `codec:"image"`
	CPUs       int                 `codec:"cpus"`
	Memory     int                 `codec:"memory"` // MiB
	Workdir    string              `codec:"workdir"`
	Command    []string            `codec:"command"`
	StopOnExit bool                `codec:"stop_on_exit"`
	Env        []map[string]string `codec:"env"`
	Labels     []map[string]string `codec:"labels"`
	Ports      []string            `codec:"ports"`
	Network    string              `codec:"network"`
}

// TaskState is persisted in the Nomad client state DB and handed back to
// RecoverTask after an agent restart. SandboxName is the durable key into the
// on-disk MSB_HOME state.
type TaskState struct {
	TaskConfig  *drivers.TaskConfig
	SandboxName string
	StartedAt   time.Time
}

// Driver is the microsandbox task driver plugin.
type Driver struct {
	eventer        *eventer.Eventer
	config         *Config
	nomadConfig    *base.ClientDriverConfig
	tasks          *taskStore
	ctx            context.Context
	signalShutdown context.CancelFunc
	logger         hclog.Logger

	// reconcileOnce guards the orphan-reconciler goroutine so repeated
	// SetConfig calls don't start more than one.
	reconcileOnce sync.Once
}

// NewPlugin returns a new microsandbox driver plugin.
func NewPlugin(logger hclog.Logger) drivers.DriverPlugin {
	ctx, cancel := context.WithCancel(context.Background())
	logger = logger.Named(pluginName)
	return &Driver{
		eventer:        eventer.NewEventer(ctx, logger),
		config:         &Config{},
		tasks:          newTaskStore(),
		ctx:            ctx,
		signalShutdown: cancel,
		logger:         logger,
	}
}

func (d *Driver) PluginInfo() (*base.PluginInfoResponse, error) { return pluginInfo, nil }

func (d *Driver) ConfigSchema() (*hclspec.Spec, error) { return configSpec, nil }

func (d *Driver) SetConfig(cfg *base.Config) error {
	var config Config
	if len(cfg.PluginConfig) != 0 {
		if err := base.MsgPackDecode(cfg.PluginConfig, &config); err != nil {
			return err
		}
	}
	if config.MsbHome == "" {
		config.MsbHome = "/opt/microsandbox"
	}
	if config.DefaultCPUs <= 0 {
		config.DefaultCPUs = 1
	}
	if config.DefaultMemoryMB <= 0 {
		config.DefaultMemoryMB = 512
	}
	d.config = &config

	// Point the SDK at the shared on-disk runtime/state directory. The SDK
	// resolves its install dir as $HOME/.microsandbox via os.UserHomeDir(), and
	// the Nomad systemd service runs with no $HOME — so we set HOME explicitly
	// to a writable, stable location. The same dir must be used for StartTask
	// and a later RecoverTask. MSB_HOME is set too for the runtime state dir.
	if err := os.Setenv("HOME", config.MsbHome); err != nil {
		return fmt.Errorf("failed to set HOME: %w", err)
	}
	if err := os.Setenv("MSB_HOME", config.MsbHome); err != nil {
		return fmt.Errorf("failed to set MSB_HOME: %w", err)
	}

	if cfg.AgentConfig != nil {
		d.nomadConfig = cfg.AgentConfig.Driver
	}

	// Materialize the microsandbox runtime under MSB_HOME if requested and not
	// already present. Done in the background so SetConfig stays fast; the
	// driver fingerprints unhealthy until msb.IsInstalled() is true.
	if config.AutoInstall && !msb.IsInstalled() {
		go func() {
			d.logger.Info("installing microsandbox runtime", "msb_home", config.MsbHome)
			if err := msb.EnsureInstalled(d.ctx); err != nil {
				d.logger.Error("microsandbox runtime install failed", "err", err)
				return
			}
			d.logger.Info("microsandbox runtime installed")
		}()
	}

	// Start the orphan reconciler once. It reaps driver-managed sandboxes that
	// Nomad no longer tracks (e.g. a task GC'd while the agent was down), which
	// RecoverTask alone cannot do since it is only called for tasks Nomad still
	// knows about.
	d.reconcileOnce.Do(func() {
		go d.reconcileLoop()
	})
	return nil
}

func (d *Driver) TaskConfigSchema() (*hclspec.Spec, error) { return taskConfigSpec, nil }

func (d *Driver) Capabilities() (*drivers.Capabilities, error) { return capabilities, nil }

func (d *Driver) Fingerprint(ctx context.Context) (<-chan *drivers.Fingerprint, error) {
	ch := make(chan *drivers.Fingerprint)
	go d.handleFingerprint(ctx, ch)
	return ch, nil
}

func (d *Driver) handleFingerprint(ctx context.Context, ch chan<- *drivers.Fingerprint) {
	defer close(ch)
	ticker := time.NewTimer(0)
	for {
		select {
		case <-ctx.Done():
			return
		case <-d.ctx.Done():
			return
		case <-ticker.C:
			ticker.Reset(fingerprintPeriod)
			ch <- d.buildFingerprint()
		}
	}
}

// buildFingerprint reports the driver healthy only when the node can actually
// run microVMs: the driver is enabled, /dev/kvm is present, and the
// microsandbox runtime is installed under MSB_HOME.
func (d *Driver) buildFingerprint() *drivers.Fingerprint {
	if !d.config.Enabled {
		return &drivers.Fingerprint{
			Health:            drivers.HealthStateUndetected,
			HealthDescription: "disabled",
		}
	}

	attrs := map[string]*structs.Attribute{}

	if _, err := os.Stat("/dev/kvm"); err != nil {
		return &drivers.Fingerprint{
			Attributes:        attrs,
			Health:            drivers.HealthStateUndetected,
			HealthDescription: "/dev/kvm not available",
		}
	}

	if !msb.IsInstalled() {
		return &drivers.Fingerprint{
			Attributes:        attrs,
			Health:            drivers.HealthStateUndetected,
			HealthDescription: "microsandbox runtime not installed in MSB_HOME",
		}
	}

	attrs["driver.microsandbox.sdk_version"] = structs.NewStringAttribute(msb.SDKVersion())
	if rv, err := msb.RuntimeVersion(); err == nil {
		attrs["driver.microsandbox.runtime_version"] = structs.NewStringAttribute(rv)
	}
	attrs["driver.microsandbox.msb_home"] = structs.NewStringAttribute(d.config.MsbHome)

	return &drivers.Fingerprint{
		Attributes:        attrs,
		Health:            drivers.HealthStateHealthy,
		HealthDescription: drivers.DriverHealthy,
	}
}

func (d *Driver) StartTask(cfg *drivers.TaskConfig) (*drivers.TaskHandle, *drivers.DriverNetwork, error) {
	if _, ok := d.tasks.Get(cfg.ID); ok {
		return nil, nil, fmt.Errorf("task with ID %q already started", cfg.ID)
	}

	var tc TaskConfig
	if err := cfg.DecodeDriverConfig(&tc); err != nil {
		return nil, nil, fmt.Errorf("failed to decode driver config: %w", err)
	}
	if tc.Image == "" {
		return nil, nil, errors.New("image is required")
	}

	name := sandboxName(cfg)
	cpus := d.resolveCPUs(&tc)
	mem := d.resolveMemoryMB(cfg, &tc)

	opts := []msb.SandboxOption{
		msb.WithImage(tc.Image),
		msb.WithCPUs(uint8(cpus)),
		msb.WithMemory(uint32(mem)),
		msb.WithEnv(taskEnv(cfg, &tc)),
		msb.WithLabels(taskLabels(cfg, &tc)),
		msb.WithDetached(),
		msb.WithNetwork(networkConfig(tc.Network)),
	}
	if tc.Workdir != "" {
		opts = append(opts, msb.WithWorkdir(tc.Workdir))
	}
	// NB: the workload command is NOT set as the image entrypoint — entrypoint
	// (PID 1) output goes to the VM console and is not captured. Instead we boot
	// a bare VM (which stays warm via the guest agent) and run the command as
	// the primary exec session below, which IS captured and forwardable.
	bindings, portMap, err := parsePorts(tc.Ports)
	if err != nil {
		return nil, nil, err
	}
	if len(bindings) > 0 {
		opts = append(opts, msb.WithPortBindings(bindings...))
	}
	if d.config.RegistryUser != "" {
		opts = append(opts, msb.WithRegistryAuth(msb.RegistryAuth{
			Username: d.config.RegistryUser,
			Password: d.config.RegistryPassword,
		}))
	}

	d.logger.Info("starting task", "task_id", cfg.ID, "sandbox", name, "image", tc.Image, "cpus", cpus, "memory_mb", mem)

	startCtx, cancel := context.WithTimeout(d.ctx, 5*time.Minute)
	defer cancel()

	sb, err := msb.CreateSandbox(startCtx, name, opts...)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create sandbox %q: %w", name, err)
	}
	// Detach so the microVM keeps running after we release this handle. From
	// here on the task is driven purely by name via msb.GetSandbox(name).
	if err := sb.Detach(startCtx); err != nil {
		// Best-effort cleanup of a sandbox we can't track.
		_ = sb.Kill(context.Background())
		_ = msb.RemoveSandbox(context.Background(), name)
		return nil, nil, fmt.Errorf("failed to detach sandbox %q: %w", name, err)
	}

	h := &taskHandle{
		logger:      d.logger,
		sandboxName: name,
		taskConfig:  cfg,
		procState:   drivers.TaskStateRunning,
		startedAt:   time.Now().Round(time.Millisecond),
		exitResult:  &drivers.ExitResult{},
	}

	handle := drivers.NewTaskHandle(taskHandleVersion)
	handle.Config = cfg
	state := &TaskState{
		TaskConfig:  cfg,
		SandboxName: name,
		StartedAt:   h.startedAt,
	}
	if err := handle.SetDriverState(state); err != nil {
		// We couldn't persist the handle; tear the orphan sandbox down.
		if sb, gerr := msb.GetSandbox(context.Background(), name); gerr == nil {
			_ = sb.Kill(context.Background())
		}
		_ = msb.RemoveSandbox(context.Background(), name)
		return nil, nil, fmt.Errorf("failed to set driver state: %w", err)
	}

	d.tasks.Set(cfg.ID, h)
	go h.run(d.ctx)
	if len(tc.Command) > 0 {
		go runPrimaryCommand(d.ctx, h, tc.Command, tc.StopOnExit)
	}

	var net *drivers.DriverNetwork
	if len(portMap) > 0 {
		net = &drivers.DriverNetwork{
			PortMap:       portMap,
			IP:            "127.0.0.1",
			AutoAdvertise: true,
		}
	}
	return handle, net, nil
}

func (d *Driver) RecoverTask(handle *drivers.TaskHandle) error {
	if handle == nil {
		return errors.New("handle cannot be nil")
	}
	if _, ok := d.tasks.Get(handle.Config.ID); ok {
		return nil
	}

	var ts TaskState
	if err := handle.GetDriverState(&ts); err != nil {
		return fmt.Errorf("failed to decode task state: %w", err)
	}

	h := &taskHandle{
		logger:      d.logger,
		sandboxName: ts.SandboxName,
		taskConfig:  ts.TaskConfig,
		startedAt:   ts.StartedAt,
		exitResult:  &drivers.ExitResult{},
	}

	// Re-query the on-disk sandbox record. If it's running/draining we resume
	// monitoring; otherwise the VM died while the agent was down — report it
	// exited and let Nomad reschedule (the git branch is the durable artifact).
	sbHandle, err := msb.GetSandbox(d.ctx, ts.SandboxName)
	switch {
	case err != nil && msb.IsKind(err, msb.ErrSandboxNotFound):
		h.procState = drivers.TaskStateExited
		h.completedAt = time.Now()
		h.exitResult.ExitCode = -1
		h.exitResult.Err = fmt.Errorf("sandbox %q not found on recovery", ts.SandboxName)
	case err != nil:
		return fmt.Errorf("failed to look up sandbox %q on recovery: %w", ts.SandboxName, err)
	case isRunning(sbHandle.Status()):
		h.procState = drivers.TaskStateRunning
		d.tasks.Set(ts.TaskConfig.ID, h)
		go h.run(d.ctx)
		go streamLogs(d.ctx, ts.SandboxName, ts.TaskConfig.StdoutPath, ts.TaskConfig.StderrPath, d.logger)
		return nil
	default:
		h.procState = drivers.TaskStateExited
		h.completedAt = time.Now()
	}

	d.tasks.Set(ts.TaskConfig.ID, h)
	return nil
}

// reconcileLoop periodically reaps orphaned sandboxes. The first pass is
// delayed by orphanGracePeriod so Nomad has finished calling RecoverTask for
// the tasks it still tracks before anything is treated as an orphan.
func (d *Driver) reconcileLoop() {
	timer := time.NewTimer(orphanGracePeriod)
	defer timer.Stop()
	for {
		select {
		case <-d.ctx.Done():
			return
		case <-timer.C:
			d.reconcileOrphans(d.ctx)
			timer.Reset(reconcilePeriod)
		}
	}
}

// reconcileOrphans lists every driver-managed sandbox and kills+removes any
// that this plugin no longer tracks and that is older than orphanGracePeriod.
// A sandbox is "driver-managed" iff it carries our nomad.alloc_id label, so
// sandboxes created by other tooling are left untouched.
func (d *Driver) reconcileOrphans(ctx context.Context) {
	if !msb.IsInstalled() {
		return
	}
	handles, err := msb.ListSandboxes(ctx)
	if err != nil {
		d.logger.Warn("orphan reconcile: list sandboxes failed", "err", err)
		return
	}
	tracked := d.tasks.SandboxNames()
	for _, h := range handles {
		name := h.Name()
		if tracked[name] {
			continue
		}
		cfg, err := h.Config()
		if err != nil || cfg == nil || cfg.Labels[labelAllocID] == "" {
			continue // not a driver-managed sandbox
		}
		// Don't reap a sandbox a concurrent StartTask created but hasn't yet
		// registered in the task store.
		if time.Since(h.CreatedAt()) < orphanGracePeriod {
			continue
		}
		d.logger.Info("reaping orphan sandbox", "sandbox", name, "alloc_id", cfg.Labels[labelAllocID])
		if err := h.Kill(ctx); err != nil && !msb.IsKind(err, msb.ErrSandboxNotFound) {
			d.logger.Warn("orphan reconcile: kill failed", "sandbox", name, "err", err)
		}
		if err := msb.RemoveSandbox(ctx, name); err != nil && !msb.IsKind(err, msb.ErrSandboxNotFound) {
			d.logger.Warn("orphan reconcile: remove failed", "sandbox", name, "err", err)
		}
	}
}

func (d *Driver) WaitTask(ctx context.Context, taskID string) (<-chan *drivers.ExitResult, error) {
	handle, ok := d.tasks.Get(taskID)
	if !ok {
		return nil, drivers.ErrTaskNotFound
	}
	ch := make(chan *drivers.ExitResult)
	go d.handleWait(ctx, handle, ch)
	return ch, nil
}

func (d *Driver) handleWait(ctx context.Context, handle *taskHandle, ch chan *drivers.ExitResult) {
	defer close(ch)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-d.ctx.Done():
			return
		case <-ticker.C:
			handle.stateLock.RLock()
			state := handle.procState
			result := handle.exitResult
			handle.stateLock.RUnlock()
			if state == drivers.TaskStateExited || state == drivers.TaskStateUnknown {
				ch <- result
				return
			}
		}
	}
}

func (d *Driver) StopTask(taskID string, timeout time.Duration, signal string) error {
	handle, ok := d.tasks.Get(taskID)
	if !ok {
		return drivers.ErrTaskNotFound
	}
	sb, err := msb.GetSandbox(d.ctx, handle.sandboxName)
	if err != nil {
		if msb.IsKind(err, msb.ErrSandboxNotFound) {
			return nil // already gone
		}
		return fmt.Errorf("failed to look up sandbox %q: %w", handle.sandboxName, err)
	}
	if err := sb.Stop(d.ctx, msb.WithStopTimeout(timeout)); err != nil {
		if msb.IsKind(err, msb.ErrSandboxNotFound) {
			return nil
		}
		return fmt.Errorf("failed to stop sandbox %q: %w", handle.sandboxName, err)
	}
	return nil
}

func (d *Driver) DestroyTask(taskID string, force bool) error {
	handle, ok := d.tasks.Get(taskID)
	if !ok {
		return drivers.ErrTaskNotFound
	}
	if handle.IsRunning() && !force {
		return errors.New("cannot destroy running task")
	}

	ctx := context.Background()
	if handle.IsRunning() {
		if sb, err := msb.GetSandbox(ctx, handle.sandboxName); err == nil {
			if err := sb.Kill(ctx); err != nil && !msb.IsKind(err, msb.ErrSandboxNotFound) {
				handle.logger.Error("failed to kill sandbox on destroy", "sandbox", handle.sandboxName, "err", err)
			}
		}
	}
	if err := msb.RemoveSandbox(ctx, handle.sandboxName); err != nil &&
		!msb.IsKind(err, msb.ErrSandboxNotFound) {
		handle.logger.Error("failed to remove sandbox on destroy", "sandbox", handle.sandboxName, "err", err)
	}

	d.tasks.Delete(taskID)
	return nil
}

func (d *Driver) InspectTask(taskID string) (*drivers.TaskStatus, error) {
	handle, ok := d.tasks.Get(taskID)
	if !ok {
		return nil, drivers.ErrTaskNotFound
	}
	return handle.TaskStatus(), nil
}

func (d *Driver) TaskStats(ctx context.Context, taskID string, interval time.Duration) (<-chan *drivers.TaskResourceUsage, error) {
	handle, ok := d.tasks.Get(taskID)
	if !ok {
		return nil, drivers.ErrTaskNotFound
	}
	ch := make(chan *drivers.TaskResourceUsage)
	go d.handleStats(ctx, handle, interval, ch)
	return ch, nil
}

func (d *Driver) handleStats(ctx context.Context, handle *taskHandle, interval time.Duration, ch chan *drivers.TaskResourceUsage) {
	defer close(ch)
	ticker := time.NewTimer(0)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-d.ctx.Done():
			return
		case <-ticker.C:
			ticker.Reset(interval)
			usage := d.sampleStats(ctx, handle)
			if usage == nil {
				continue
			}
			select {
			case ch <- usage:
			case <-ctx.Done():
				return
			}
		}
	}
}

func (d *Driver) sampleStats(ctx context.Context, handle *taskHandle) *drivers.TaskResourceUsage {
	sb, err := msb.GetSandbox(ctx, handle.sandboxName)
	if err != nil {
		return nil
	}
	m, err := sb.Metrics(ctx)
	if err != nil {
		return nil
	}
	ts := time.Now().UTC().UnixNano()
	return &drivers.TaskResourceUsage{
		ResourceUsage: &drivers.ResourceUsage{
			MemoryStats: &drivers.MemoryStats{
				RSS:      m.MemoryBytes,
				Measured: []string{"RSS"},
			},
			CpuStats: &drivers.CpuStats{
				Percent:  m.CPUPercent,
				Measured: []string{"Percent"},
			},
		},
		Timestamp: ts,
	}
}

func (d *Driver) TaskEvents(ctx context.Context) (<-chan *drivers.TaskEvent, error) {
	return d.eventer.TaskEvents(ctx)
}

// SignalTask is unsupported (Capabilities.SendSignals is false). Returning nil
// keeps Nomad from treating an unrequested signal as an error.
func (d *Driver) SignalTask(taskID string, signal string) error {
	if _, ok := d.tasks.Get(taskID); !ok {
		return drivers.ErrTaskNotFound
	}
	return nil
}

func (d *Driver) ExecTask(taskID string, cmd []string, timeout time.Duration) (*drivers.ExecTaskResult, error) {
	handle, ok := d.tasks.Get(taskID)
	if !ok {
		return nil, drivers.ErrTaskNotFound
	}
	if len(cmd) == 0 {
		return nil, errors.New("command is empty")
	}

	ctx := context.Background()
	sbHandle, err := msb.GetSandbox(ctx, handle.sandboxName)
	if err != nil {
		return nil, fmt.Errorf("failed to look up sandbox %q: %w", handle.sandboxName, err)
	}
	sb, err := sbHandle.Connect(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to sandbox %q: %w", handle.sandboxName, err)
	}
	defer sb.Detach(ctx)

	var execOpts []msb.ExecOption
	if timeout > 0 {
		execOpts = append(execOpts, msb.WithExecTimeout(timeout))
	}
	out, err := sb.Exec(ctx, cmd[0], cmd[1:], execOpts...)
	if err != nil {
		return nil, fmt.Errorf("exec failed: %w", err)
	}
	return &drivers.ExecTaskResult{
		Stdout:     out.StdoutBytes(),
		Stderr:     out.StderrBytes(),
		ExitResult: &drivers.ExitResult{ExitCode: out.ExitCode()},
	}, nil
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

// sandboxName derives a stable, valid (<=128 byte) sandbox name from the task.
func sandboxName(cfg *drivers.TaskConfig) string {
	raw := fmt.Sprintf("nomad-%s-%s", cfg.AllocID, cfg.Name)
	raw = sandboxNameInvalid.ReplaceAllString(raw, "-")
	if len(raw) > 128 {
		raw = raw[:128]
	}
	return raw
}

func (d *Driver) resolveCPUs(tc *TaskConfig) int {
	if tc.CPUs > 0 {
		return tc.CPUs
	}
	return d.config.DefaultCPUs
}

func (d *Driver) resolveMemoryMB(cfg *drivers.TaskConfig, tc *TaskConfig) int {
	if tc.Memory > 0 {
		return tc.Memory
	}
	if cfg.Resources != nil && cfg.Resources.NomadResources != nil {
		if mb := cfg.Resources.NomadResources.Memory.MemoryMB; mb > 0 {
			return int(mb)
		}
	}
	return d.config.DefaultMemoryMB
}

// taskEnv merges Nomad's task environment with any config-level env overrides.
func taskEnv(cfg *drivers.TaskConfig, tc *TaskConfig) map[string]string {
	env := map[string]string{}
	for k, v := range cfg.Env {
		env[k] = v
	}
	for _, m := range tc.Env {
		for k, v := range m {
			env[k] = v
		}
	}
	return env
}

// taskLabels builds the sandbox labels: the nomad.* identity labels (used for
// recovery/reconciliation) plus any operator-provided labels.
func taskLabels(cfg *drivers.TaskConfig, tc *TaskConfig) map[string]string {
	labels := map[string]string{
		labelAllocID:  cfg.AllocID,
		labelTaskName: cfg.Name,
		labelTaskID:   cfg.ID,
	}
	for _, m := range tc.Labels {
		for k, v := range m {
			labels[k] = v
		}
	}
	return labels
}

// parsePorts turns "hostPort:guestPort" strings into SDK port bindings (bound
// to loopback) and a Nomad DriverNetwork port map keyed by guest port.
func parsePorts(ports []string) ([]msb.PortBinding, map[string]int, error) {
	if len(ports) == 0 {
		return nil, nil, nil
	}
	bindings := make([]msb.PortBinding, 0, len(ports))
	portMap := make(map[string]int, len(ports))
	for _, p := range ports {
		parts := strings.SplitN(p, ":", 2)
		if len(parts) != 2 {
			return nil, nil, fmt.Errorf("invalid port %q, want hostPort:guestPort", p)
		}
		host, err := parsePort(parts[0])
		if err != nil {
			return nil, nil, fmt.Errorf("invalid host port in %q: %w", p, err)
		}
		guest, err := parsePort(parts[1])
		if err != nil {
			return nil, nil, fmt.Errorf("invalid guest port in %q: %w", p, err)
		}
		bindings = append(bindings, msb.PortBinding{
			Bind:      "127.0.0.1",
			HostPort:  host,
			GuestPort: guest,
			Protocol:  msb.PortProtocolTCP,
		})
		portMap[parts[1]] = int(host)
	}
	return bindings, portMap, nil
}

func parsePort(s string) (uint16, error) {
	var v int
	if _, err := fmt.Sscanf(strings.TrimSpace(s), "%d", &v); err != nil {
		return 0, err
	}
	if v < 1 || v > 65535 {
		return 0, fmt.Errorf("port %d out of range", v)
	}
	return uint16(v), nil
}

// networkConfig maps the task's network preset string to an SDK NetworkConfig.
func networkConfig(preset string) *msb.NetworkConfig {
	switch strings.ToLower(strings.TrimSpace(preset)) {
	case "", "public-only":
		return msb.NetworkPolicy.PublicOnly()
	case "allow-all":
		return msb.NetworkPolicy.AllowAll()
	case "none":
		return msb.NetworkPolicy.None()
	case "non-local":
		return msb.NetworkPolicy.NonLocal()
	default:
		return msb.NetworkPolicy.PublicOnly()
	}
}

func isRunning(status msb.SandboxStatus) bool {
	return status == msb.SandboxStatusRunning || status == msb.SandboxStatusDraining
}
