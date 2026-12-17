package microsandbox

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/nomad/drivers/shared/eventer"
	"github.com/hashicorp/nomad/plugins/base"
	"github.com/hashicorp/nomad/plugins/drivers"
	"github.com/hashicorp/nomad/plugins/drivers/fsisolation"
	"github.com/hashicorp/nomad/plugins/shared/hclspec"
	"github.com/hashicorp/nomad/plugins/shared/structs"
	"golang.org/x/sys/unix"

	msb "github.com/superradcompany/microsandbox/sdk/go"
)

const (
	pluginName    = "microsandbox"
	pluginVersion = "v0.3.1"

	fingerprintPeriod = 30 * time.Second

	// taskHandleVersion is the version of the persisted TaskState schema. Bump
	// it if TaskState changes in an incompatible way.
	taskHandleVersion = 2

	// Correlate the VM with its allocation in msb inspect.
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

	// configSpec validates the `plugin "nomad-driver-microsandbox" { config { ... } }` block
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
		// present. Pre-provision the runtime for offline clients.
		"auto_install": hclspec.NewDefault(
			hclspec.NewAttr("auto_install", "bool", false),
			hclspec.NewLiteral("false"),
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
		"command": hclspec.NewAttr("command", "list(string)", true),

		"registry_user":     hclspec.NewAttr("registry_user", "string", false),
		"registry_password": hclspec.NewAttr("registry_password", "string", false),
		"host_tcp_ports":    hclspec.NewAttr("host_tcp_ports", "list(number)", false),

		// Only the child named by the guest destination is shared with the VM.
		"shared_subdirs": hclspec.NewAttr("shared_subdirs", "bool", false),
		"owned_mounts":   hclspec.NewAttr("owned_mounts", "list(string)", false),
		"stop_on_exit": hclspec.NewDefault(
			hclspec.NewAttr("stop_on_exit", "bool", false),
			hclspec.NewLiteral("true"),
		),
		// env: extra environment variables merged on top of Nomad's task env.
		"env": hclspec.NewAttr("env", "list(map(string))", false),
		// labels: extra sandbox labels (merged with the nomad.* labels).
		"labels": hclspec.NewAttr("labels", "list(map(string))", false),
		// ports: "hostPort:guestPort" strings, published on the host loopback
		// for a same-host proxy or service check.
		"ports": hclspec.NewAttr("ports", "list(string)", false),
		// network: one of public-only (default), allow-all, none, non-local.
		"network": hclspec.NewDefault(
			hclspec.NewAttr("network", "string", false),
			hclspec.NewLiteral(`"public-only"`),
		),
	})

	capabilities = &drivers.Capabilities{
		SendSignals: true,
		Exec:        true,
		FSIsolation: fsisolation.Image,
		// The cluster runs host networking; the microVM gets its own stack but
		// publishes ports onto the host. Advertise host + none.
		NetIsolationModes: []drivers.NetIsolationMode{
			drivers.NetIsolationModeHost,
			drivers.NetIsolationModeNone,
		},
		MountConfigs: drivers.MountConfigSupportAll,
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
	OwnedMounts []string            `codec:"owned_mounts"`
	Image       string              `codec:"image"`
	CPUs        int                 `codec:"cpus"`
	Memory      int                 `codec:"memory"` // MiB
	Workdir     string              `codec:"workdir"`
	Command     []string            `codec:"command"`
	StopOnExit  bool                `codec:"stop_on_exit"`
	Env         []map[string]string `codec:"env"`
	Labels      []map[string]string `codec:"labels"`
	Ports       []string            `codec:"ports"`
	Network     string              `codec:"network"`

	RegistryUser     string `codec:"registry_user"`
	RegistryPassword string `codec:"registry_password"`
	HostTCPPorts     []int  `codec:"host_tcp_ports"`
	SharedSubdirs    bool   `codec:"shared_subdirs"`
}

// TaskState survives driver and agent restarts. A VM name alone cannot
// identify the process Nomad started or distinguish a replacement VM.
type TaskState struct {
	SandboxName string
	SandboxID   string
	JobID       string
	StopOnExit  bool
	StartedAt   time.Time
}

// Driver is the microsandbox task driver plugin.
type Driver struct {
	eventer        *eventer.Eventer
	config         *Config
	tasks          *taskStore
	ctx            context.Context
	signalShutdown context.CancelFunc
	logger         hclog.Logger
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

func (d *Driver) Shutdown(context.Context) error {
	d.signalShutdown()
	return nil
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

	if err := os.Setenv("HOME", config.MsbHome); err != nil {
		return fmt.Errorf("failed to set HOME: %w", err)
	}
	if err := os.Setenv("MSB_HOME", config.MsbHome); err != nil {
		return fmt.Errorf("failed to set MSB_HOME: %w", err)
	}

	if config.Enabled && config.AutoInstall {
		if _, err := msb.EnsureRuntime(d.ctx, msb.RuntimeConfig{}, msb.InstallOptions{}); err != nil {
			return fmt.Errorf("provision microsandbox: %w", err)
		}
	}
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
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-d.ctx.Done():
			return
		case <-ticker.C:
			ticker.Reset(fingerprintPeriod)
			select {
			case ch <- d.buildFingerprint():
			case <-ctx.Done():
				return
			case <-d.ctx.Done():
				return
			}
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

	if err := unix.Access("/dev/kvm", unix.R_OK|unix.W_OK); err != nil {
		return &drivers.Fingerprint{
			Attributes:        attrs,
			Health:            drivers.HealthStateUndetected,
			HealthDescription: "/dev/kvm not available",
		}
	}

	if _, err := msb.ResolveRuntime(msb.RuntimeConfig{}); err != nil {
		return &drivers.Fingerprint{
			Attributes:        attrs,
			Health:            drivers.HealthStateUndetected,
			HealthDescription: err.Error(),
		}
	}

	if os.Geteuid() != 0 {
		attrs["driver.microsandbox.shared_subdirs"] = structs.NewBoolAttribute(true)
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

	if len(tc.Command) == 0 || tc.Command[0] == "" {
		return nil, nil, errors.New("command is required")
	}
	if tc.CPUs < 0 || tc.Memory < 0 || cpus < 1 || cpus > 255 || mem < 1 || uint64(mem) > 1<<32-1 {
		return nil, nil, fmt.Errorf("invalid sandbox resources: %d CPUs, %d MiB", cpus, mem)
	}
	network, err := networkConfig(tc.Network, tc.HostTCPPorts...)
	if err != nil {
		return nil, nil, err
	}
	mounts, err := volumeMounts(cfg.Mounts, tc.OwnedMounts, cfg.User)
	if err != nil {
		return nil, nil, err
	}
	if tc.SharedSubdirs {
		if os.Geteuid() == 0 {
			return nil, nil, errors.New("shared_subdirs requires a non-root driver running as the checkout owner")
		}
		if err := shareSubdirs(mounts, os.Geteuid()); err != nil {
			return nil, nil, err
		}
	}
	opts := []msb.SandboxOption{
		msb.WithImage(tc.Image),
		msb.WithCPUs(uint8(cpus)),
		msb.WithMemory(uint32(mem)),
		msb.WithEnv(taskEnv(cfg, &tc)),
		msb.WithLabels(taskLabels(cfg, &tc)),
		msb.WithDetached(),
		msb.WithNetwork(network),
		msb.WithMounts(mounts),
	}
	if tc.Workdir != "" {
		opts = append(opts, msb.WithWorkdir(tc.Workdir))
	}
	if cfg.User != "" {
		opts = append(opts, msb.WithUser(cfg.User))
	}
	bindings, portMap, err := parsePorts(tc.Ports)
	if err != nil {
		return nil, nil, err
	}
	if len(bindings) > 0 {
		opts = append(opts, msb.WithPortBindings(bindings...))
	}
	user, password := d.config.RegistryUser, d.config.RegistryPassword
	if tc.RegistryUser != "" || tc.RegistryPassword != "" {
		if tc.RegistryUser == "" || tc.RegistryPassword == "" {
			return nil, nil, errors.New("task registry credentials require both registry_user and registry_password")
		}
		user, password = tc.RegistryUser, tc.RegistryPassword
	}
	if user != "" {
		opts = append(opts, msb.WithRegistryAuth(msb.RegistryAuth{Username: user, Password: password}))
	}

	d.logger.Info("starting task", "task_id", cfg.ID, "sandbox", name, "image", tc.Image, "cpus", cpus, "memory_mb", mem)

	startCtx, cancel := context.WithTimeout(d.ctx, 5*time.Minute)
	defer cancel()

	sb, err := msb.CreateSandbox(startCtx, name, opts...)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create sandbox %q: %w", name, err)
	}
	// WithDetached keeps the VM alive after Close. The primary process must
	// be detached separately, otherwise the runtime kills it on disconnect.
	defer sb.Close()
	committed := false
	defer func() {
		if !committed {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := sb.Destroy(ctx, msb.WithDestroyForce()); err != nil {
				d.logger.Error("start rollback failed", "sandbox", name, "err", err)
			}
		}
	}()
	job, err := sb.ExecDetached(startCtx, tc.Command[0], tc.Command[1:], msb.WithExecStdinNull())
	if err != nil {
		return nil, nil, fmt.Errorf("start guest command: %w", err)
	}
	defer job.Close()
	state := TaskState{
		SandboxName: name, SandboxID: sb.ID(), JobID: job.ID(),
		StopOnExit: tc.StopOnExit, StartedAt: time.Now().Round(time.Millisecond),
	}
	handle := drivers.NewTaskHandle(taskHandleVersion)
	handle.Config = cfg
	if err := handle.SetDriverState(&state); err != nil {
		return nil, nil, err
	}
	logsDone, err := d.followLogs(cfg, state)
	if err != nil {
		return nil, nil, err
	}
	d.track(cfg, state, logsDone)
	committed = true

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
	if handle == nil || handle.Config == nil {
		return errors.New("missing task handle")
	}
	if _, ok := d.tasks.Get(handle.Config.ID); ok {
		return nil
	}
	if handle.Version != taskHandleVersion {
		return fmt.Errorf("cannot recover driver state version %d", handle.Version)
	}
	var state TaskState
	if err := handle.GetDriverState(&state); err != nil {
		return err
	}
	if state.JobID == "" || state.SandboxID == "" || state.SandboxName == "" {
		return errors.New("incomplete task identity")
	}
	d.track(handle.Config, state, nil)
	return nil
}

func (d *Driver) track(cfg *drivers.TaskConfig, state TaskState, logsDone <-chan struct{}) {
	h := &taskHandle{
		TaskState: state, taskConfig: cfg, logger: d.logger.Named(cfg.Name),
		logsDone: logsDone, done: make(chan struct{}), jobDone: make(chan struct{}),
	}
	d.tasks.Set(cfg.ID, h)
	go h.run(d.ctx)
}

func (d *Driver) WaitTask(ctx context.Context, taskID string) (<-chan *drivers.ExitResult, error) {
	h, ok := d.tasks.Get(taskID)
	if !ok {
		return nil, drivers.ErrTaskNotFound
	}
	ch := make(chan *drivers.ExitResult, 1)
	go func() {
		defer close(ch)
		select {
		case <-ctx.Done():
		case <-d.ctx.Done():
		case <-h.done:
			ch <- h.result
		}
	}()
	return ch, nil
}

func (d *Driver) StopTask(id string, timeout time.Duration, signal string) error {
	h, ok := d.tasks.Get(id)
	if !ok {
		return drivers.ErrTaskNotFound
	}
	if !h.IsRunning() {
		return nil
	}
	sb, err := h.sandbox(d.ctx)
	if msb.IsKind(err, msb.ErrSandboxNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	defer sb.Close()
	if signal == "" {
		signal = "SIGTERM"
	}
	if timeout > 0 {
		ctx, cancel := context.WithTimeout(d.ctx, timeout)
		defer cancel()
		if err := signalJob(ctx, sb, h.JobID, signal); err == nil {
			select {
			case <-h.jobDone:
				if !h.StopOnExit {
					return sb.Stop(d.ctx, msb.WithStopTimeout(timeout))
				}
				return nil
			case <-h.done:
				return nil
			case <-ctx.Done():
			}
		} else {
			h.logger.Warn("guest signal failed", "err", err)
		}
	}
	return sb.Kill(d.ctx)
}

func (d *Driver) DestroyTask(id string, force bool) error {
	h, ok := d.tasks.Get(id)
	if !ok {
		return drivers.ErrTaskNotFound
	}
	if h.IsRunning() && !force {
		return errors.New("cannot destroy running task")
	}
	sb, err := h.sandbox(d.ctx)
	if err == nil {
		defer sb.Close()
		err = sb.Destroy(d.ctx, msb.WithDestroyForce())
	}
	if err != nil && !msb.IsKind(err, msb.ErrSandboxNotFound) {
		return err
	}
	d.tasks.Delete(id)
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
	sb, err := handle.sandbox(ctx)
	if err != nil {
		return nil
	}
	defer sb.Close()
	m, err := sb.Metrics(ctx)
	if err != nil {
		return nil
	}
	rss := m.MemoryBytes
	if m.MemoryHostResidentBytes != nil {
		rss = *m.MemoryHostResidentBytes
	}
	ts := time.Now().UTC().UnixNano()
	return &drivers.TaskResourceUsage{
		ResourceUsage: &drivers.ResourceUsage{
			MemoryStats: &drivers.MemoryStats{
				RSS:      rss,
				Usage:    m.MemoryBytes,
				Measured: []string{"RSS", "Usage"},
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

func signalJob(ctx context.Context, sb *msb.Sandbox, jobID, signal string) error {
	sig := unix.SignalNum(strings.ToUpper(signal))
	if sig == 0 {
		return fmt.Errorf("unsupported signal %q", signal)
	}
	job, err := sb.GetJob(ctx, jobID)
	if err != nil {
		return err
	}
	defer job.Close()
	return job.Signal(ctx, int(sig))
}

func (d *Driver) SignalTask(id, signal string) error {
	h, ok := d.tasks.Get(id)
	if !ok {
		return drivers.ErrTaskNotFound
	}
	sb, err := h.sandbox(d.ctx)
	if err != nil {
		return err
	}
	defer sb.Close()
	return signalJob(d.ctx, sb, h.JobID, signal)
}

func (d *Driver) ExecTask(taskID string, cmd []string, timeout time.Duration) (*drivers.ExecTaskResult, error) {
	handle, ok := d.tasks.Get(taskID)
	if !ok {
		return nil, drivers.ErrTaskNotFound
	}
	if len(cmd) == 0 {
		return nil, errors.New("command is empty")
	}

	ctx := d.ctx
	sb, err := handle.sandbox(ctx)
	if err != nil {
		return nil, err
	}
	defer sb.Close()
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

// Identity labels are reserved even if a job supplies the same keys.
func taskLabels(cfg *drivers.TaskConfig, tc *TaskConfig) map[string]string {
	labels := map[string]string{}
	for _, m := range tc.Labels {
		for k, v := range m {
			labels[k] = v
		}
	}
	labels[labelAllocID], labels[labelTaskName], labels[labelTaskID] = cfg.AllocID, cfg.Name, cfg.ID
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
	v, err := strconv.Atoi(strings.TrimSpace(s))
	if err != nil {
		return 0, err
	}
	if v < 1 || v > 65535 {
		return 0, fmt.Errorf("port %d out of range", v)
	}
	return uint16(v), nil
}

// networkConfig maps the task's network preset string to an SDK NetworkConfig.
func networkConfig(preset string, ports ...int) (*msb.NetworkConfig, error) {
	if len(ports) > 0 && preset != "public-only" && preset != "" {
		return nil, errors.New("host_tcp_ports requires public-only networking")
	}
	switch strings.ToLower(strings.TrimSpace(preset)) {
	case "", "public-only":
		policy := msb.NetworkPolicy.FromProfiles(msb.NetworkProfilePublic)
		for _, port := range ports {
			if port < 1 || port > 65535 {
				return nil, fmt.Errorf("invalid host TCP port %d", port)
			}
			policy.Rules = append(policy.Rules, msb.PolicyRule{Action: msb.PolicyActionAllow, Direction: msb.PolicyDirectionEgress, Destination: "host", Protocol: msb.PolicyProtocolTCP, Port: strconv.Itoa(port)})
		}
		return policy, nil
	case "allow-all":
		return msb.NetworkPolicy.AllowAll(), nil
	case "none":
		return msb.NetworkPolicy.None(), nil
	case "non-local":
		return msb.NetworkPolicy.FromProfiles(msb.NetworkProfilePublic, msb.NetworkProfilePrivate), nil
	default:
		return nil, fmt.Errorf("unknown network preset %q", preset)
	}
}

// Only the client can supply host paths through resolved Nomad volume claims.
func volumeMounts(mounts []*drivers.MountConfig, owned []string, user string) (map[string]msb.MountConfig, error) {
	out := make(map[string]msb.MountConfig, len(mounts))
	for _, m := range mounts {
		if m == nil || !filepath.IsAbs(m.HostPath) || !filepath.IsAbs(m.TaskPath) || filepath.Clean(m.TaskPath) != m.TaskPath || m.TaskPath == "/" {
			return nil, errors.New("expected an absolute host path and a clean absolute guest mount below /")
		}
		if m.SELinuxLabel != "" || (m.PropagationMode != "" && m.PropagationMode != "private") {
			return nil, fmt.Errorf("unsupported mount propagation or SELinux label on %q", m.TaskPath)
		}
		if _, ok := out[m.TaskPath]; ok {
			return nil, fmt.Errorf("duplicate mount destination %q", m.TaskPath)
		}
		out[m.TaskPath] = msb.Mount.Bind(m.HostPath, msb.MountOptions{Readonly: m.Readonly})
	}
	// Virtiofs presents host-created files as nobody by default. Set an
	// explicit fallback for selected guest volumes without chowning the host.
	for _, dest := range owned {
		mount, ok := out[dest]
		if !ok {
			return nil, fmt.Errorf("owned_mounts: %q is not a volume destination", dest)
		}
		uid, gid, _ := strings.Cut(user, ":")
		u, uerr := strconv.ParseUint(uid, 10, 32)
		g, gerr := strconv.ParseUint(gid, 10, 32)
		if uerr != nil || gerr != nil {
			return nil, errors.New("owned_mounts requires a numeric task user in UID:GID form")
		}
		mount.Owner = &msb.MountOwner{UID: uint32(u), GID: uint32(g)}
		out[dest] = mount
	}
	return out, nil
}

// Each mount selects one existing child of its Nomad volume. Only the host
// provisioner may write the parent. Guests never receive the parent itself.
func shareSubdirs(mounts map[string]msb.MountConfig, uid int) error {
	if len(mounts) == 0 {
		return errors.New("shared_subdirs requires a volume")
	}
	for dest, mount := range mounts {
		if mount.Owner != nil {
			return fmt.Errorf("shared_subdirs conflicts with owned_mounts for %q", dest)
		}
		name := filepath.Base(dest)
		if !sharedName.MatchString(name) {
			return fmt.Errorf("invalid shared subdirectory name %q", name)
		}
		path := filepath.Join(mount.Bind, name)
		var st unix.Stat_t
		if err := unix.Lstat(path, &st); err != nil {
			return fmt.Errorf("shared subdirectory %q: %w", name, err)
		}
		if st.Mode&unix.S_IFMT != unix.S_IFDIR || int(st.Uid) != uid {
			return fmt.Errorf("expected a driver-owned directory at %q", path)
		}
		mount.Bind = path
		mount.StatVirtualization = msb.StatVirtualizationOff
		mounts[dest] = mount
	}
	return nil
}

var sharedName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

func isRunning(status msb.SandboxStatus) bool {
	return status == msb.SandboxStatusRunning || status == msb.SandboxStatusDraining
}
