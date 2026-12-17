# Microsandbox task driver for Nomad

This experimental [fork of James Corbett's driver](https://github.com/jamescorbett/nomad-driver-microsandbox) runs one OCI image per KVM microVM. It targets **Nomad 2.1.1** and **Microsandbox 0.8.5** on Linux amd64. Keep existing allocations on their original driver until they finish. This fork changes the persisted task handle and cannot recover version 1 handles.

## What survives a restart

Nomad holds the VM identity and the ID of the [managed guest job](https://github.com/superradcompany/microsandbox/blob/7970ea4c878d51ee42b2b266bcf5702b72135112/sdk/go/core/jobs.go). The driver detaches both. When a plugin or agent restarts, it looks up the same VM, verifies its identity and waits on the same guest job. The guest runs its command directly. No init wrapper or guest-side orchestration API is required.

The application owns its own interactive sessions. Interactive `nomad alloc exec` connections are separate, transient sessions. Replacing an allocation or losing its host ends live processes. Use a Nomad volume for data that needs to survive replacement.

## Client setup

Use a dedicated lab client with writable KVM access, a C compiler for the build and Go 1.26.8 or newer. The Nomad dependency uses the Go pseudo-version for [the 2.1.1 release commit](https://github.com/hashicorp/nomad/commit/d0f21042997689c7690421ede8849be694e2ce46). The Go SDK embeds its native library. Provision the matching [0.8.5 runtime and firmware](https://github.com/superradcompany/microsandbox/releases/tag/v0.8.5) separately. Verify the release checksums and the runtime's shared libraries on the target host.

Build with `make build-native` on a compatible Linux system. Put `nomad-driver-microsandbox` in the client's plugin directory. Use a persistent, dedicated, client-owned `msb_home` with protected ancestors. The lab used `bin/msb`, `bin/msb-metrics` and `lib/libkrunfw.so.5` under this directory. If paths differ, set `MSB_PATH` and `MSB_LIBKRUNFW_PATH` in the client environment. Check `msb --version` separately because SDK runtime discovery can reuse an existing installation.

```hcl
plugin "nomad-driver-microsandbox" {
  config {
    msb_home     = "/opt/microsandbox"
    auto_install = false
  }
}

client {
  host_network "loopback" {
    cidr = "127.0.0.1/32"
  }
}

telemetry {
  publish_allocation_metrics = true
}
```

Merge these settings with the client configuration. Include `microsandbox` in any driver allowlist. Restart the lab agent and check `nomad node status -self -verbose`. Configure the service manager to preserve detached VM and log processes across agent restarts. Stopping an entire service cgroup can terminate all three.

## Task contract

```hcl
task "worker" {
  driver = "microsandbox"
  user   = "1100:1100"

  config {
    image   = "busybox:1.37.0"
    command = ["/bin/sh", "-ec", "id"]
    cpus    = 1
    memory  = 512
    network = "none"
  }

  resources {
    cpu    = 500
    memory = 640
  }
}
```

- Supply an image and a nonempty command array. Pin production images by digest. The command runs as the configured guest user. Specify both UID and GID when the image lacks a matching account.
- `stop_on_exit` defaults to true. The task reports the application exit code. Setting it to false leaves the VM available after the application exits. Nomad stop signals the process group, with SIGTERM as the default and forced termination after the grace period.
- Reserve guest memory plus measured VM overhead in Nomad. The guest `memory` setting is in MiB and defaults to the Nomad reservation. Set `cpus` explicitly for more than one vCPU. The driver reports guest memory usage, host resident memory when available, and CPU percent. Nomad collects these when allocation metrics are enabled.
- Network presets are `public-only` (default), `non-local` (public and private profiles), `none` and `allow-all`. Ports use `host:guest` TCP pairs on host loopback. Reserve each host port in the group's host network and use `${NOMAD_HOST_PORT_label}`. A proxy must share the node and be able to reach its loopback.
- With `public-only`, optional `host_tcp_ports = [8935]` adds just the listed TCP ports on the host gateway. Reach them via `host.microsandbox.internal`. Only allow trusted jobs to select these ports.
- For private images, supply `registry_user` and `registry_password` together in the task driver config using Nomad secret references. This pair overrides client defaults for the pull. Keep credentials out of task environment variables, which are forwarded to the guest.
- Use Nomad group volumes and task `volume_mount` blocks. The driver translates resolved claims to guest bind mounts and honors read-only access. Use clean absolute guest destinations and private propagation. SELinux relabeling and shared propagation are unsupported. Nomad allocation directories, artifacts and secrets are not automatically mounted into the guest.
- For a dedicated non-root home, set `owned_mounts = ["/home/worker"]` and `user = "1100:1100"` on a task with a claim mounted at that destination. The list is opt-in. Virtiofs otherwise presented a 0700 directory owned by 1100 on the client as UID and GID 65534 inside the guest. The SDK projects a fallback owner for host-created files without changing host ownership. Files with guest metadata retain their recorded owner. Only use this setting on volumes dedicated to that guest user.
- The driver launches two runtime log followers per task, one per stream, using `msb logs --job`. They keep the Nomad log pipes open across plugin restarts and exit with the guest job. Interactive exec output stays separate. A follower killed independently is not automatically replaced.
- Restrict job submission to trusted operators. These tests cover routine recovery on one node. They do not establish safety for hostile workloads, enforce network policy outside the guest or demonstrate host failover.

## Shared workspace directories

Set `shared_subdirs = true` in the task's driver config to expose exactly one existing directory per Nomad volume. For example, given a host claim at `/srv/guests` and a guest destination of `/workspace/sandboxes/abc`, the VM gets `/srv/guests/abc`. The final destination component is the selector. Use a lowercase letter or digit followed by up to 63 lowercase letters, digits, underscores or hyphens. The driver rejects missing paths, files, symlinks, other users' directories and `owned_mounts` overrides.

Use a dedicated non-root Nomad client and a private volume root under trusted administration. Keep the parent and all ancestors protected against renames and symlink substitution for the lifetime of the client. The driver checks the child with lstat before handing a path to Microsandbox. The host provisioner is trusted. A guest has no mount of the parent. Only allow trusted submissions and dispatchers to choose child names. The selector grants access to an existing directory and does not enforce tenant identity or exclusive leases.

This mode disables the guest metadata overlay for the selected directory. Match the VM's workload UID/GID to the driver and workspace owner. A root driver would leave guest-created files owned by root on the host and is refused. Use the following placement constraint to exclude older clients and root drivers.

```hcl
constraint {
  attribute = "${attr.driver.microsandbox.shared_subdirs}"
  value     = "true"
}
```

In an isolated Nomad 2.1.1 lab with Microsandbox 0.8.5, UID 1100 on both sides could read, write and rename files, edit Git metadata, make executable files and create a relative symlink. A second guest saw only its own checkout. The first checkout and its agent sessions survived VM replacement. Use trusted workloads. Host programs reading the shared tree may act on guest-authored files.

## Validation

Run `go test -race ./...`, `go vet ./...` and the [real VM rehearsal](examples/README.md). The Go tests exercise config conversion. The rehearsal covers the SDK, runtime, task driver, Nomad service checks, placement and storage.

The driver cleans up failed launches and destroys VMs by identity. It does not reap VMs based on an empty in-memory task list after a restart. If a client dies before Nomad persists the task handle, compare the `nomad.alloc_id` and `nomad.task_id` labels with Nomad's allocation state before removing any orphan.
