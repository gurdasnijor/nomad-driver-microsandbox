# Real VM rehearsal

Use a disposable Nomad 2.1.1 server and client in an isolated network namespace, with dedicated state, [the driver installed](../README.md#client-setup) and no production peers or engine sockets. No Docker daemon is required. Set the datacenter to `lab`. Provision a local copy of `busybox:1.37.0` using `msb load` if offline. Use the same runtime home as the plugin. With an isolated dummy NIC, route the documentation address `192.0.2.1/32` to that NIC for the runtime's local address-family check. The lab had no default route.

1. Register a read-only host volume named `readonly` containing a text file named `marker`. Configure the loopback host network and allocation metrics as in the client setup.
2. Replace `CHANGE-ME` in [workspace.volume.hcl](workspace.volume.hcl) with the lab client's node name and create the volume with `nomad volume create workspace.volume.hcl`. It uses Nomad's built-in mkdir plugin.
3. Submit [continuity.nomad.hcl](continuity.nomad.hcl). Use the allocation's two dynamic loopback addresses. Request both paths at / five times per second. Each response includes the kernel boot ID, producer PID and a counter updated once per second. Check both HTTP status and counter progress. The background servers can serve stale data if the producer dies.
4. Write a marker under /work through `nomad alloc exec`. Verify a write to /fixed fails. Plan a second job with a different job ID using the same volume and verify that placement is blocked. Do not start a second writer.
5. Kill only the lab driver process. After Nomad recovers it, gracefully restart the lab agent process with the same state and namespace. Preserve the VM, log processes and network. Check the allocation ID, restart count, boot ID, producer PID, heartbeat continuity, CPU and memory samples, service check and both log streams. Run a separate exec and verify its output stays out of task logs.
6. Create /tmp/end inside the guest. The deliberate exit 17 should fail the allocation, remove its VM and preserve the volume. Check the final stdout and stderr lines. Submit a fresh job using that volume, check /work/allocations and the marker, and stop it normally. Verify the TERM trap wrote /work/term.
7. After checking the results, purge the test jobs, delete only the disposable volume and confirm no guest or follower remains.

## Observed on Linux amd64 with KVM, 16 December 2026

The final 42-second run returned HTTP 200 on 420 of 420 requests across two ports through a plugin crash and agent restart. Both ports observed every counter value from 5 through 46 with one boot ID and producer PID. Nomad reported zero task restarts, all 62 heartbeats in order through the later deliberate exit, separate stderr and exit code 17. The replacement VM recovered the marker and stopped with exit code 0. The scheduler refused a second writer.

Separate batch probes confirmed UID and GID 1100 with an explicit user pair, SIGUSR1 handling with exit code 23, and cleanup on an invalid executable. The tests used a cached image and loopback HTTP. Application-specific sessions, hostile code, external ingress, remote registries, physical host loss and a full service-manager cgroup teardown were outside this rehearsal.
