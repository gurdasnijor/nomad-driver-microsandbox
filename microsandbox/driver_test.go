package microsandbox

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/hashicorp/nomad/plugins/drivers"
	msb "github.com/superradcompany/microsandbox/sdk/go"
)

func TestSandboxName(t *testing.T) {
	cfg := &drivers.TaskConfig{
		AllocID: "3f2b8c1a-1111-2222-3333-444455556666",
		Name:    "agent",
	}
	got := sandboxName(cfg)
	want := "nomad-3f2b8c1a-1111-2222-3333-444455556666-agent"
	if got != want {
		t.Fatalf("sandboxName = %q, want %q", got, want)
	}
	if len(got) > 128 {
		t.Fatalf("name longer than 128 bytes: %d", len(got))
	}
}

func TestSandboxNameSanitizesAndTruncates(t *testing.T) {
	cfg := &drivers.TaskConfig{
		AllocID: "weird/id with spaces!!",
		Name:    "task.name@v2",
	}
	got := sandboxName(cfg)
	for _, r := range got {
		ok := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') ||
			(r >= '0' && r <= '9') || r == '-' || r == '_'
		if !ok {
			t.Fatalf("sandboxName produced invalid char %q in %q", r, got)
		}
	}
}

func TestParsePorts(t *testing.T) {
	bindings, portMap, err := parsePorts([]string{"3000:3000", "8080:80"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(bindings) != 2 {
		t.Fatalf("got %d bindings, want 2", len(bindings))
	}
	if bindings[0].Bind != "127.0.0.1" || bindings[0].HostPort != 3000 || bindings[0].GuestPort != 3000 {
		t.Fatalf("unexpected first binding: %+v", bindings[0])
	}
	if bindings[1].HostPort != 8080 || bindings[1].GuestPort != 80 {
		t.Fatalf("unexpected second binding: %+v", bindings[1])
	}
	if portMap["80"] != 8080 {
		t.Fatalf("portMap[80] = %d, want 8080", portMap["80"])
	}
}

func TestParsePortsInvalid(t *testing.T) {
	for _, bad := range []string{"3000", "abc:80", "80:99999", "80:90:1", "9000:9000udp", "0:88", ""} {
		if _, _, err := parsePorts([]string{bad}); err == nil {
			t.Fatalf("expected error for %q, got nil", bad)
		}
	}
}

func TestTaskEnvMergeOrder(t *testing.T) {
	cfg := &drivers.TaskConfig{Env: map[string]string{"A": "1", "B": "base"}}
	tc := &TaskConfig{Env: []map[string]string{{"B": "override"}, {"C": "3"}}}
	env := taskEnv(cfg, tc)
	if env["A"] != "1" || env["B"] != "override" || env["C"] != "3" {
		t.Fatalf("unexpected merged env: %+v", env)
	}
}

func TestNetworkConfigPresets(t *testing.T) {
	for name, want := range map[string]*msb.NetworkConfig{
		"":            msb.NetworkPolicy.FromProfiles(msb.NetworkProfilePublic),
		"public-only": msb.NetworkPolicy.FromProfiles(msb.NetworkProfilePublic),
		"allow-all":   msb.NetworkPolicy.AllowAll(),
		"none":        msb.NetworkPolicy.None(),
		"non-local":   msb.NetworkPolicy.FromProfiles(msb.NetworkProfilePublic, msb.NetworkProfilePrivate),
	} {
		got, err := networkConfig(name)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("network %q: got %+v, %v", name, got, err)
		}
	}
	if _, err := networkConfig("privte"); err == nil {
		t.Fatal("accepted unknown network")
	}
}

func TestVolumeMounts(t *testing.T) {
	ro := &drivers.MountConfig{TaskPath: "/data", HostPath: "/srv/claim", Readonly: true, PropagationMode: "private"}
	got, err := volumeMounts([]*drivers.MountConfig{ro}, nil, "")
	if err != nil || got["/data"].Bind != ro.HostPath || !got["/data"].Readonly {
		t.Fatalf("lost mount or permission: %+v %v", got, err)
	}
	for _, bad := range [][]*drivers.MountConfig{
		{ro, ro},
		{{TaskPath: "/data/../etc", HostPath: "/srv/claim"}},
		{{TaskPath: "/data", HostPath: "relative"}},
		{{TaskPath: "/", HostPath: "/srv/claim"}},
		{{TaskPath: "/data", HostPath: "/srv/claim", PropagationMode: "bidirectional"}},
		{{TaskPath: "/data", HostPath: "/srv/claim", SELinuxLabel: "z"}},
	} {
		if _, err := volumeMounts(bad, nil, ""); err == nil {
			t.Errorf("accepted unsupported mount %+v", bad[0])
		}
	}
}

func TestTaskLabelsReserveNomadIdentity(t *testing.T) {
	cfg := &drivers.TaskConfig{ID: "task-id", Name: "task", AllocID: "allocation"}
	tc := &TaskConfig{Labels: []map[string]string{{labelAllocID: "wrong", labelTaskID: "wrong", labelTaskName: "wrong", "app": "worker"}}}
	got := taskLabels(cfg, tc)
	if got[labelAllocID] != cfg.AllocID || got[labelTaskName] != cfg.Name || got[labelTaskID] != cfg.ID || got["app"] != "worker" {
		t.Fatal(got)
	}
}

func TestOwnedMounts(t *testing.T) {
	mounts := []*drivers.MountConfig{{TaskPath: "/home", HostPath: "/srv/claim"}, {TaskPath: "/shared", HostPath: "/srv/share", Readonly: true}}
	got, err := volumeMounts(mounts, []string{"/home"}, "1100:1200")
	if err != nil || got["/home"].Owner == nil || *got["/home"].Owner != (msb.MountOwner{UID: 1100, GID: 1200}) || got["/shared"].Owner != nil {
		t.Fatalf("got %+v, %v", got, err)
	}
	for _, user := range []string{"", "1100", "name:100", "100:-1"} {
		if _, err := volumeMounts(mounts, []string{"/home"}, user); err == nil {
			t.Errorf("accepted invalid user %q", user)
		}
	}
	if _, err := volumeMounts(mounts, []string{"/missing"}, "1100:1200"); err == nil {
		t.Error("accepted unclaimed destination")
	}
}

func TestSharedSubdirs(t *testing.T) {
	root := t.TempDir()
	child := filepath.Join(root, "checkout")
	if err := os.Mkdir(child, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(child, filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "file"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	mount := msb.Mount.Bind(root, msb.MountOptions{Readonly: true})
	check := func(name string, uid int, m msb.MountConfig) (msb.MountConfig, error) {
		dest := "/workspace/" + name
		mounts := map[string]msb.MountConfig{dest: m}
		err := shareSubdirs(mounts, uid)
		return mounts[dest], err
	}
	got, err := check("checkout", os.Geteuid(), mount)
	if err != nil || got.Bind != child || !got.Readonly || got.StatVirtualization != msb.StatVirtualizationOff {
		t.Fatalf("got %+v, %v", got, err)
	}
	for _, name := range []string{"link", "file", "missing", "..", "$" + "{NOMAD_META_name}"} {
		if _, err := check(name, os.Geteuid(), mount); err == nil {
			t.Errorf("accepted %q", name)
		}
	}
	if _, err := check("checkout", os.Geteuid()+1, mount); err == nil {
		t.Error("accepted another user's checkout")
	}
	mount.Owner = &msb.MountOwner{UID: 1, GID: 1}
	if _, err := check("checkout", os.Geteuid(), mount); err == nil {
		t.Error("accepted owner overlay")
	}
	if err := shareSubdirs(nil, os.Geteuid()); err == nil {
		t.Error("accepted empty volume set")
	}
}

func TestHostTCPPorts(t *testing.T) {
	got, err := networkConfig("public-only", 8935)
	if err != nil {
		t.Fatal(err)
	}
	want := msb.NetworkPolicy.FromProfiles(msb.NetworkProfilePublic)
	want.Rules = append(want.Rules, msb.PolicyRule{Action: msb.PolicyActionAllow, Direction: msb.PolicyDirectionEgress, Destination: "host", Protocol: msb.PolicyProtocolTCP, Port: "8935"})
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("unexpected policy %+v", got)
	}
	for _, p := range []int{0, -1, 65536} {
		if _, err := networkConfig("", p); err == nil {
			t.Fatalf("accepted port %d", p)
		}
	}
	if _, err := networkConfig("none", 8935); err == nil {
		t.Fatal("opened host access with network disabled")
	}
}
