package microsandbox

import (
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
	for _, bad := range []string{"3000", "abc:80", "80:99999", ""} {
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
	cases := map[string]msb.NetworkPolicyPreset{
		"":            msb.NetworkPolicyPresetPublicOnly,
		"public-only": msb.NetworkPolicyPresetPublicOnly,
		"allow-all":   msb.NetworkPolicyPresetAllowAll,
		"none":        msb.NetworkPolicyPresetNone,
		"non-local":   msb.NetworkPolicyPresetNonLocal,
		"bogus":       msb.NetworkPolicyPresetPublicOnly,
	}
	for in, want := range cases {
		if got := networkConfig(in).Policy; got != want {
			t.Fatalf("networkConfig(%q).Policy = %v, want %v", in, got, want)
		}
	}
}
