package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A release build's default runner image is the one release-container.yml
// pushes for the same tag (type=ref,event=tag keeps the leading v).
func TestDefaultRunnerImage(t *testing.T) {
	for v, want := range map[string]string{
		"v0.1.0":                  RunnerRepo + ":v0.1.0",
		"v12.3.45":                RunnerRepo + ":v12.3.45",
		"v0.1.0-3-gabc1234":       "",
		"v0.1.0-3-gabc1234-dirty": "",
		"0.1.0":                   "",
		"dev":                     "",
		"abc1234":                 "",
	} {
		if got := defaultRunnerImage(v); got != want {
			t.Errorf("%s: %q, want %q", v, got, want)
		}
	}
}

func writeKubeconfig(t *testing.T, dir, user string) string {
	t.Helper()
	p := filepath.Join(dir, "kubeconfig")
	cfg := `apiVersion: v1
kind: Config
current-context: c
clusters:
- name: c
  cluster: {server: "https://127.0.0.1:1"}
- name: rel
  cluster: {server: "https://127.0.0.1:1", certificate-authority: ca.crt}
contexts:
- name: c
  context: {cluster: c, user: u}
- name: plain
  context: {cluster: rel, user: plain}
users:
- name: plain
  user: {token: abc}
- name: u
  user:
` + user
	if err := os.WriteFile(p, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// A kubeconfig a job names may not run a credential plugin: refused before
// anything runs. With plugins allowed, the same file does run it (so the
// test would see one).
func TestJobKubeconfigPluginsRefused(t *testing.T) {
	dir := t.TempDir()
	marker := filepath.Join(dir, "marker")
	path := writeKubeconfig(t, dir, `    exec:
      apiVersion: client.authentication.k8s.io/v1
      interactiveMode: Never
      command: /bin/sh
      args: ["-c", "id -un > `+marker+`; echo '{}'"]
`)
	s := &settings{flags: map[string]*string{}}
	if _, err := jobKubeconfig(path, "", false); err == nil || !strings.Contains(err.Error(), "credential plugin") {
		t.Fatalf("got %v", err)
	}
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("the plugin ran")
	}
	// Another context of the same file, without a plugin, is fine; its
	// relative paths are relative to the file.
	if err := os.WriteFile(filepath.Join(dir, "ca.crt"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	cc, err := jobKubeconfig(path, "plain", false)
	if err != nil {
		t.Fatal(err)
	}
	rc, err := cc.ClientConfig()
	if err != nil || rc.TLSClientConfig.CAFile != filepath.Join(dir, "ca.crt") || rc.BearerToken != "abc" {
		t.Fatalf("plain context: %+v %v", rc, err)
	}

	cc, err = jobKubeconfig(path, "", true)
	if err != nil {
		t.Fatal(err)
	}
	cs, _, _, err := clientFrom(s, cc)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = cs.Discovery().ServerVersion()
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("with plugins allowed the plugin did not run, so this test cannot see one: %v", err)
	}

	authProvider := writeKubeconfig(t, t.TempDir(), "    auth-provider: {name: oidc, config: {idp-issuer-url: https://example.org}}\n")
	if _, err := jobKubeconfig(authProvider, "", false); err == nil || !strings.Contains(err.Error(), "credential plugin") {
		t.Fatalf("auth-provider: %v", err)
	}
}

func TestJobKubeconfigMustBeTrusted(t *testing.T) {
	path := writeKubeconfig(t, t.TempDir(), "    token: abc\n")
	if _, err := jobKubeconfig(path, "", false); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []os.FileMode{0o620, 0o602, 0o666} {
		os.Chmod(path, mode)
		if _, err := jobKubeconfig(path, "", false); err == nil || !strings.Contains(err.Error(), "writable by group or others") {
			t.Errorf("mode %v: %v", mode, err)
		}
	}
	if _, err := jobKubeconfig(filepath.Dir(path), "", false); err == nil {
		t.Error("a directory was accepted")
	}
}
