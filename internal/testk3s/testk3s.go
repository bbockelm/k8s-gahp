// Package testk3s starts a throwaway k3s cluster in Docker for tests, with
// the runner image and a job image imported, so tests need no registry.
package testk3s

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

const (
	// Image is the k3s release the tests run against.
	Image = "rancher/k3s:v1.37.2-k3s1"
	// RunnerImage is the runner image the cluster is given.
	RunnerImage = "k8s-gahp-runner:test"
	// JobImage is the image test jobs run in.
	JobImage = "docker.io/library/busybox:1.37"
)

// Cluster is a running k3s.
type Cluster struct {
	Name       string
	Kubeconfig string // path to a kubeconfig reaching the API server
	Config     *rest.Config
	Client     kubernetes.Interface
}

// DockerError reports why Docker cannot be used, or nil.
func DockerError() error {
	if _, err := exec.LookPath("docker"); err != nil {
		return fmt.Errorf("docker not installed")
	}
	if out, err := exec.Command("docker", "info", "--format", "{{.ServerVersion}}").CombinedOutput(); err != nil {
		return fmt.Errorf("docker daemon not reachable: %s", strings.TrimSpace(string(out)))
	}
	return nil
}

// ModuleRoot is the repository root.
func ModuleRoot() string {
	_, f, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(f), "..", "..")
}

func docker(ctx context.Context, args ...string) (string, error) {
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("docker %s: %v: %s", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return strings.TrimSpace(string(out)), nil
}

// importImage copies a local Docker image into the cluster's containerd.
func importImage(ctx context.Context, container, image string) error {
	save := exec.CommandContext(ctx, "docker", "save", image)
	imp := exec.CommandContext(ctx, "docker", "exec", "-i", container, "ctr", "-n", "k8s.io", "images", "import", "-")
	var errb bytes.Buffer
	imp.Stderr = &errb
	pipe, err := save.StdoutPipe()
	if err != nil {
		return err
	}
	imp.Stdin = pipe
	if err := save.Start(); err != nil {
		return err
	}
	if err := imp.Run(); err != nil {
		return fmt.Errorf("importing %s: %v: %s", image, err, errb.String())
	}
	return save.Wait()
}

// Start builds the runner image, starts k3s, and imports the images. dir
// receives the kubeconfig.
func Start(ctx context.Context, dir string) (*Cluster, func(), error) {
	if _, err := docker(ctx, "build", "-q", "-f", filepath.Join(ModuleRoot(), "deploy/runner/Dockerfile"), "-t", RunnerImage, ModuleRoot()); err != nil {
		return nil, nil, err
	}
	if _, err := docker(ctx, "image", "inspect", JobImage); err != nil {
		if _, err := docker(ctx, "pull", JobImage); err != nil {
			return nil, nil, err
		}
	}
	name := fmt.Sprintf("k8s-gahp-k3s-%d", os.Getpid())
	_, _ = docker(ctx, "rm", "-f", name)
	if _, err := docker(ctx, "run", "-d", "--name", name, "--privileged", "-p", "127.0.0.1::6443",
		Image, "server",
		"--disable=traefik", "--disable=metrics-server", "--disable=servicelb", "--disable=local-storage",
		"--disable-cloud-controller"); err != nil {
		return nil, nil, err
	}
	stop := func() { _, _ = docker(context.Background(), "rm", "-f", name) }
	c, err := connect(ctx, name, dir)
	if err != nil {
		logs, _ := docker(context.Background(), "logs", "--tail", "40", name)
		stop()
		return nil, nil, fmt.Errorf("%w\nk3s logs:\n%s", err, logs)
	}
	for _, img := range []string{RunnerImage, JobImage} {
		if err := importImage(ctx, name, img); err != nil {
			stop()
			return nil, nil, err
		}
	}
	return c, stop, nil
}

func connect(ctx context.Context, name, dir string) (*Cluster, error) {
	port, err := docker(ctx, "port", name, "6443/tcp")
	if err != nil {
		return nil, err
	}
	_, port, _ = strings.Cut(port, ":")
	var raw string
	deadline := time.Now().Add(3 * time.Minute)
	for {
		out, err := exec.CommandContext(ctx, "docker", "exec", name, "cat", "/etc/rancher/k3s/k3s.yaml").Output()
		if err == nil && strings.Contains(string(out), "server:") {
			raw = string(out)
			break
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("k3s never wrote a kubeconfig")
		}
		time.Sleep(time.Second)
	}
	raw = strings.ReplaceAll(raw, "https://127.0.0.1:6443", "https://127.0.0.1:"+strings.TrimSpace(port))
	path := filepath.Join(dir, "kubeconfig")
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		return nil, err
	}
	cfg, err := clientcmd.RESTConfigFromKubeConfig([]byte(raw))
	if err != nil {
		return nil, err
	}
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	// Ready means a node is Ready and the default service account exists
	// (pods are refused until it does).
	for {
		nodes, err := cs.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		if err == nil && len(nodes.Items) > 0 && nodeReady(nodes.Items[0].Status.Conditions) {
			if _, err := cs.CoreV1().ServiceAccounts("default").Get(ctx, "default", metav1.GetOptions{}); err == nil {
				break
			}
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("the k3s node never became ready (last error: %v)", err)
		}
		time.Sleep(time.Second)
	}
	return &Cluster{Name: name, Kubeconfig: path, Config: cfg, Client: cs}, nil
}
