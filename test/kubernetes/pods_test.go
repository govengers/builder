//go:build kubernetes

// Package kubernetes_test runs the pod runtime (design B151) against a real API server and kubelet,
// those of the kind cluster hack/kind-cluster.yaml describes. It writes to the cluster, so it takes
// none by default: BUILDER_KIND_KUBECONFIG names the kubeconfig of a kind cluster on this machine.
package kubernetes_test

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/agent/pods"
	"github.com/govengers/builder/internal/model"
)

const (
	// shared is the directory the node mounts at the same path (hack/kind-cluster.yaml): what the
	// agent's volume claim holds.
	shared    = "/tmp/builder-kind"
	namespace = "builder-suite"
	claim     = "builder-suite"
	// image is alpine in the cluster's own registry: no public one is asked, none limits the suite
	image    = "kind-registry:5000/sandbox:ci"
	patience = 5 * time.Minute
)

// suite is the pod runtime on the cluster, its events, and a directory of this test's own on the
// claim.
type suite struct {
	runtime   *pods.Pods
	events    chan containers.Event
	directory string
	digest    string
	instance  string
}

// kindRegistry reaches the cluster's registry under the name the node pulls from it by: its
// address is BUILDER_KIND_REGISTRY_ADDRESS, its certificate the file BUILDER_KIND_REGISTRY_CA.
func kindRegistry(t *testing.T) http.RoundTripper {
	t.Helper()
	address := os.Getenv("BUILDER_KIND_REGISTRY_ADDRESS")
	if address == "" {
		t.Skip("BUILDER_KIND_REGISTRY_ADDRESS names no registry of a kind cluster")
	}
	certificate, err := os.ReadFile(os.Getenv("BUILDER_KIND_REGISTRY_CA")) //nolint:gosec // G703: the file the suite's own setup names
	require.NoError(t, err)
	authorities := x509.NewCertPool()
	require.True(t, authorities.AppendCertsFromPEM(certificate))
	return &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: authorities, MinVersion: tls.VersionTLS12},
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, net.JoinHostPort(address, "5000"))
		},
	}
}

// prepare makes the namespace with the restricted level, and the claim over the shared directory.
func prepare(t *testing.T, client *kubernetes.Clientset) {
	t.Helper()
	exists := func(err error) {
		if !apierrors.IsAlreadyExists(err) {
			require.NoError(t, err)
		}
	}
	_, err := client.CoreV1().Namespaces().Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: namespace, Labels: map[string]string{"pod-security.kubernetes.io/enforce": "restricted"},
	}}, metav1.CreateOptions{})
	exists(err)
	size := corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}
	_, err = client.CoreV1().PersistentVolumes().Create(t.Context(), &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: claim},
		Spec: corev1.PersistentVolumeSpec{
			Capacity: size, AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			PersistentVolumeSource: corev1.PersistentVolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: shared}},
			ClaimRef:               &corev1.ObjectReference{Namespace: namespace, Name: claim},
		},
	}, metav1.CreateOptions{})
	exists(err)
	_, err = client.CoreV1().PersistentVolumeClaims(namespace).Create(t.Context(), &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: claim},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, StorageClassName: new(""), VolumeName: claim,
			Resources: corev1.VolumeResourceRequirements{Requests: size},
		},
	}, metav1.CreateOptions{})
	exists(err)
}

// kindCluster reads the configuration of the cluster the suite may write to, and of no other: the
// file BUILDER_KIND_KUBECONFIG names, its current context one of kind's, its server on the
// loopback. Nothing of the machine's own kubeconfig is read. Without the variable the test is
// skipped.
func kindCluster(t *testing.T) *rest.Config {
	t.Helper()
	file := os.Getenv("BUILDER_KIND_KUBECONFIG")
	if file == "" {
		t.Skip("BUILDER_KIND_KUBECONFIG names no kind cluster's kubeconfig")
	}
	loaded, err := clientcmd.LoadFromFile(file)
	require.NoError(t, err)
	require.Truef(t, strings.HasPrefix(loaded.CurrentContext, "kind-"), "the context %q is not kind's", loaded.CurrentContext)
	config, err := clientcmd.NewDefaultClientConfig(*loaded, &clientcmd.ConfigOverrides{}).ClientConfig()
	require.NoError(t, err)
	server, err := url.Parse(config.Host)
	require.NoError(t, err)
	address := net.ParseIP(server.Hostname())
	require.Truef(t, address != nil && address.IsLoopback(), "the API server %s is not on the loopback", config.Host)
	return config
}

func newSuite(t *testing.T, shape ...func(*pods.Options)) *suite {
	t.Helper()
	config := kindCluster(t)
	config.QPS, config.Burst = 50, 100
	client, err := kubernetes.NewForConfig(config)
	require.NoError(t, err)
	prepare(t, client)
	nodes, err := client.CoreV1().Nodes().List(t.Context(), metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, nodes.Items, 1)

	created := &suite{events: make(chan containers.Event, 256), instance: uuid.NewString()}
	// The sandbox's user is not the suite's: the directory is open to every user.
	created.directory = filepath.Join(shared, created.instance)
	require.NoError(t, os.MkdirAll(filepath.Join(created.directory, "workspace"), 0o750))
	require.NoError(t, os.Chmod(filepath.Join(created.directory, "workspace"), 0o777)) //nolint:gosec // G302: the sandbox's user writes it
	require.NoError(t, os.Chmod(created.directory, 0o755))                             //nolint:gosec // G302: the sandbox's user reads it
	require.NoError(t, os.MkdirAll(filepath.Join(created.directory, "input"), 0o755))  //nolint:gosec // G301: the sandbox's user reads it
	t.Cleanup(func() { _ = os.RemoveAll(created.directory) })

	resolver, err := client.CoreV1().Services(metav1.NamespaceSystem).Get(t.Context(), "kube-dns", metav1.GetOptions{})
	require.NoError(t, err)

	options := &pods.Options{
		Nameservers: []string{resolver.Spec.ClusterIP},
		Client:      client, Namespace: namespace, Node: nodes.Items[0].Name, Instance: created.instance,
		Volumes: []pods.AgentVolume{{MountedAt: shared, Claim: claim}}, Registerer: prometheus.NewRegistry(), MetricsNamespace: "builder",
		HTTP: &http.Client{Transport: kindRegistry(t)},
	}
	for _, change := range shape {
		change(options)
	}
	created.runtime, err = pods.New(options)
	require.NoError(t, err)
	require.NoError(t, created.runtime.Ping(t.Context()))
	ctx, cancel := context.WithCancel(context.Background())
	watched := make(chan error, 1)
	go func() {
		watched <- created.runtime.Watch(ctx, func(event containers.Event) { created.events <- event })
	}()
	t.Cleanup(func() {
		cancel()
		require.ErrorIs(t, <-watched, context.Canceled)
	})
	created.await(t, containers.Event{Kind: containers.ActivityMissed})
	created.digest, err = created.runtime.Digest(t.Context(), image)
	require.NoError(t, err)
	return created
}

// await reads events until the wanted one; the others may repeat (B88: an end told twice).
func (s *suite) await(t *testing.T, wanted containers.Event) {
	t.Helper()
	deadline := time.After(patience)
	for {
		select {
		case event := <-s.events:
			if event == wanted {
				return
			}
		case <-deadline:
			t.Fatalf("no event %+v", wanted)
		}
	}
}

// sandbox is a container running script with sh.
func (s *suite) sandbox(script string) containers.ContainerSpec {
	id := uuid.NewString()
	return containers.ContainerSpec{
		Name: "builder-sandbox-" + id, Image: s.digest, Reference: image,
		Labels: map[string]string{containers.AgentLabel: s.instance, "builder.sandbox": id},
		User:   model.AgentSandboxUser, Entrypoint: []string{"sh", "-c", script}, Env: []string{"GREETING=$(HOME)"},
		Mounts: []containers.Mount{
			{Source: filepath.Join(s.directory, "workspace"), Target: "/workspace"},
			{Source: filepath.Join(s.directory, "input"), Target: "/input", ReadOnly: true},
		},
		Network: "none", CPUs: 1, Memory: 64 << 20, Processes: 64, Tmpfs: 16 << 20,
	}
}

// start creates and starts spec, and removes it at the test's end.
func (s *suite) start(t *testing.T, spec containers.ContainerSpec) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), patience)
	defer cancel()
	id, err := s.runtime.CreateContainer(ctx, spec)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.runtime.RemoveContainer(context.Background(), id)) })
	return id, s.runtime.StartContainer(ctx, id)
}

// A sandbox runs as process 1 under the agent's user with the prepared directories, its kill ends
// it with its status readable, and its removal leaves nothing.
func TestASandboxRunsAndIsKilled(t *testing.T) {
	fixture := newSuite(t)
	id, err := fixture.start(t, fixture.sandbox(`{ echo "$$ $(id -u) $GREETING"; touch /input/x 2>/dev/null || echo readonly; touch /tmp/x && echo tmp; } >/workspace/report.tmp
mv /workspace/report.tmp /workspace/report; exec sleep 600`))
	require.NoError(t, err)
	report := filepath.Join(fixture.directory, "workspace", "report")
	require.Eventually(t, func() bool { _, statErr := os.Stat(report); return statErr == nil }, time.Minute, 100*time.Millisecond)
	said, err := os.ReadFile(report) //nolint:gosec // G304: the test's own directory
	require.NoError(t, err)
	require.Equal(t, "1 1000 $(HOME)\nreadonly\ntmp", strings.TrimSpace(string(said)))
	state, err := fixture.runtime.InspectContainer(t.Context(), id)
	require.NoError(t, err)
	require.True(t, state.Running)
	listed, err := fixture.runtime.ListOwnContainers(t.Context())
	require.NoError(t, err)
	require.Len(t, listed, 1)

	began := time.Now()
	require.NoError(t, fixture.runtime.KillContainer(t.Context(), id))
	t.Logf("kill to end: %s", time.Since(began))
	require.Less(t, time.Since(began), 21*time.Second, "what the self-fence allows a kill (B85)")
	state, err = fixture.runtime.InspectContainer(t.Context(), id)
	require.NoError(t, err)
	require.False(t, state.Running)
	require.False(t, state.FinishedAt.IsZero())
	fixture.await(t, containers.Event{Kind: containers.ContainerExited, Container: id})

	require.NoError(t, fixture.runtime.RemoveContainer(t.Context(), id))
	_, err = fixture.runtime.InspectContainer(t.Context(), id)
	require.ErrorIs(t, err, containers.ErrNotFound)
}

// The kernel's kill for memory does not always reach the runtime: the container's cgroup can be
// gone before containerd looked, and its end then says "Error" (measured: 1 of 75 pods). A case
// that expects the word therefore takes a new sandbox when none came, this many times at most.
const memoryAttempts = 5

// A process over the memory limit is told as a kill for memory, by the status and by the watch,
// where the runtime says it.
func TestAKillForMemoryIsTold(t *testing.T) {
	fixture := newSuite(t)
	for attempt := range memoryAttempts {
		id, err := fixture.start(t, fixture.sandbox("sleep 2; exec tail /dev/zero"))
		require.NoError(t, err)
		told := fixture.awaitExit(t, id)
		state, err := fixture.runtime.InspectContainer(t.Context(), id)
		require.NoError(t, err)
		require.Equal(t, state.OOMKilled, told, "the watch tells what the status says, before the exit")
		if state.OOMKilled {
			return
		}
		t.Logf("attempt %d: the sandbox ended with no word of the memory kill", attempt+1)
	}
	t.Fatalf("no kill for memory was told in %d sandboxes", memoryAttempts)
}

// awaitExit reads events until the container's exit and says whether a kill for memory of it
// came before.
func (s *suite) awaitExit(t *testing.T, id string) (memoryKill bool) {
	t.Helper()
	deadline := time.After(patience)
	for {
		select {
		case event := <-s.events:
			switch event {
			case containers.Event{Kind: containers.MemoryKill, Container: id}:
				memoryKill = true
			case containers.Event{Kind: containers.ContainerExited, Container: id}:
				return memoryKill
			}
		case <-deadline:
			t.Fatalf("no exit of %s", id)
		}
	}
}

// imagined answers the lookups of one digest that no registry has, and passes on all others: the
// runtime takes the image for real, so it is the node that does not find it.
type imagined struct {
	manifest, configuration string
	others                  http.RoundTripper
}

func (i imagined) RoundTrip(request *http.Request) (*http.Response, error) {
	content := ""
	switch path.Base(request.URL.Path) {
	case digestOf(i.manifest):
		content = i.manifest
	case digestOf(i.configuration):
		content = i.configuration
	default:
		return i.others.RoundTrip(request)
	}
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(content)), Request: request}, nil
}

func digestOf(content string) string {
	sum := sha256.Sum256([]byte(content))
	return "sha256:" + hex.EncodeToString(sum[:])
}

// An image the node cannot find ends a start at once, in the kubelet's own words, and a removal of
// its pod, which never ran, succeeds.
func TestAnImageTheNodeCannotFindEndsTheStart(t *testing.T) {
	configuration := `{"config":{}}`
	images := imagined{manifest: `{"config":{"digest":"` + digestOf(configuration) + `"}}`, configuration: configuration, others: kindRegistry(t)}
	fixture := newSuite(t, func(options *pods.Options) { options.HTTP = &http.Client{Transport: images} })
	spec := fixture.sandbox("true")
	spec.Image = digestOf(images.manifest)
	began := time.Now()
	_, err := fixture.start(t, spec)
	require.Truef(t, errors.Is(err, model.ErrImageMissing), "the start answered %v after %s", err, time.Since(began))
}
