package leaderaddress

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const namespace = "installation"

const slicesURL = "/apis/discovery.k8s.io/v1/namespaces/" + namespace + "/endpointslices"

// unheeded stands for a caller that has no leadership to withdraw.
func unheeded(error) {}

// cluster is the API's side of the package's five requests over HTTP, in the API's own types,
// refusing a field they lack: a write under another resource version than the held one is a
// conflict. away refuses every request; beforeReplace runs once, before the next replacement.
type cluster struct {
	away    atomic.Bool
	url     string
	token   string
	served  *corev1.Service
	mutex   sync.Mutex
	slices  map[string]discoveryv1.EndpointSlice
	version int
	// beforeReplace is what another writer does between a read and the write after it.
	beforeReplace func()
	// beforeList does the same before the next list.
	beforeList func()
	// slow holds every answer back this long.
	slow time.Duration
	// drop breaks off the next write with no answer; reads counts the reads of Service and slice.
	drop  atomic.Bool
	reads atomic.Int32
	// refuseWrites answers every write 403; limit answers the next request 429.
	refuseWrites, limit atomic.Bool
}

func newCluster(t *testing.T, served *corev1.Service) *cluster {
	t.Helper()
	created := &cluster{served: served, slices: map[string]discoveryv1.EndpointSlice{}, token: filepath.Join(t.TempDir(), "token")}
	require.NoError(t, os.WriteFile(created.token, []byte("secret\n"), 0o600))
	server := httptest.NewServer(created)
	t.Cleanup(server.Close)
	created.url = server.URL
	return created
}

func (c *cluster) api(t *testing.T) *API {
	t.Helper()
	api, err := NewAPI(c.url, &http.Client{}, c.token)
	require.NoError(t, err)
	return api
}

func (c *cluster) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	answer := func(status int, body any) {
		writer.WriteHeader(status)
		_ = json.NewEncoder(writer).Encode(body)
	}
	failed := func(status int, why string) { answer(status, metav1.Status{Message: why}) }
	if c.slow > 0 {
		select {
		case <-time.After(c.slow):
		case <-request.Context().Done():
			return
		}
	}
	if request.Method == http.MethodGet && request.URL.Path != slicesURL {
		c.reads.Add(1)
	}
	if request.Method != http.MethodGet && c.drop.CompareAndSwap(true, false) {
		panic(http.ErrAbortHandler)
	}
	switch {
	case c.away.Load():
		failed(http.StatusInternalServerError, "the cluster's API is away")
		return
	case request.Header.Get("Authorization") != "Bearer secret":
		failed(http.StatusUnauthorized, "another token")
		return
	case request.Method == http.MethodGet && request.URL.Path == "/api/v1/namespaces/"+namespace+"/services/builder":
		answer(http.StatusOK, c.served)
		return
	}
	if c.limit.CompareAndSwap(true, false) {
		writer.Header().Set("Retry-After", "1")
		failed(http.StatusTooManyRequests, "slow down")
		return
	}
	if c.refuseWrites.Load() && request.Method != http.MethodGet {
		failed(http.StatusForbidden, "refused")
		return
	}
	c.intervene(request)
	sent, err := sentSlice(request)
	if err != nil {
		failed(http.StatusBadRequest, err.Error())
		return
	}
	status, body := c.serveSlices(request, sent)
	answer(status, body)
}

// intervene runs what another writer does before this request.
func (c *cluster) intervene(request *http.Request) {
	c.mutex.Lock()
	var between func()
	switch {
	case request.Method == http.MethodPut:
		between, c.beforeReplace = c.beforeReplace, nil
	case request.Method == http.MethodGet && request.URL.Path == slicesURL:
		between, c.beforeList = c.beforeList, nil
	}
	c.mutex.Unlock()
	if between != nil {
		between()
	}
}

// sentSlice is the slice a write sends, in the API's own type.
func sentSlice(request *http.Request) (discoveryv1.EndpointSlice, error) {
	var sent discoveryv1.EndpointSlice
	if request.Method != http.MethodPost && request.Method != http.MethodPut {
		return sent, nil
	}
	decoder := json.NewDecoder(request.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&sent); err != nil || sent.APIVersion != "discovery.k8s.io/v1" || sent.Kind != "EndpointSlice" {
		return sent, errors.Join(errors.New("no EndpointSlice"), err)
	}
	return sent, nil
}

func (c *cluster) serveSlices(request *http.Request, sent discoveryv1.EndpointSlice) (int, any) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	name, object := strings.CutPrefix(request.URL.Path, slicesURL+"/")
	held, found := c.slices[name]
	failed := func(status int, why string) (int, any) { return status, metav1.Status{Message: why} }
	switch {
	case request.Method == http.MethodGet && request.URL.Path == slicesURL:
		key, value, _ := strings.Cut(request.URL.Query().Get("labelSelector"), "=")
		var listed discoveryv1.EndpointSliceList
		for _, slice := range c.slices {
			if slice.Labels[key] == value {
				listed.Items = append(listed.Items, slice)
			}
		}
		return http.StatusOK, listed
	case request.Method == http.MethodPost && request.URL.Path == slicesURL:
		if _, taken := c.slices[sent.Name]; taken {
			return failed(http.StatusConflict, "already exists")
		}
		return http.StatusCreated, c.store(sent)
	case !object || !found:
		return failed(http.StatusNotFound, "not found")
	case request.Method == http.MethodGet:
		return http.StatusOK, held
	// without a resource version the API replaces whatever it holds
	case request.Method == http.MethodPut && (sent.ResourceVersion == "" || sent.ResourceVersion == held.ResourceVersion):
		return http.StatusOK, c.store(sent)
	case request.Method == http.MethodPut:
		return failed(http.StatusConflict, "another resource version")
	default:
		return failed(http.StatusMethodNotAllowed, request.Method)
	}
}

// store keeps a slice under a new resource version; the caller holds the mutex.
func (c *cluster) store(slice discoveryv1.EndpointSlice) discoveryv1.EndpointSlice {
	c.version++
	slice.ResourceVersion = strconv.Itoa(c.version)
	c.slices[slice.Name] = slice
	return slice
}

func (c *cluster) add(slice discoveryv1.EndpointSlice) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.store(slice)
}

func (c *cluster) lookup(name string) (discoveryv1.EndpointSlice, bool) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	slice, found := c.slices[name]
	return slice, found
}

func (c *cluster) remove(name string) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	delete(c.slices, name)
}

func (c *cluster) slice(t *testing.T) discoveryv1.EndpointSlice {
	t.Helper()
	slice, found := c.lookup("builder-leader")
	require.True(t, found)
	return slice
}

// named is the address the slice names, "" while there is none.
func (c *cluster) named() string {
	slice, found := c.lookup("builder-leader")
	if !found {
		return ""
	}
	return slice.Endpoints[0].Addresses[0]
}

func ownService() *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "builder", Namespace: namespace, UID: "uid-1"},
		Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "http", Port: 80}}},
	}
}

func address(t *testing.T, api *cluster, listening string) *Address {
	t.Helper()
	created, err := New(&Options{
		API: api.api(t), Namespace: namespace, Service: "builder", Address: netip.MustParseAddr(listening), Port: 8080,
		Emitter: wideevent.EmitterFunc(func(*wideevent.Event) {}), Registerer: prometheus.NewRegistry(), MetricsNamespace: "builder",
		Retry: time.Millisecond, Keep: time.Millisecond,
	})
	require.NoError(t, err)
	return created
}

func run(t *testing.T, leader *Address, epoch int64) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = leader.Run(ctx, epoch, unheeded) // the tests that care call Run themselves
	}()
	stop = func() { cancel(); <-done }
	t.Cleanup(stop)
	return stop
}

func TestTheSliceNamesTheLeaderAsTheServiceNeedsIt(t *testing.T) {
	api := newCluster(t, ownService())
	_, written, err := address(t, api, "10.0.0.1").publish(t.Context(), 7)
	require.NoError(t, err)
	assert.True(t, written)

	slice := api.slice(t)
	assert.Equal(t, map[string]string{"kubernetes.io/service-name": "builder", "endpointslice.kubernetes.io/managed-by": managedBy}, slice.Labels)
	assert.Equal(t, "7", slice.Annotations[epochAnnotation])
	assert.Equal(t, []metav1.OwnerReference{{APIVersion: "v1", Kind: "Service", Name: "builder", UID: "uid-1"}}, slice.OwnerReferences)
	assert.Equal(t, discoveryv1.AddressTypeIPv4, slice.AddressType)
	require.Len(t, slice.Endpoints, 1)
	assert.Equal(t, []string{"10.0.0.1"}, slice.Endpoints[0].Addresses)
	assert.True(t, *slice.Endpoints[0].Conditions.Ready)
	require.Len(t, slice.Ports, 1)
	assert.Equal(t, "http", *slice.Ports[0].Name)
	assert.Equal(t, int32(8080), *slice.Ports[0].Port)

	_, written, err = address(t, api, "10.0.0.1").publish(t.Context(), 7)
	require.NoError(t, err)
	assert.False(t, written, "a slice as it should be is left alone")
}

func TestALateWriteOfALowerEpochChangesNothing(t *testing.T) {
	api := newCluster(t, ownService())
	former, next := address(t, api, "10.0.0.1"), address(t, api, "10.0.0.2")
	_, _, err := former.publish(t.Context(), 1)
	require.NoError(t, err)
	_, _, err = next.publish(t.Context(), 2)
	require.NoError(t, err)
	before := api.slice(t)

	_, written, err := former.publish(t.Context(), 1)
	require.ErrorIs(t, err, ErrSuperseded)
	assert.False(t, written)
	assert.Equal(t, before, api.slice(t))
}

// The former leader read the slice before the next one wrote it: its write is under the old
// resource version.
func TestAWriteUnderAnOldResourceVersionChangesNothing(t *testing.T) {
	api := newCluster(t, ownService())
	former, next := address(t, api, "10.0.0.1"), address(t, api, "10.0.0.2")
	_, _, err := address(t, api, "10.0.0.9").publish(t.Context(), 1)
	require.NoError(t, err)

	api.beforeReplace = func() {
		held, _ := api.lookup("builder-leader")
		held = *held.DeepCopy()
		held.Annotations[epochAnnotation] = "3"
		held.Endpoints[0].Addresses = []string{"10.0.0.2"}
		api.add(held)
	}
	_, _, err = former.publish(t.Context(), 2)
	require.ErrorContains(t, err, "answered 409")
	assert.Equal(t, "10.0.0.2", api.named())

	_, _, err = former.publish(t.Context(), 2)
	require.ErrorIs(t, err, ErrSuperseded)
	_, _, err = next.publish(t.Context(), 3)
	require.NoError(t, err)
}

func TestTheLeaderTriesAgainWhileTheClustersAPIIsAway(t *testing.T) {
	api := newCluster(t, ownService())
	api.away.Store(true)
	leader := address(t, api, "10.0.0.1")
	run(t, leader, 1)

	require.Eventually(t, func() bool { return testutil.ToFloat64(leader.failures) >= 3 }, 5*time.Second, time.Millisecond)
	assert.Zero(t, testutil.ToFloat64(leader.published))
	assert.Empty(t, api.named())

	api.away.Store(false)
	require.Eventually(t, func() bool { return testutil.ToFloat64(leader.published) == 1 }, 5*time.Second, time.Millisecond)
	assert.Equal(t, "10.0.0.1", api.named())
}

func TestTheLeaderWritesASliceThatWentAgain(t *testing.T) {
	api := newCluster(t, ownService())
	stop := run(t, address(t, api, "10.0.0.1"), 4)
	require.Eventually(t, func() bool { return api.named() == "10.0.0.1" }, 5*time.Second, time.Millisecond)

	api.remove("builder-leader")
	require.Eventually(t, func() bool { return api.named() == "10.0.0.1" }, 5*time.Second, time.Millisecond)
	stop()
}

func TestAServiceWithASelectorIsRefused(t *testing.T) {
	selected := ownService()
	selected.Spec.Selector = map[string]string{"app": "builder"}
	api := newCluster(t, selected)
	_, _, err := address(t, api, "10.0.0.1").publish(t.Context(), 1)
	require.ErrorContains(t, err, "needs no selector")
	assert.Empty(t, api.named())
}

// Once it saw a higher epoch a publisher writes no more, whatever becomes of the slice (B164).
func TestASupersededPublisherStopsForGood(t *testing.T) {
	api := newCluster(t, ownService())
	former, next := address(t, api, "10.0.0.1"), address(t, api, "10.0.0.2")
	_, _, err := next.publish(t.Context(), 8)
	require.NoError(t, err)

	bounded, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.ErrorIs(t, former.Run(bounded, 7, unheeded), ErrSuperseded)
	require.NoError(t, bounded.Err(), "Run ended by itself")

	api.remove("builder-leader")
	require.ErrorIs(t, former.Run(bounded, 7, unheeded), ErrSuperseded)
	require.ErrorIs(t, former.Run(bounded, 8, unheeded), ErrSuperseded, "the epoch that was seen")
	assert.Empty(t, api.named())

	_, written, err := former.publish(t.Context(), 9)
	require.NoError(t, err)
	assert.True(t, written, "a later leadership of this server writes")
}

func TestAnotherAddressUnderTheSameEpochIsRefused(t *testing.T) {
	api := newCluster(t, ownService())
	_, _, err := address(t, api, "10.0.0.1").publish(t.Context(), 3)
	require.NoError(t, err)

	_, written, err := address(t, api, "10.0.0.2").publish(t.Context(), 3)

	require.ErrorIs(t, err, ErrSuperseded)
	assert.False(t, written)
	assert.Equal(t, "10.0.0.1", api.named())
}

// A slice of the Service that is not the leader's is said, counted and left where it is.
func TestAnotherSliceOfTheServiceIsSaidAndLeftAlone(t *testing.T) {
	api := newCluster(t, ownService())
	leftover := discoveryv1.EndpointSlice{
		ObjectMeta:  metav1.ObjectMeta{Name: "builder-x7k2", Namespace: namespace, Labels: map[string]string{discoveryv1.LabelServiceName: "builder"}},
		AddressType: discoveryv1.AddressTypeIPv4,
	}
	api.add(leftover)
	said := make(chan string, 64)
	leader := address(t, api, "10.0.0.1")
	leader.options.Emitter = wideevent.EmitterFunc(func(we *wideevent.Event) {
		var written bytes.Buffer
		wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: &written}).Emit(we)
		said <- written.String()
	})

	run(t, leader, 1)

	select {
	case event := <-said:
		assert.Contains(t, event, `"builder-x7k2"`)
	case <-time.After(5 * time.Second):
		t.Fatal("no event")
	}
	require.Eventually(t, func() bool { return testutil.ToFloat64(leader.others) == 1 }, 5*time.Second, time.Millisecond)
	assert.InDelta(t, 1, testutil.ToFloat64(leader.published), 0)
	_, found := api.lookup("builder-x7k2")
	assert.True(t, found)
}

// A pod reaches the API by its account's mount: its authority alone and its token.
func TestInAClusterTheAPIIsTrustedByTheMountedAuthority(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		_ = json.NewEncoder(writer).Encode(metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: request.Header.Get("Authorization")}})
	}))
	t.Cleanup(server.Close)
	host, port, _ := strings.Cut(strings.TrimPrefix(server.URL, "https://"), ":")
	directory := t.TempDir()
	authority := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	require.NoError(t, os.WriteFile(filepath.Join(directory, "ca.crt"), authority, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(directory, "token"), []byte("first\n"), 0o600))
	api, err := inCluster(directory, host, port)
	require.NoError(t, err)

	for _, token := range []string{"first", "renewed"} {
		require.NoError(t, os.WriteFile(filepath.Join(directory, "token"), []byte(token), 0o600))
		var answered service
		require.NoError(t, api.do(t.Context(), asked{method: http.MethodGet, path: "/", take: &answered}))
		assert.Equal(t, "Bearer "+token, answered.Metadata.Name)
	}

	_, err = inCluster(directory, "", "")
	require.ErrorContains(t, err, "no pod of a cluster")
}

// An API that falls silent says nothing of the slice: it stays published and the failures count.
func TestTheAddressStaysPublishedWhileTheAPIIsAway(t *testing.T) {
	api := newCluster(t, ownService())
	leader := address(t, api, "10.0.0.1")
	stop := run(t, leader, 1)
	require.Eventually(t, func() bool { return testutil.ToFloat64(leader.published) == 1 }, 5*time.Second, time.Millisecond)

	api.away.Store(true)
	before := testutil.ToFloat64(leader.failures)
	require.Eventually(t, func() bool { return testutil.ToFloat64(leader.failures) >= before+3 }, 5*time.Second, time.Millisecond)
	assert.InDelta(t, 1, testutil.ToFloat64(leader.published), 0)

	stop()
	assert.Zero(t, testutil.ToFloat64(leader.published), "published by no publisher")
}

func TestASliceThatNamesAnotherIsNotPublished(t *testing.T) {
	api := newCluster(t, ownService())
	leader := address(t, api, "10.0.0.1")
	run(t, leader, 3)
	require.Eventually(t, func() bool { return testutil.ToFloat64(leader.published) == 1 }, 5*time.Second, time.Millisecond)

	taken := api.slice(t)
	taken = *taken.DeepCopy()
	taken.Endpoints[0].Addresses = []string{"10.0.0.2"}
	api.add(taken)

	require.Eventually(t, func() bool { return testutil.ToFloat64(leader.published) == 0 }, 5*time.Second, time.Millisecond)
}

// The same epoch with anything else is as final as a higher one; what others add is nothing else
// (B164).
func TestOnlyASliceThatSaysTheSameIsThisServersOwn(t *testing.T) {
	for name, changed := range map[string]struct {
		change              func(slice *discoveryv1.EndpointSlice)
		superseded, written bool
	}{
		"nothing": {change: func(*discoveryv1.EndpointSlice) {}},
		"added by others": {change: func(slice *discoveryv1.EndpointSlice) {
			slice.Labels["example.com/team"], slice.Annotations = "one", map[string]string{epochAnnotation: "3", "example.com/seen": "yes"}
		}},
		"the port renamed":      {written: true, change: func(slice *discoveryv1.EndpointSlice) { *slice.Ports[0].Name = "other" }},
		"the Service made anew": {written: true, change: func(slice *discoveryv1.EndpointSlice) { slice.OwnerReferences[0].UID = "former" }},
		"an own label removed":  {written: true, change: func(slice *discoveryv1.EndpointSlice) { delete(slice.Labels, discoveryv1.LabelManagedBy) }},
		"another port":          {superseded: true, change: func(slice *discoveryv1.EndpointSlice) { *slice.Ports[0].Port = 9090 }},
		"no address":            {superseded: true, change: func(slice *discoveryv1.EndpointSlice) { slice.Endpoints = nil }},
	} {
		t.Run(name, func(t *testing.T) {
			api := newCluster(t, ownService())
			leader := address(t, api, "10.0.0.1")
			_, _, err := leader.publish(t.Context(), 3)
			require.NoError(t, err)
			held := api.slice(t)
			held = *held.DeepCopy()
			changed.change(&held)
			api.add(held)

			_, written, err := leader.publish(t.Context(), 3)

			assert.Equal(t, changed.written, written)
			if changed.superseded {
				require.ErrorIs(t, err, ErrSuperseded)
				api.remove("builder-leader")
				_, _, err = leader.publish(t.Context(), 3)
				require.ErrorIs(t, err, ErrSuperseded, "for good in this epoch")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// A repair writes the server's own fields onto what it read: labels and annotations others added stay.
func TestARepairKeepsWhatOthersAdded(t *testing.T) {
	api := newCluster(t, ownService())
	leader := address(t, api, "10.0.0.1")
	_, _, err := leader.publish(t.Context(), 3)
	require.NoError(t, err)
	held := api.slice(t)
	held = *held.DeepCopy()
	own := maps.Clone(held.Labels)
	held.Labels["example.com/team"], held.Annotations["example.com/seen"] = "one", "yes"
	delete(held.Labels, discoveryv1.LabelManagedBy)
	api.add(held)

	_, written, err := leader.publish(t.Context(), 3)

	require.NoError(t, err)
	require.True(t, written)
	repaired := api.slice(t)
	own["example.com/team"] = "one"
	assert.Equal(t, own, repaired.Labels)
	assert.Equal(t, map[string]string{epochAnnotation: "3", "example.com/seen": "yes"}, repaired.Annotations)
}

// An epoch that cannot be read proves no lower one: the slice stays, and the publisher says so.
func TestASliceWhoseEpochCannotBeReadIsNotReplaced(t *testing.T) {
	for name, annotations := range map[string]map[string]string{
		"removed": nil, "malformed": {epochAnnotation: "eight"}, "too large": {epochAnnotation: "99999999999999999999"},
	} {
		t.Run(name, func(t *testing.T) {
			api := newCluster(t, ownService())
			_, _, err := address(t, api, "10.0.0.1").publish(t.Context(), 8)
			require.NoError(t, err)
			held := api.slice(t)
			held = *held.DeepCopy()
			held.Annotations = annotations
			api.add(held)
			leader := address(t, api, "10.0.0.2")
			leader.published.Set(1)

			_, written, err := leader.publish(t.Context(), 7)

			require.ErrorContains(t, err, "its epoch cannot be read")
			require.NotErrorIs(t, err, ErrSuperseded)
			assert.False(t, written)
			assert.Equal(t, "10.0.0.1", api.named())
			assert.Zero(t, testutil.ToFloat64(leader.published))

			api.remove("builder-leader") // the documented repair
			_, written, err = leader.publish(t.Context(), 7)

			require.NoError(t, err)
			assert.True(t, written)
			assert.Equal(t, "10.0.0.2", api.named())
		})
	}
}

// The list shows too that the slice no longer brings requests here: the metric falls with it.
func TestTheMetricFallsWithWhatTheListShows(t *testing.T) {
	for name, change := range map[string]func(api *cluster, held discoveryv1.EndpointSlice){
		"gone": func(api *cluster, _ discoveryv1.EndpointSlice) { api.remove("builder-leader") },
		"another Service's": func(api *cluster, held discoveryv1.EndpointSlice) {
			held.Labels[discoveryv1.LabelServiceName] = "other"
			api.add(held)
		},
		"another address under a lower epoch": func(api *cluster, held discoveryv1.EndpointSlice) {
			held.Annotations[epochAnnotation], held.Endpoints[0].Addresses = "1", []string{"10.0.0.2"}
			api.add(held)
		},
	} {
		t.Run(name, func(t *testing.T) {
			api := newCluster(t, ownService())
			leader := address(t, api, "10.0.0.1")
			wanted, _, err := leader.publish(t.Context(), 3)
			require.NoError(t, err)
			leader.published.Set(1)
			held := api.slice(t)
			change(api, *held.DeepCopy())

			_, err = leader.otherSlices(t.Context(), wanted, 3)

			require.NoError(t, err)
			assert.Zero(t, testutil.ToFloat64(leader.published))
		})
	}
}

// A slice taken from the Service brings no request here, whether the write after it goes or not.
func TestASliceThatLostItsServiceIsNotPublishedBeforeTheWrite(t *testing.T) {
	api := newCluster(t, ownService())
	leader := address(t, api, "10.0.0.1")
	_, _, err := leader.publish(t.Context(), 3)
	require.NoError(t, err)
	held := api.slice(t)
	held = *held.DeepCopy()
	delete(held.Labels, discoveryv1.LabelServiceName)
	api.add(held)
	api.refuseWrites.Store(true)
	leader.published.Set(1)

	_, _, err = leader.publish(t.Context(), 3)

	require.Error(t, err)
	assert.Zero(t, testutil.ToFloat64(leader.published))
}

// A connection that nothing uses is closed in time (the API's transport of a pod).
func TestAnIdleConnectionToTheAPIIsClosed(t *testing.T) {
	api := mounted(t, "127.0.0.1:1", newCertificate(t).Certificate[0])

	assert.Equal(t, 30*time.Second, api.client.Transport.(*http.Transport).IdleConnTimeout) //nolint:forcetypeassert // inCluster's own
}

// A higher epoch seen in the list, a takeover between the write and the look at the others, ends
// the publisher as one read does.
func TestAHigherEpochInTheListEndsThePublisher(t *testing.T) {
	api := newCluster(t, ownService())
	leader := address(t, api, "10.0.0.1")
	leader.options.Keep = time.Minute // the list is the only look that can see it in time
	api.beforeList = func() {
		held, _ := api.lookup("builder-leader")
		held = *held.DeepCopy()
		held.Annotations[epochAnnotation] = "8"
		api.add(held)
	}
	bounded, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	require.ErrorIs(t, leader.Run(bounded, 7, unheeded), ErrSuperseded)
	require.NoError(t, bounded.Err(), "Run ended by itself")
	api.remove("builder-leader")
	require.ErrorIs(t, leader.Run(bounded, 7, unheeded), ErrSuperseded)
	assert.Empty(t, api.named())
}

// The metric goes to 0 as soon as a look shows that the slice does not name this server, whether
// the write after it goes or not.
func TestASliceThatIsGoneOrNamesAnotherIsNotPublishedBeforeTheWrite(t *testing.T) {
	for name, lose := range map[string]func(t *testing.T, api *cluster){
		"gone": func(_ *testing.T, api *cluster) { api.remove("builder-leader") },
		"another address under a lower epoch": func(t *testing.T, api *cluster) {
			held := api.slice(t)
			held = *held.DeepCopy()
			held.Annotations[epochAnnotation], held.Endpoints[0].Addresses = "1", []string{"10.0.0.2"}
			api.add(held)
		},
	} {
		t.Run(name, func(t *testing.T) {
			api := newCluster(t, ownService())
			leader := address(t, api, "10.0.0.1")
			stop := run(t, leader, 3)
			require.Eventually(t, func() bool { return testutil.ToFloat64(leader.published) == 1 }, 5*time.Second, time.Millisecond)
			api.refuseWrites.Store(true)

			lose(t, api)

			require.Eventually(t, func() bool { return testutil.ToFloat64(leader.published) == 0 }, 5*time.Second, time.Millisecond)
			stop()
		})
	}
}

// A rate limit of the API names when to ask again (RES-003).
func TestARateLimitOfTheAPINamesTheNextTry(t *testing.T) {
	api := newCluster(t, ownService())
	api.limit.Store(true)
	leader := address(t, api, "10.0.0.1")
	leader.options.Keep = time.Minute
	began := time.Now()
	run(t, leader, 1)

	require.Eventually(t, func() bool { return api.named() == "10.0.0.1" }, 10*time.Second, time.Millisecond)
	assert.GreaterOrEqual(t, time.Since(began), time.Second)
}

// A connection nobody answers on is left after the request that ran into its time.
func TestARequestThatRanOutOfTimeLeavesItsConnection(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		_, _ = writer.Write([]byte("{}"))
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)
	proxy := newSilencer(t, strings.TrimPrefix(server.URL, "https://"))
	api := mounted(t, proxy.address(), server.Certificate().Raw)
	ask := func(bound time.Duration) error {
		ctx, cancel := context.WithTimeout(t.Context(), bound)
		defer cancel()
		return api.do(ctx, asked{method: http.MethodGet, path: "/"})
	}
	require.NoError(t, ask(5*time.Second))

	proxy.silence()
	require.ErrorIs(t, ask(300*time.Millisecond), context.DeadlineExceeded)

	require.NoError(t, ask(5*time.Second), "dialled anew")
}

// The cluster renews the authority: the next request trusts what the mount holds then.
func TestARenewedAuthorityIsTrustedFromTheNextRequest(t *testing.T) {
	first, second := newCertificate(t), newCertificate(t)
	var served atomic.Pointer[tls.Certificate]
	served.Store(&first)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		_, _ = writer.Write([]byte("{}"))
	}))
	// GetCertificate would not be asked: a client of an IP address names no server
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS12, GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
		return &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{*served.Load()}}, nil
	}}
	server.StartTLS()
	t.Cleanup(server.Close)
	api := mounted(t, strings.TrimPrefix(server.URL, "https://"), first.Certificate[0])
	require.NoError(t, api.do(t.Context(), asked{method: http.MethodGet, path: "/"}))

	served.Store(&second)
	require.NoError(t, os.WriteFile(api.authorityFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: second.Certificate[0]}), 0o600))
	server.CloseClientConnections()

	require.NoError(t, api.do(t.Context(), asked{method: http.MethodGet, path: "/"}))
}

// mounted is the API at listening, trusted by authority, as a pod's mount gives it.
func mounted(t *testing.T, listening string, authority []byte) *API {
	t.Helper()
	directory := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(directory, "ca.crt"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: authority}), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(directory, "token"), []byte("secret"), 0o600))
	host, port, err := net.SplitHostPort(listening)
	require.NoError(t, err)
	api, err := inCluster(directory, host, port)
	require.NoError(t, err)
	return api
}

// newCertificate is a self-signed certificate of the loopback address.
func newCertificate(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// silencer forwards connections to a server until silence: from then on the connections it has
// say nothing and stay open, as a dead node's do, and new ones work.
type silencer struct {
	listener net.Listener
	mutex    sync.Mutex
	silent   []*atomic.Bool
}

func newSilencer(t *testing.T, target string) *silencer {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	created := &silencer{listener: listener}
	var open []net.Conn
	var working sync.WaitGroup
	working.Go(func() {
		for {
			incoming, err := listener.Accept()
			if err != nil {
				return
			}
			outgoing, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", target)
			if err != nil {
				_ = incoming.Close()
				continue
			}
			silent := &atomic.Bool{}
			created.mutex.Lock()
			created.silent = append(created.silent, silent)
			open = append(open, incoming, outgoing)
			created.mutex.Unlock()
			working.Go(func() { forward(incoming, outgoing, silent) })
			working.Go(func() { forward(outgoing, incoming, silent) })
		}
	})
	t.Cleanup(func() {
		_ = listener.Close()
		created.mutex.Lock()
		for _, connection := range open {
			_ = connection.Close()
		}
		created.mutex.Unlock()
		working.Wait()
	})
	return created
}

func forward(from, into net.Conn, silent *atomic.Bool) {
	buffer := make([]byte, 32<<10)
	for {
		read, err := from.Read(buffer)
		if err != nil {
			return
		}
		if silent.Load() {
			continue
		}
		if _, err := into.Write(buffer[:read]); err != nil {
			return
		}
	}
}

func (s *silencer) address() string { return s.listener.Addr().String() }

func (s *silencer) silence() {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	for _, silent := range s.silent {
		silent.Store(true)
	}
}

// Each request has its own bound, so an API that takes seconds for every one still gets the Service
// read, the slice read and the write (B164).
func TestASlowAPIStillGetsTheAddressWritten(t *testing.T) {
	t.Parallel()
	for _, slow := range []time.Duration{4 * time.Second, 9 * time.Second} {
		t.Run(slow.String(), func(t *testing.T) {
			t.Parallel()
			api := newCluster(t, ownService())
			api.slow = slow

			_, written, err := address(t, api, "10.0.0.1").publish(t.Context(), 7)

			require.NoError(t, err)
			assert.True(t, written)
			assert.Equal(t, "10.0.0.1", api.named())
		})
	}
}

// A write the API did not answer is tried again with what was read; an answer, a conflict too, has
// the next look read anew.
func TestAnUnansweredWriteIsTriedWithWhatWasRead(t *testing.T) {
	t.Parallel()
	api := newCluster(t, ownService())
	_, _, err := address(t, api, "10.0.0.1").publish(t.Context(), 1)
	require.NoError(t, err)
	next := address(t, api, "10.0.0.2")
	api.drop.Store(true)
	_, _, err = next.publish(t.Context(), 2)
	require.Error(t, err)
	read := api.reads.Load()

	_, written, err := next.publish(t.Context(), 2)

	require.NoError(t, err)
	assert.True(t, written)
	assert.Equal(t, read, api.reads.Load(), "written with no read before it")
	assert.Equal(t, "10.0.0.2", api.named())

	third := address(t, api, "10.0.0.3")
	api.drop.Store(true)
	_, _, err = third.publish(t.Context(), 3)
	require.Error(t, err)
	api.add(api.slice(t)) // another resource version than the one third holds
	_, _, err = third.publish(t.Context(), 3)
	require.ErrorContains(t, err, "409")
	read = api.reads.Load()
	_, written, err = third.publish(t.Context(), 3)
	require.NoError(t, err)
	assert.True(t, written)
	assert.Greater(t, api.reads.Load(), read, "a conflict has it read anew")
}

// A create the API did not answer is tried again as it is; a conflict has the slice read.
func TestAnUnansweredCreateIsTriedAgainBeforeAnyRead(t *testing.T) {
	t.Parallel()
	api := newCluster(t, ownService())
	leader := address(t, api, "10.0.0.1")
	api.drop.Store(true)
	_, _, err := leader.publish(t.Context(), 1)
	require.Error(t, err)
	read := api.reads.Load()

	_, written, err := leader.publish(t.Context(), 1)

	require.NoError(t, err)
	assert.True(t, written)
	assert.Equal(t, read, api.reads.Load(), "created with no read before it")

	api.remove("builder-leader")
	other := address(t, api, "10.0.0.2")
	api.drop.Store(true)
	_, _, err = other.publish(t.Context(), 2)
	require.Error(t, err)
	_, _, err = address(t, api, "10.0.0.3").publish(t.Context(), 3) // somebody created it meanwhile
	require.NoError(t, err)
	_, _, err = other.publish(t.Context(), 2)
	require.ErrorContains(t, err, "409")
	_, _, err = other.publish(t.Context(), 2)
	require.ErrorIs(t, err, ErrSuperseded, "read after the conflict")
}

// The caller hears of a higher epoch before anything is said of it.
func TestTheCallerHearsOfASupersessionBeforeTheEvent(t *testing.T) {
	t.Parallel()
	api := newCluster(t, ownService())
	_, _, err := address(t, api, "10.0.0.1").publish(t.Context(), 8)
	require.NoError(t, err)
	var order []string
	former := address(t, api, "10.0.0.2")
	former.options.Emitter = wideevent.EmitterFunc(func(*wideevent.Event) { order = append(order, "said") })

	err = former.Run(t.Context(), 7, func(error) { order = append(order, "heard") })

	require.ErrorIs(t, err, ErrSuperseded)
	assert.Equal(t, []string{"heard", "said"}, order)
}
