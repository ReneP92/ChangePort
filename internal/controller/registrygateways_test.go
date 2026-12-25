package controller

import (
	"cmp"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/ReneP92/changeport/internal/provisioning"
	"github.com/ReneP92/changeport/internal/registrygateway"
)

func TestRegistryGatewaysAccept(t *testing.T) {
	const (
		current     = `[{"name":"pos","topics":["orders"],"digest":"p"},{"name":"shop","topics":["orders","payments"],"digest":"new"}]`
		oldPassword = `[{"name":"shop","topics":["orders","payments"],"digest":"old"}]`
		noPassword  = `[{"name":"shop","topics":["orders","payments"]}]`
		fewerTopics = `[{"name":"shop","topics":["orders"],"digest":"new"}]`
		moreTopics  = `[{"name":"shop","topics":["payments","orders","refunds"],"digest":"new"}]`
		otherSource = `[{"name":"pos","topics":["orders","payments"],"digest":"new"}]`
		// down is a gateway that does not answer.
		down = ""
	)
	type gateway struct {
		knows string
		// starting and stopping are pods that are not ready yet, and that
		// are asked to stop, by when; pending ones have not started.
		starting, pending bool
		stopping          time.Duration
		// age is how long ago the pod was made, an hour by default.
		age time.Duration
	}
	for name, test := range map[string]struct {
		gateways []gateway
		want     bool
	}{
		"all know it":                        {[]gateway{{knows: current}, {knows: current}}, true},
		"none runs":                          {nil, false},
		"one has the old password":           {[]gateway{{knows: current}, {knows: oldPassword}}, false},
		"one has no password yet":            {[]gateway{{knows: current}, {knows: noPassword}}, false},
		"one lacks a topic":                  {[]gateway{{knows: current}, {knows: fewerTopics}}, false},
		"one knows a topic besides":          {[]gateway{{knows: current}, {knows: moreTopics}}, true},
		"one knows only another source":      {[]gateway{{knows: current}, {knows: otherSource}}, false},
		"one does not answer":                {[]gateway{{knows: current}, {knows: down}}, false},
		"an old one still serves":            {[]gateway{{knows: current}, {knows: otherSource, stopping: 30 * time.Second}}, false},
		"an old one does not answer":         {[]gateway{{knows: current}, {knows: down, stopping: 30 * time.Second}}, false},
		"an old one went with its node":      {[]gateway{{knows: current}, {knows: down, stopping: -time.Second}}, true},
		"only a stopping one knows it":       {[]gateway{{knows: current, stopping: 30 * time.Second}}, false},
		"only a starting one knows it":       {[]gateway{{knows: current, starting: true}}, false},
		"a new one does not answer yet":      {[]gateway{{knows: current}, {knows: down, starting: true, age: 5 * time.Second}}, false},
		"a new one has not started":          {[]gateway{{knows: current}, {knows: down, pending: true, age: 5 * time.Second}}, false},
		"one can't start":                    {[]gateway{{knows: current}, {knows: down, starting: true}}, true},
		"a starting one has no password yet": {[]gateway{{knows: current}, {knows: noPassword, starting: true}}, false},
		"one can't be scheduled":             {[]gateway{{knows: current}, {knows: down, pending: true}}, true},
	} {
		t.Run(name, func(t *testing.T) {
			addresses := map[string]string{}
			// A pod of the registry's, and one of another customer's
			// gateways, which don't count.
			registry := gatewayPod("registry", sourcesNamespaceName)
			registry.Labels = map[string]string{"app.kubernetes.io/name": provisioning.Registry}
			objects := []client.Object{registry, gatewayPod("elsewhere", "customer-other")}
			for i, g := range test.gateways {
				pod := gatewayPod("gateway-"+string(rune('a'+i)), sourcesNamespaceName)
				if g.starting {
					pod.Status.Conditions[0].Status = corev1.ConditionFalse
				}
				if g.pending {
					pod.Status = corev1.PodStatus{Phase: corev1.PodPending}
				}
				pod.CreationTimestamp = metav1.NewTime(testNow.Add(-cmp.Or(g.age, time.Hour)))
				if g.stopping != 0 {
					pod.DeletionTimestamp = &metav1.Time{Time: testNow.Add(g.stopping)}
					pod.Finalizers = []string{"changeport.io/test"}
				}
				objects = append(objects, pod)
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path != registrygateway.KnownSourcesPath {
						http.NotFound(w, r)
						return
					}
					_, _ = w.Write([]byte(g.knows))
				}))
				defer server.Close()
				if g.knows == down {
					server.Close()
				}
				addresses[pod.Name] = strings.TrimPrefix(server.URL, "http://")
			}
			scheme := runtime.NewScheme()
			if err := corev1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			gateways := &RegistryGateways{
				Reader:  fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build(),
				Address: func(pod *corev1.Pod) string { return addresses[pod.Name] },
				Now:     func() time.Time { return testNow },
			}
			got, err := gateways.Accept(t.Context(), sourcesNamespaceName, registrygateway.KnownSource{Name: "shop", Topics: []string{"orders", "payments"}, Digest: "new"})
			if err != nil || got != test.want {
				t.Errorf("Accept() = %v, %v; want %v", got, err, test.want)
			}
		})
	}
}

func gatewayPod(name, namespace string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, Labels: map[string]string{"app.kubernetes.io/name": provisioning.RegistryGateway}},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.0.1", Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}
}
