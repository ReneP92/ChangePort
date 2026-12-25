package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ReneP92/changeport/internal/provisioning"
	"github.com/ReneP92/changeport/internal/registrygateway"
)

// Gateways are the customers' registry gateways.
type Gateways interface {
	// Accept reports whether every gateway in a namespace that may take a
	// customer's connection knows a custom source, with its password and
	// all of its topics.
	Accept(ctx context.Context, namespace string, source registrygateway.KnownSource) (bool, error)
}

// RegistryGateways asks each gateway pod what it knows. Its Deployment
// cannot say: while it rolls, old pods still serve for a while, and a pod
// reads a password from a mounted Secret, which the kubelet brings up to date
// some time after it changes.
type RegistryGateways struct {
	// Reader lists the gateways' pods, which the manager's cache does not
	// hold.
	Reader client.Reader
	// HTTP asks them; nil uses a client with a 3 second timeout.
	HTTP *http.Client
	// Address locates a pod's health port; nil uses the pod's IP.
	Address func(pod *corev1.Pod) string
	// Now is the time; time.Now by default.
	Now func() time.Time
}

// startsWithin is how long a new gateway pod is given to start and say what
// it knows.
const startsWithin = time.Minute

var _ Gateways = (*RegistryGateways)(nil)

// Accept implements Gateways.
func (g *RegistryGateways) Accept(ctx context.Context, namespace string, source registrygateway.KnownSource) (bool, error) {
	var pods corev1.PodList
	if err := g.Reader.List(ctx, &pods, client.InNamespace(namespace), client.MatchingLabels{"app.kubernetes.io/name": provisioning.RegistryGateway}); err != nil {
		return false, fmt.Errorf("list the registry gateways: %w", err)
	}
	serving := 0
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed || g.lost(pod) {
			continue
		}
		ready := slices.ContainsFunc(pod.Status.Conditions, func(condition corev1.PodCondition) bool {
			return condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue
		})
		known, err := g.known(ctx, pod)
		switch {
		case err != nil && !ready && pod.DeletionTimestamp == nil:
			// It takes no connections yet, but may soon, and may have been
			// made before the source changed. One that can't start holds up
			// no source for longer.
			if g.now().Sub(pod.CreationTimestamp.Time) < startsWithin {
				return false, nil
			}
		case err != nil:
			ctrl.LoggerFrom(ctx).Info("a registry gateway does not say which custom sources it knows", "pod", pod.Name, "error", err.Error())
			return false, nil
		case !slices.ContainsFunc(known, func(k registrygateway.KnownSource) bool { return knows(k, source) }):
			return false, nil
		case ready && pod.DeletionTimestamp == nil:
			serving++
		}
	}
	return serving > 0, nil
}

// lost reports whether a pod should have stopped by now, as one whose node
// went away without a word: it serves nobody, and may stay listed.
func (g *RegistryGateways) lost(pod *corev1.Pod) bool {
	return pod.DeletionTimestamp != nil && g.now().After(pod.DeletionTimestamp.Time)
}

func (g *RegistryGateways) now() time.Time {
	if g.Now != nil {
		return g.Now()
	}
	return time.Now()
}

// knows reports whether what a gateway knows of a source covers source. A
// topic it knows besides is one the source no longer writes.
func knows(known, source registrygateway.KnownSource) bool {
	return known.Name == source.Name && known.Digest == source.Digest &&
		!slices.ContainsFunc(source.Topics, func(topic string) bool { return !slices.Contains(known.Topics, topic) })
}

func (g *RegistryGateways) known(ctx context.Context, pod *corev1.Pod) ([]registrygateway.KnownSource, error) {
	if pod.Status.PodIP == "" {
		return nil, errors.New("the pod has no address yet")
	}
	address := net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(registrygateway.HealthPort))
	if g.Address != nil {
		address = g.Address(pod)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+address+registrygateway.KnownSourcesPath, http.NoBody)
	if err != nil {
		return nil, err
	}
	asker := g.HTTP
	if asker == nil {
		asker = &http.Client{Timeout: 3 * time.Second}
	}
	response, err := asker.Do(request)
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("the gateway answered %s", response.Status)
	}
	var known []registrygateway.KnownSource
	if err := json.NewDecoder(response.Body).Decode(&known); err != nil {
		return nil, fmt.Errorf("the gateway's answer: %w", err)
	}
	return known, nil
}
