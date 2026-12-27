package controller

import (
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ReneP92/changeport/api/v1alpha1"
)

// The streaming alert allows a minute unless told otherwise, and no less, as
// a streaming table is not promised to be sooner. Settings stored before it
// was added have it on.
func TestTheStreamingAlertsThreshold(t *testing.T) {
	requireEnv(t)
	c, err := client.New(testEnv, client.Options{Scheme: testScheme(t)})
	if err != nil {
		t.Fatal(err)
	}
	settings := &v1alpha1.AlertSettings{
		ObjectMeta: metav1.ObjectMeta{Namespace: sourcesNamespace(t, c), Name: v1alpha1.AlertSettingsName},
		Spec:       v1alpha1.DefaultAlertSettings,
	}
	settings.Spec.DestinationStreamBehind.Seconds = 59
	if err := c.Create(t.Context(), settings); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "spec.destinationStreamBehind.seconds") {
		t.Errorf("creating with 59 seconds = %v, want it refused", err)
	}
	settings.Spec.DestinationStreamBehind = v1alpha1.DestinationStreamBehindAlert{Enabled: false, Seconds: 120}
	if err := c.Create(t.Context(), settings); err != nil {
		t.Fatal(err)
	}
	if settings.Spec.DestinationStreamBehind.Enabled {
		t.Error("the alert is on, want it off as created")
	}
	if err := c.Patch(t.Context(), settings, client.RawPatch("application/merge-patch+json", []byte(`{"spec":{"destinationStreamBehind":null}}`))); err != nil {
		t.Fatal(err)
	}
	if got := settings.Spec.DestinationStreamBehind; got != v1alpha1.DefaultAlertSettings.DestinationStreamBehind || got.Seconds != 60 || !got.Enabled {
		t.Errorf("without the setting, it is %+v, want on at 60 seconds", got)
	}
}
