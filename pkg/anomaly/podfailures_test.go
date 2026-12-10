package anomaly

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// observe runs one check with the given crash-looping pods in one namespace.
func observe(d *PodFailureDetector, pods ...string) []AnomalyEvent {
	var in []NamespacePods
	if len(pods) > 0 {
		in = []NamespacePods{{Namespace: "vcluster-acme", CrashLooping: pods}}
	}
	return d.Observe("dev", time.Now(), in)
}

func TestPodFailureReportedOnceThenWhenItSpreads(t *testing.T) {
	d := NewPodFailureDetector()
	if got := observe(d, "web-1"); len(got) != 0 {
		t.Fatalf("first sighting: %+v", got)
	}
	got := observe(d, "web-1")
	if len(got) != 1 {
		t.Fatalf("second sighting: %+v", got)
	}
	e := got[0]
	if e.Namespace != "vcluster-acme" || e.Resource != "pod/web-1" || e.ClusterID != "dev" || e.Metric != "crash_loop_count" ||
		e.Severity != SeverityHigh || e.Value != 1 || e.Message != "1 pod keeps crashing in namespace vcluster-acme: web-1" {
		t.Fatalf("got %+v", e)
	}
	// anomaly-detector and incident-manager read these two keys.
	b, _ := json.Marshal(e)
	if !strings.Contains(string(b), `"namespace":"vcluster-acme"`) || !strings.Contains(string(b), `"resource":"pod/web-1"`) {
		t.Fatalf("json %s", b)
	}
	for i := 0; i < 5; i++ {
		if got := observe(d, "web-1"); len(got) != 0 {
			t.Fatalf("repeated: %+v", got)
		}
	}
	observe(d, "web-1", "web-2")
	if got := observe(d, "web-1", "web-2"); len(got) != 1 || got[0].Value != 2 || got[0].Baseline != 1 {
		t.Fatalf("spread: %+v", got)
	}
}

func TestPodFailureIgnoresASingleBlip(t *testing.T) {
	d := NewPodFailureDetector()
	for i := 0; i < 4; i++ {
		for _, pods := range [][]string{{"web-1"}, nil, nil, nil} {
			if got := observe(d, pods...); len(got) != 0 {
				t.Fatalf("got %+v", got)
			}
		}
	}
	if len(d.problems) != 0 {
		t.Fatalf("kept %d finished problems", len(d.problems))
	}
}

// A crash-looping pod is briefly Running between crashes.
func TestPodFailureSurvivesAGapAndReturnsAfterRecovery(t *testing.T) {
	d := NewPodFailureDetector()
	observe(d, "web-1")
	observe(d)
	if got := observe(d, "web-1"); len(got) != 1 {
		t.Fatalf("with a gap: %+v", got)
	}
	observe(d)
	if got := observe(d, "web-1"); len(got) != 0 {
		t.Fatalf("same problem: %+v", got)
	}
	observe(d)
	observe(d)
	observe(d)
	observe(d, "web-1")
	if got := observe(d, "web-1"); len(got) != 1 {
		t.Fatalf("after recovery: %+v", got)
	}
}

func TestFailedPodSeverityAndNamespaces(t *testing.T) {
	d := NewPodFailureDetector()
	in := []NamespacePods{{Namespace: "b", Failed: 1}, {Namespace: "a", Failed: 3}, {Namespace: "quiet"}}
	d.Observe("dev", time.Now(), in)
	got := d.Observe("dev", time.Now(), in)
	if len(got) != 2 || got[0].Namespace != "a" || got[0].Severity != SeverityHigh ||
		got[1].Namespace != "b" || got[1].Severity != SeverityMedium || got[1].Message != "1 pod failed in namespace b" {
		t.Fatalf("got %+v", got)
	}
}

func TestPodsThatHaveNotStarted(t *testing.T) {
	d := NewPodFailureDetector()
	in := []NamespacePods{{
		Namespace:   "vcluster-acme",
		Unstartable: []StuckPod{{"web-1", "ImagePullBackOff"}},
		Pending:     []StuckPod{{"db-0", "Unschedulable"}},
	}}
	d.Observe("dev", time.Now(), in)
	got := d.Observe("dev", time.Now(), in)
	if len(got) != 2 {
		t.Fatalf("got %+v", got)
	}
	pending, bad := got[0], got[1]
	if bad.Metric != "unstartable_pod_count" || bad.Severity != SeverityHigh || bad.Resource != "pod/web-1" ||
		bad.Message != "1 pod can't start in namespace vcluster-acme: web-1 (ImagePullBackOff)" {
		t.Errorf("bad image: %+v", bad)
	}
	if pending.Metric != "pending_pod_count" || pending.Severity != SeverityMedium ||
		pending.Message != "1 pod still waiting to start in namespace vcluster-acme: db-0 (Unschedulable)" {
		t.Errorf("pending: %+v", pending)
	}
}
