package anomaly

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

const (
	// A problem must show in two of the last three checks, so a pod that
	// crashes once while its dependencies start isn't reported. Three clean
	// checks in a row end it.
	podChecksKept = 3
	// failedPodsHigh is how many failed pods make it more than a one-off,
	// such as a Job that failed.
	failedPodsHigh = 3
	// podsNamed keeps the message readable.
	podsNamed = 5
)

// NamespacePods is one namespace's failing pods at one check.
type NamespacePods struct {
	Namespace    string
	CrashLooping []string // pod names
	Failed       int
	Unstartable  []StuckPod // can't start: a bad image, a missing Secret
	Pending      []StuckPod // still waiting: no node has room, a volume isn't ready
}

// StuckPod is a pod that hasn't started, and why.
type StuckPod struct{ Name, Reason string }

// Metrics for pods that haven't started. Unlike the others these have no
// cluster-wide version.
const (
	metricUnstartable = "unstartable_pod_count"
	metricPending     = "pending_pod_count"
)

// PodFailureDetector reports failing pods by namespace, so a problem can be
// traced to the tenant it belongs to. The Detector only sees cluster totals.
//
// Each problem is reported once, and again only if it spreads to more pods:
// every report may start an AI investigation that its owner pays for.
// State is in memory, so a problem is reported again after a restart.
// Not safe for concurrent use.
type PodFailureDetector struct {
	problems map[podProblemKey]*podProblem
}

type podProblemKey struct{ namespace, metric string }

type podProblem struct {
	counts   []int // the latest checks, oldest first
	reported int   // the count last reported; 0 before the first report
	pods     []string
	reasons  map[string]string // by pod, for pods that haven't started
}

func NewPodFailureDetector() *PodFailureDetector {
	return &PodFailureDetector{problems: map[podProblemKey]*podProblem{}}
}

// Observe takes one check of every namespace and returns what to report.
func (d *PodFailureDetector) Observe(clusterID string, at time.Time, namespaces []NamespacePods) []AnomalyEvent {
	now := map[podProblemKey]int{}
	pods := map[podProblemKey][]string{}
	reasons := map[podProblemKey]map[string]string{}
	for _, n := range namespaces {
		if len(n.CrashLooping) > 0 {
			k := podProblemKey{n.Namespace, "crash_loop_count"}
			now[k], pods[k] = len(n.CrashLooping), n.CrashLooping
		}
		if n.Failed > 0 {
			now[podProblemKey{n.Namespace, "failed_pod_count"}] = n.Failed
		}
		for metric, stuck := range map[string][]StuckPod{metricUnstartable: n.Unstartable, metricPending: n.Pending} {
			k := podProblemKey{n.Namespace, metric}
			for _, p := range stuck {
				if reasons[k] == nil {
					reasons[k] = map[string]string{}
				}
				reasons[k][p.Name] = p.Reason
				pods[k] = append(pods[k], p.Name)
				now[k]++
			}
		}
	}
	for k := range now {
		if d.problems[k] == nil {
			d.problems[k] = &podProblem{}
		}
	}

	var events []AnomalyEvent
	for k, p := range d.problems {
		if now[k] > 0 {
			p.pods, p.reasons = pods[k], reasons[k]
		}
		p.counts = append(p.counts, now[k])
		if len(p.counts) > podChecksKept {
			p.counts = p.counts[1:]
		}
		count := secondLargest(p.counts)
		if len(p.counts) == podChecksKept && largest(p.counts) == 0 {
			delete(d.problems, k)
			continue
		}
		if count <= p.reported {
			continue
		}
		ev := AnomalyEvent{
			ClusterID:  clusterID,
			Namespace:  k.namespace,
			Metric:     k.metric,
			Value:      float64(count),
			Baseline:   float64(p.reported),
			Severity:   podSeverity(k.metric, count),
			Message:    podMessage(k, count, p),
			DetectedAt: at,
		}
		if len(p.pods) > 0 {
			ev.Resource = "pod/" + p.pods[0]
		}
		p.reported = count
		events = append(events, ev)
	}
	sort.Slice(events, func(i, j int) bool {
		a, b := events[i], events[j]
		if a.Namespace != b.Namespace {
			return a.Namespace < b.Namespace
		}
		return a.Metric < b.Metric
	})
	return events
}

// IsPodFailure reports whether metric is a cluster total that
// PodFailureDetector covers by namespace.
func IsPodFailure(metric string) bool {
	return metric == "crash_loop_count" || metric == "failed_pod_count"
}

func podSeverity(metric string, count int) Severity {
	switch metric {
	case "crash_loop_count", metricUnstartable:
		return SeverityHigh
	case "failed_pod_count":
		if count >= failedPodsHigh {
			return SeverityHigh
		}
	}
	// Pending pods may only be waiting for a node, so they don't start an
	// investigation.
	return SeverityMedium
}

func podMessage(k podProblemKey, count int, p *podProblem) string {
	what := "failed"
	switch k.metric {
	case metricUnstartable:
		what = "can't start"
	case metricPending:
		what = "still waiting to start"
	case "crash_loop_count":
		what = "keep crashing"
		if count == 1 {
			what = "keeps crashing"
		}
	}
	noun := "pods"
	if count == 1 {
		noun = "pod"
	}
	msg := fmt.Sprintf("%d %s %s in namespace %s", count, noun, what, k.namespace)
	named := make([]string, 0, podsNamed)
	for _, pod := range p.pods {
		if len(named) == podsNamed {
			break
		}
		if r := p.reasons[pod]; r != "" {
			pod += " (" + r + ")"
		}
		named = append(named, pod)
	}
	if len(named) > 0 {
		msg += ": " + strings.Join(named, ", ")
	}
	return msg
}

func largest(v []int) int {
	m := 0
	for _, n := range v {
		m = max(m, n)
	}
	return m
}

// secondLargest is the count reached in at least two of the checks.
func secondLargest(v []int) int {
	first, second := 0, 0
	for _, n := range v {
		if n > first {
			first, second = n, first
		} else if n > second {
			second = n
		}
	}
	return second
}
