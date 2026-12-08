package k8s

import (
	"bytes"
	"context"
	"fmt"
	"image/png"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

const metricsNamespace = "weiche-test-metrics"

func collectMetrics(t *testing.T, start time.Time, family string) {
	t.Helper()
	kube := []string{"-n", metricsNamespace}
	command(t, "kubectl", "create", "namespace", metricsNamespace)
	command(t, "kubectl", append(kube, "create", "configmap", "weiche-scrape-job", "--from-file=../../charts/weiche/prometheus/weiche.yaml")...)
	command(t, "kubectl", append(kube, "apply", "-f", "prometheus.yaml")...)
	command(t, "kubectl", append(kube, "rollout", "status", "deployment/prometheus", "--timeout=2m")...)

	t.Cleanup(func() {
		// Leave time for the last requests to be scraped before fixing the end.
		end := time.Now().Add(4 * time.Second)
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
		defer cancel()
		dir := os.Getenv("K8S_REPORT_DIR")
		if dir == "" {
			dir = filepath.Join("..", "..", "target", "k8s-report", family)
		}
		report := filepath.Join(dir, "weiche-"+start.UTC().Format("20060102T150405.000000000Z")+".png")
		if err := renderMetrics(ctx, start, end, report); err != nil {
			t.Errorf("render Kubernetes metrics: %v", err)
			return
		}
		t.Logf("Kubernetes metrics dashboard: %s", report)
	})
}

func renderMetrics(ctx context.Context, start, end time.Time, report string) error {
	for _, args := range [][]string{
		{"create", "configmap", "weiche-dashboard", "--from-file=../../charts/weiche/grafana/weiche.json"},
		{"apply", "-f", "grafana.yaml"},
		{"rollout", "status", "deployment/grafana", "--timeout=3m"},
	} {
		cmd := exec.CommandContext(ctx, "kubectl", append([]string{"-n", metricsNamespace}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("%v: %w\n%s", cmd.Args, err, out)
		}
	}

	select {
	case <-time.After(time.Until(end)):
	case <-ctx.Done():
		return ctx.Err()
	}
	query := url.Values{
		"from":           {strconv.FormatInt(start.UnixMilli(), 10)},
		"to":             {strconv.FormatInt(end.UnixMilli(), 10)},
		"var-datasource": {"prometheus"},
		"tz":             {"UTC"},
		"width":          {"1600"},
		"height":         {"2650"},
		"timeout":        {"50"},
	}
	path := "/api/v1/namespaces/" + metricsNamespace + "/services/http:grafana:3000/proxy/render/d/weiche/weiche?"
	cmd := exec.CommandContext(ctx, "kubectl", "get", "--raw", path+query.Encode())
	cmd.Stderr = os.Stderr
	data, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("fetch Grafana dashboard: %w", err)
	}
	if _, err := png.DecodeConfig(bytes.NewReader(data)); err != nil {
		return fmt.Errorf("decode Grafana dashboard: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(report), 0755); err != nil {
		return err
	}
	return os.WriteFile(report, data, 0644)
}
