//go:build e2e_timeseries

// Native ClickHouse TimeSeries metrics source, end-to-end against the REAL
// cerberus binary. Complements the in-process integration test
// (internal/api/prom/handler_timeseries_integration_test.go): this drives the
// actual container — config parsing, the startup requirements preflight in
// native mode, and the per-request allow_experimental_time_series_table plumbing
// through the real HTTP server.
//
// Stack: `just e2e-timeseries` brings up the docker-compose `timeseries` profile
// (ClickHouse 26.6 + otel-collector + a seed-timeseries one-shot that provisions
// the native table + a cerberus-timeseries head at :8082), runs this test, tears
// it down.
//
// Build tag `e2e_timeseries` is DISTINCT from `e2e` on purpose: the k3d
// `just e2e-run` (-tags=e2e) targets a 25.8 stack that predates the TimeSeries
// engine (25.10+), so this test must never run there. It is local-only and wired
// into no CI workflow.
package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"testing"
	"time"
)

// tsBaseURL is the native-mode cerberus head. Defaults to the compose
// `timeseries` profile's published port; override via CERBERUS_TIMESERIES_URL.
func tsBaseURL() string {
	if v := os.Getenv("CERBERUS_TIMESERIES_URL"); v != "" {
		return v
	}
	return "http://localhost:8082"
}

func TestTimeSeriesNativeInstant(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var env struct {
		Status string `json:"status"`
		Data   struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]string `json:"metric"`
				Value  [2]any            `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	tsGetJSON(ctx, t, "/api/v1/query?query=up", &env)

	if env.Status != "success" {
		t.Fatalf("status: got %q, want success", env.Status)
	}
	if env.Data.ResultType != "vector" {
		t.Fatalf("resultType: got %q, want vector", env.Data.ResultType)
	}
	if len(env.Data.Result) == 0 {
		t.Fatalf("expected at least one `up` series; got 0")
	}
	for _, s := range env.Data.Result {
		if s.Metric["__name__"] != "up" {
			t.Errorf("series missing __name__=up; got %+v", s.Metric)
		}
		if _, ok := s.Metric["job"]; !ok {
			t.Errorf("series missing job label; got %+v", s.Metric)
		}
	}
}

func TestTimeSeriesNativeRangeRate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	now := time.Now().Unix()
	v := url.Values{}
	v.Set("query", "rate(http_requests_total[1m])")
	v.Set("start", fmt.Sprintf("%d", now-300))
	v.Set("end", fmt.Sprintf("%d", now))
	v.Set("step", "30")

	var env struct {
		Status string `json:"status"`
		Data   struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]string `json:"metric"`
				Values [][]any           `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	tsGetJSON(ctx, t, "/api/v1/query_range?"+v.Encode(), &env)

	if env.Status != "success" {
		t.Fatalf("status: got %q, want success", env.Status)
	}
	if env.Data.ResultType != "matrix" {
		t.Fatalf("resultType: got %q, want matrix", env.Data.ResultType)
	}
	if len(env.Data.Result) == 0 {
		t.Fatalf("expected at least one rate() series; got 0")
	}
}

func TestTimeSeriesNativeSeries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var env struct {
		Status string              `json:"status"`
		Data   []map[string]string `json:"data"`
	}
	tsGetJSON(ctx, t, "/api/v1/series?match%5B%5D=up", &env)

	if env.Status != "success" {
		t.Fatalf("status: got %q, want success", env.Status)
	}
	if len(env.Data) == 0 {
		t.Fatalf("expected at least one `up` label set; got 0")
	}
}

func TestTimeSeriesNativeLabels(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var env struct {
		Status string   `json:"status"`
		Data   []string `json:"data"`
	}
	tsGetJSON(ctx, t, "/api/v1/labels", &env)

	if env.Status != "success" {
		t.Fatalf("status: got %q, want success", env.Status)
	}
	for _, want := range []string{"__name__", "job"} {
		if !tsContains(env.Data, want) {
			t.Errorf("/labels missing %q; got %v", want, env.Data)
		}
	}
}

func TestTimeSeriesNativeNameValues(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var env struct {
		Status string   `json:"status"`
		Data   []string `json:"data"`
	}
	tsGetJSON(ctx, t, "/api/v1/label/__name__/values", &env)

	if env.Status != "success" {
		t.Fatalf("status: got %q, want success", env.Status)
	}
	for _, want := range []string{"up", "http_requests_total"} {
		if !tsContains(env.Data, want) {
			t.Errorf("/label/__name__/values missing %q; got %v", want, env.Data)
		}
	}
}

// TestTimeSeriesNativeExemplarsEmpty pins the documented behaviour: the
// TimeSeries engine has no exemplar target, so cerberus returns an empty
// success rather than an error.
func TestTimeSeriesNativeExemplarsEmpty(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	now := time.Now().Unix()
	path := fmt.Sprintf("/api/v1/query_exemplars?query=up&start=%d&end=%d", now-300, now)
	var env struct {
		Status string `json:"status"`
		Data   []any  `json:"data"`
	}
	tsGetJSON(ctx, t, path, &env)

	if env.Status != "success" {
		t.Fatalf("status: got %q, want success", env.Status)
	}
	if len(env.Data) != 0 {
		t.Errorf("exemplars: want empty data, got %v", env.Data)
	}
}

// tsGetJSON issues a GET against the native head, fails on dial / non-200
// (echoing the body so an upstream ClickHouse error surfaces), and decodes.
func tsGetJSON(ctx context.Context, t *testing.T, path string, v any) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, tsBaseURL()+path, nil)
	if err != nil {
		t.Fatalf("new request %q: %v", path, err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s: status %d; body=%s", path, resp.StatusCode, string(body))
	}
	if err := json.Unmarshal(body, v); err != nil {
		t.Fatalf("GET %s: decode: %v; body=%s", path, err, string(body))
	}
}

func tsContains(haystack []string, needle string) bool {
	for _, h := range haystack {
		if h == needle {
			return true
		}
	}
	return false
}
