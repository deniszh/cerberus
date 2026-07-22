//go:build integration

// Native ClickHouse TimeSeries metrics source, end-to-end against a REAL
// TimeSeries engine — the layer no CI lane covers.
//
// Commit 606c5fc added the CERBERUS_METRICS_SOURCE=timeseries path (native
// selector lowering via timeSeriesSelector / timeSeriesTags / timeSeriesMetrics,
// the quantilePrometheusHistogram aggregate, and the per-request
// allow_experimental_time_series_table setting). Every other layer asserts that
// SQL only with strings.Contains — it is never executed against ClickHouse,
// because the engine needs CH 25.10+ and the standard test substrates (chDB
// 25.8, the 25.8-alpine integration containers, the 25.8 compat harnesses) sit
// below that floor.
//
// This test closes that gap: it spins ClickHouse 26.6 (matches the compose
// quickstart pin / versions.yaml quickstart_clickhouse), provisions a native
// TimeSeries table, seeds it, runs the boot preflight against the real engine,
// and drives the Prometheus HTTP surface through prom.New(DefaultTimeSeriesMetrics).
//
// Gated by the `integration` build tag (needs Docker) and — like
// handler_histogram_integration_test.go — NOT wired into any CI lane
// (internal/api/prom has no integration step). Run locally:
//
//	go test -tags=integration -run TestTimeSeriesNative ./internal/api/prom/
//
// NOTE: the exact INSERT dialect for the experimental TimeSeries engine
// (the `time_series` Array(Tuple(DateTime64(3), Float64)) column) is documented
// but engine-version sensitive; seedTimeSeriesFixture is the single place to
// adjust it if a given CH build rejects the flat insert form.

package prom_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	tcclickhouse "github.com/testcontainers/testcontainers-go/modules/clickhouse"

	"github.com/tsouza/cerberus/internal/api/prom"
	"github.com/tsouza/cerberus/internal/chclient"
	"github.com/tsouza/cerberus/internal/preflight"
	"github.com/tsouza/cerberus/internal/schema"
)

// tsTable is the native TimeSeries table name provisioned + read in this test.
const tsTable = "prometheus"

func TestTimeSeriesNative_Integration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// 26.6 (Ubuntu-base), NOT 25.8-alpine: the TimeSeries engine needs 25.10+,
	// and the alpine variant stalls in the entrypoint on CI runners (see the
	// docker-compose.yml note). Matches versions.yaml quickstart_clickhouse.
	container, err := tcclickhouse.Run(
		ctx,
		"clickhouse/clickhouse-server:26.6",
		tcclickhouse.WithUsername("cerberus"),
		tcclickhouse.WithPassword("cerberus"),
		tcclickhouse.WithDatabase("otel"),
	)
	if err != nil {
		t.Fatalf("start clickhouse: %v", err)
	}
	t.Cleanup(func() { _ = container.Terminate(ctx) })

	host, err := container.Host(ctx)
	if err != nil {
		t.Fatalf("host: %v", err)
	}
	port, err := container.MappedPort(ctx, "9000/tcp")
	if err != nil {
		t.Fatalf("port: %v", err)
	}

	cfg := chclient.Config{
		Addr:     host + ":" + port.Port(),
		Database: "otel",
		Username: "cerberus",
		Password: "cerberus",
	}

	// Provision + seed on a raw connection that carries the experimental
	// setting: the TimeSeries engine and its timeSeries* table functions are
	// experimental, so both the CREATE and the INSERT need the flag live. The
	// seeder is the "operator" here — cerberus never creates the native table.
	seedConn, err := clickhouse.Open(&clickhouse.Options{
		Addr:        []string{cfg.Addr},
		Auth:        clickhouse.Auth{Database: "otel", Username: "cerberus", Password: "cerberus"},
		DialTimeout: 10 * time.Second,
		Settings:    clickhouse.Settings{"allow_experimental_time_series_table": 1},
	})
	if err != nil {
		t.Fatalf("open seed conn: %v", err)
	}
	t.Cleanup(func() { _ = seedConn.Close() })

	if err := seedConn.Exec(ctx, "CREATE TABLE IF NOT EXISTS `"+tsTable+"` ENGINE = TimeSeries"); err != nil {
		t.Fatalf("create TimeSeries table: %v", err)
	}
	// Anchor seed + query to ONE host-computed timestamp instead of the
	// container's now64(): cerberus runs in-process on the host while
	// ClickHouse runs in a VM (Colima/Docker Desktop), so host↔VM clock skew
	// would otherwise push a now64()-stamped sample just past the host-now
	// query anchor and drop it. Seed a hair in the past for headroom.
	seedTime := time.Now().UTC().Truncate(time.Second).Add(-30 * time.Second)
	seedTimeSeriesFixture(ctx, t, seedConn, seedTime)

	client, err := chclient.New(cfg)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	metrics := schema.DefaultTimeSeriesMetrics(tsTable)

	// 1. Boot preflight against the REAL engine — exercises checkTimeSeries /
	// checkTimeSeriesTarget (engine == TimeSeries, the three targets + their
	// column types) and the WithTimeSeriesTableSetting plumbing on live
	// DESCRIBE probes. otel_logs / otel_traces are absent here (native mode
	// still validates them), so they land in the transient AbsentTables bucket
	// — not Fatal. The native table must NOT be absent: that proves its targets
	// were found and validated.
	res := preflight.Run(ctx, client, preflight.Requirements{
		Database: "otel",
		Metrics:  metrics,
		Logs:     schema.DefaultOTelLogs(),
		Traces:   schema.DefaultOTelTraces(),
	})
	if res.Fatal != nil {
		t.Fatalf("preflight fatal (native TimeSeries schema rejected by the real engine): %v", res.Fatal)
	}
	if tsContains(res.AbsentTables, tsTable) {
		t.Fatalf("preflight reported native table %q absent — targets not validated: %+v", tsTable, res)
	}

	h := prom.New(client, metrics, nil)
	mux := http.NewServeMux()
	h.Mount(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	evalTS := seedTime.Unix()

	// 2. Instant query: both `up` series, value 1, labels from the tags map. ---
	up := tsRunInstant(t, srv.URL, evalTS, "up")
	if len(up) != 2 {
		t.Fatalf("up: want 2 series, got %d: %+v", len(up), up)
	}
	for _, s := range up {
		if s.metric["__name__"] != "up" {
			t.Errorf("up series missing __name__=up: %+v", s.metric)
		}
		if s.metric["job"] != "api" {
			t.Errorf("up series missing job=api: %+v", s.metric)
		}
		if s.value != 1 {
			t.Errorf("up value = %v, want 1", s.value)
		}
	}

	// 3. Matcher pushed into timeSeriesSelector: only instance=a. ---
	one := tsRunInstant(t, srv.URL, evalTS, `up{instance="a"}`)
	if len(one) != 1 {
		t.Fatalf(`up{instance="a"}: want 1 series, got %d: %+v`, len(one), one)
	}

	// 4. Range rate() over the seeded counter — native scan + range window. ---
	mat := tsRunRange(t, srv.URL, "rate(http_requests_total[1m])", evalTS-300, evalTS, 30)
	if len(mat) == 0 {
		t.Fatalf("rate(http_requests_total[1m]): empty matrix")
	}

	// 5. /series. ---
	series := tsGetLabelSets(t, srv.URL, "/api/v1/series?match%5B%5D=up")
	if len(series) != 2 {
		t.Fatalf("/series match[]=up: want 2 label sets, got %d: %+v", len(series), series)
	}

	// 6. /labels. ---
	labels := tsGetStrings(t, srv.URL, "/api/v1/labels")
	for _, want := range []string{"__name__", "job", "instance"} {
		if !tsContains(labels, want) {
			t.Errorf("/labels missing %q: %v", want, labels)
		}
	}

	// 7. /label/__name__/values (MetricName column path). ---
	names := tsGetStrings(t, srv.URL, "/api/v1/label/__name__/values")
	for _, want := range []string{"up", "http_requests_total"} {
		if !tsContains(names, want) {
			t.Errorf("/label/__name__/values missing %q: %v", want, names)
		}
	}

	// 8. /label/job/values (tags-map path). ---
	jobs := tsGetStrings(t, srv.URL, "/api/v1/label/job/values")
	if !tsContains(jobs, "api") {
		t.Errorf("/label/job/values missing api: %v", jobs)
	}

	// 9. /metadata — 200 + success. Lenient on contents: the TimeSeries metrics
	// target is only populated when metadata is written, which the flat sample
	// insert may not do; assert the endpoint answers rather than the row set. ---
	tsAssertStatusSuccess(t, srv.URL, "/api/v1/metadata")

	// 10. /query_exemplars — the engine has no exemplar target, so cerberus
	// returns an empty success (never an error). ---
	exemplars := fmt.Sprintf("/api/v1/query_exemplars?query=up&start=%d&end=%d", evalTS-300, evalTS)
	tsAssertStatusSuccess(t, srv.URL, exemplars)
}

// seedTimeSeriesFixture inserts the deterministic fixture relative to a
// host-computed base timestamp: two `up` series (job=api, instance a/b) at
// value 1 for the instant path, and one ascending `http_requests_total` counter
// carrying four samples over the 90s ending at seedTime for the rate() range
// path. Explicit toDateTime64 literals (not now64()) keep sample timestamps on
// the SAME clock the test anchors its query to, so host↔container skew can't
// drop them. The engine keys a series by metric_name+tags, so the four counter
// samples coalesce into one series. The `time_series` column is
// Array(Tuple(DateTime64(3), Float64)).
func seedTimeSeriesFixture(ctx context.Context, t *testing.T, conn driver.Conn, seedTime time.Time) {
	t.Helper()
	at := func(offset time.Duration) string {
		return seedTime.Add(offset).Format("2006-01-02 15:04:05.000")
	}
	//nolint:gosec // G201: tsTable is a compile-time constant identifier; the timestamps are host-computed literals.
	stmt := fmt.Sprintf("INSERT INTO `%s` (metric_name, tags, time_series) VALUES "+
		"('up', map('job', 'api', 'instance', 'a'), [(toDateTime64('%s', 3), 1.0)]), "+
		"('up', map('job', 'api', 'instance', 'b'), [(toDateTime64('%s', 3), 1.0)]), "+
		"('http_requests_total', map('job', 'api', 'instance', 'a'), ["+
		"(toDateTime64('%s', 3), 100.0), "+
		"(toDateTime64('%s', 3), 130.0), "+
		"(toDateTime64('%s', 3), 160.0), "+
		"(toDateTime64('%s', 3), 190.0)])",
		tsTable, at(0), at(0), at(-90*time.Second), at(-60*time.Second), at(-30*time.Second), at(0))
	if err := conn.Exec(ctx, stmt); err != nil {
		t.Fatalf("seed TimeSeries fixture: %v", err)
	}
}

// --- Response helpers (ts-prefixed so they don't collide with the histogram
// integration test's helpers in the same package + build tag). ---

type tsInstantSeries struct {
	metric map[string]string
	value  float64
}

func tsRunInstant(t *testing.T, base string, evalTS int64, query string) []tsInstantSeries {
	t.Helper()
	u := fmt.Sprintf("%s/api/v1/query?query=%s&time=%d", base, url.QueryEscape(query), evalTS)
	var env struct {
		Status string `json:"status"`
		Error  string `json:"error"`
		Data   struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]string `json:"metric"`
				Value  [2]any            `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	tsGetJSON(t, u, &env)
	if env.Status != "success" {
		t.Fatalf("%s: status=%q err=%s", query, env.Status, env.Error)
	}
	out := make([]tsInstantSeries, 0, len(env.Data.Result))
	for _, s := range env.Data.Result {
		valStr, _ := s.Value[1].(string)
		var f float64
		if _, err := fmt.Sscanf(valStr, "%g", &f); err != nil {
			t.Fatalf("%s: parse value %q: %v", query, valStr, err)
		}
		out = append(out, tsInstantSeries{metric: s.Metric, value: f})
	}
	return out
}

func tsRunRange(t *testing.T, base, query string, start, end, step int64) []map[string]string {
	t.Helper()
	u := fmt.Sprintf("%s/api/v1/query_range?query=%s&start=%d&end=%d&step=%d",
		base, url.QueryEscape(query), start, end, step)
	var env struct {
		Status string `json:"status"`
		Error  string `json:"error"`
		Data   struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]string `json:"metric"`
				Values [][]any           `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	tsGetJSON(t, u, &env)
	if env.Status != "success" {
		t.Fatalf("%s (range): status=%q err=%s", query, env.Status, env.Error)
	}
	if env.Data.ResultType != "matrix" {
		t.Fatalf("%s (range): resultType=%q, want matrix", query, env.Data.ResultType)
	}
	out := make([]map[string]string, 0, len(env.Data.Result))
	for _, s := range env.Data.Result {
		out = append(out, s.Metric)
	}
	return out
}

func tsGetLabelSets(t *testing.T, base, path string) []map[string]string {
	t.Helper()
	var env struct {
		Status string              `json:"status"`
		Error  string              `json:"error"`
		Data   []map[string]string `json:"data"`
	}
	tsGetJSON(t, base+path, &env)
	if env.Status != "success" {
		t.Fatalf("%s: status=%q err=%s", path, env.Status, env.Error)
	}
	return env.Data
}

func tsGetStrings(t *testing.T, base, path string) []string {
	t.Helper()
	var env struct {
		Status string   `json:"status"`
		Error  string   `json:"error"`
		Data   []string `json:"data"`
	}
	tsGetJSON(t, base+path, &env)
	if env.Status != "success" {
		t.Fatalf("%s: status=%q err=%s", path, env.Status, env.Error)
	}
	return env.Data
}

func tsAssertStatusSuccess(t *testing.T, base, path string) {
	t.Helper()
	var env struct {
		Status string `json:"status"`
		Error  string `json:"error"`
	}
	tsGetJSON(t, base+path, &env)
	if env.Status != "success" {
		t.Fatalf("%s: status=%q err=%s", path, env.Status, env.Error)
	}
}

// tsGetJSON issues a GET, fails on dial / non-200 (echoing the body so an
// upstream ClickHouse error surfaces in CI), and decodes into v.
func tsGetJSON(t *testing.T, u string, v any) {
	t.Helper()
	resp, err := http.Get(u) //nolint:noctx,gosec // test helper; u is a test-constructed local URL
	if err != nil {
		t.Fatalf("GET %s: %v", u, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s: status=%d body=%s", u, resp.StatusCode, body)
	}
	if err := json.Unmarshal(body, v); err != nil {
		t.Fatalf("GET %s: decode: %v body=%s", u, err, body)
	}
}

func tsContains(hay []string, needle string) bool {
	for _, h := range hay {
		if h == needle {
			return true
		}
	}
	return false
}
