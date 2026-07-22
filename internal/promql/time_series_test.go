package promql

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/prometheus/promql/parser"

	"github.com/tsouza/cerberus/internal/chplan"
	"github.com/tsouza/cerberus/internal/chsql"
	"github.com/tsouza/cerberus/internal/schema"
)

func TestTimeSeriesSelectorLowersToBoundedNativeScan(t *testing.T) {
	p := parser.NewParser(parser.Options{})
	expr, err := p.ParseExpr(`rate(http_requests_total{job="api"}[5m] offset 1h)`)
	if err != nil {
		t.Fatal(err)
	}
	eval := time.Date(2026, 7, 22, 12, 0, 0, 0, time.UTC)
	plan, err := LowerAt(context.Background(), expr, schema.DefaultTimeSeriesMetrics("prometheus"), eval, eval)
	if err != nil {
		t.Fatalf("LowerAt: %v", err)
	}
	var scan *chplan.TimeSeriesScan
	chplan.Walk(plan, func(n chplan.Node) bool {
		if v, ok := n.(*chplan.TimeSeriesScan); ok {
			scan = v
		}
		return true
	})
	if scan == nil {
		t.Fatal("plan has no TimeSeriesScan")
	}
	if scan.Selector != `http_requests_total{job="api"}` {
		t.Errorf("selector = %q", scan.Selector)
	}
	if want := eval.Add(-time.Hour - 5*time.Minute + time.Millisecond); !scan.Start.Equal(want) {
		t.Errorf("start = %s, want %s", scan.Start, want)
	}
	if want := eval.Add(-time.Hour); !scan.End.Equal(want) {
		t.Errorf("end = %s, want %s", scan.End, want)
	}

	sql, args, err := chsql.Emit(context.Background(), plan)
	if err != nil {
		t.Fatalf("Emit: %v", err)
	}
	for _, want := range []string{
		"timeSeriesSelector(`prometheus`",
		"timeSeriesTags(`prometheus`) WHERE `id` IN (SELECT `id` FROM timeSeriesSelector(`prometheus`",
		"Map(String, String)",
		"DateTime64(9)",
	} {
		if !strings.Contains(sql, want) {
			t.Errorf("SQL missing %q:\n%s", want, sql)
		}
	}
	if len(args) == 0 || args[0] != scan.Selector {
		t.Errorf("args = %#v, want selector first", args)
	}
}

func TestTimeSeriesHistogramQuantileUsesClickHouseAggregate(t *testing.T) {
	p := parser.NewParser(parser.Options{})
	expr, err := p.ParseExpr(`histogram_quantile(0.9, sum by (le) (rate(request_duration_bucket[5m])))`)
	if err != nil {
		t.Fatal(err)
	}
	eval := time.Date(2026, 7, 22, 12, 0, 0, 0, time.UTC)
	plan, err := LowerAt(context.Background(), expr, schema.DefaultTimeSeriesMetrics("prometheus"), eval, eval)
	if err != nil {
		t.Fatalf("LowerAt: %v", err)
	}
	var found bool
	chplan.Walk(plan, func(n chplan.Node) bool {
		if agg, ok := n.(*chplan.Aggregate); ok {
			for _, fn := range agg.AggFuncs {
				found = found || fn.Name == "quantilePrometheusHistogram"
			}
		}
		return true
	})
	if !found {
		t.Fatal("plan does not use quantilePrometheusHistogram")
	}
}

func TestTimeSeriesInfoSyntheticSelectorGetsEvaluationBounds(t *testing.T) {
	p := parser.NewParser(parser.Options{EnableExperimentalFunctions: true})
	expr, err := p.ParseExpr(`info(vector(1))`)
	if err != nil {
		t.Fatal(err)
	}
	eval := time.Date(2026, 7, 22, 12, 0, 0, 0, time.UTC)
	plan, err := LowerAt(context.Background(), expr, schema.DefaultTimeSeriesMetrics("prometheus"), eval, eval)
	if err != nil {
		t.Fatalf("LowerAt: %v", err)
	}
	var scan *chplan.TimeSeriesScan
	chplan.Walk(plan, func(n chplan.Node) bool {
		if v, ok := n.(*chplan.TimeSeriesScan); ok {
			scan = v
		}
		return true
	})
	if scan == nil {
		t.Fatal("plan has no synthetic info TimeSeriesScan")
	}
	if want := eval.Add(-instantLookback + time.Millisecond); !scan.Start.Equal(want) {
		t.Errorf("start = %s, want %s", scan.Start, want)
	}
	if !scan.End.Equal(eval) {
		t.Errorf("end = %s, want %s", scan.End, eval)
	}
}

func TestTimeSeriesContextFreeLowerRejected(t *testing.T) {
	p := parser.NewParser(parser.Options{})
	expr, err := p.ParseExpr("up")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Lower(context.Background(), expr, schema.DefaultTimeSeriesMetrics("prometheus")); err == nil {
		t.Fatal("expected time-aware lowering error")
	}
}
