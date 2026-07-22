package main

import (
	"testing"

	"github.com/tsouza/cerberus/internal/schema"
	"github.com/tsouza/cerberus/internal/schema/ddl"
)

// TestAutoCreateSignals_TimeSeriesLeavesMetricsOperatorOwned pins that native
// TimeSeries metrics mode auto-creates only the OTel logs and traces tables:
// the metrics table is operator-owned, so cerberus must never mint it.
func TestAutoCreateSignals_TimeSeriesLeavesMetricsOperatorOwned(t *testing.T) {
	got := autoCreateSignals(schema.DefaultTimeSeriesMetrics("prometheus"))
	if len(got) != 2 || got[0] != ddl.Logs || got[1] != ddl.Traces {
		t.Fatalf("signals = %v; want logs and traces", got)
	}
}
