package chplan

import "time"

// TimeSeriesScan reads one Prometheus selector from a ClickHouse TimeSeries
// table and exposes the canonical metrics row shape used by the shared plan.
type TimeSeriesScan struct {
	Table    string
	Selector string
	Start    time.Time
	End      time.Time
}

func (*TimeSeriesScan) planNode() {}

func (*TimeSeriesScan) Children() []Node { return nil }

func (s *TimeSeriesScan) Equal(other Node) bool {
	o, ok := other.(*TimeSeriesScan)
	return ok && s.Table == o.Table && s.Selector == o.Selector && s.Start.Equal(o.Start) && s.End.Equal(o.End)
}
