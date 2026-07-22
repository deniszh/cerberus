package promql

import (
	"fmt"

	"github.com/prometheus/prometheus/promql/parser"

	"github.com/tsouza/cerberus/internal/chplan"
	"github.com/tsouza/cerberus/internal/schema"
)

func lowerTimeSeriesVectorSelector(v *parser.VectorSelector, s schema.Metrics, ctx lowerCtx) (chplan.Node, error) {
	if s.TimeSeriesTable == "" || ctx.timeSeriesStart.IsZero() || ctx.timeSeriesEnd.IsZero() {
		return nil, fmt.Errorf("promql: incomplete native TimeSeries source configuration")
	}
	selector := *v
	selector.Timestamp = nil
	selector.OriginalOffset = 0
	selector.Offset = 0
	selector.StartOrEnd = 0
	input := chplan.Node(&chplan.TimeSeriesScan{
		Table:    s.TimeSeriesTable,
		Selector: selector.String(),
		Start:    ctx.timeSeriesStart,
		End:      ctx.timeSeriesEnd,
	})

	anchor, err := selectorAnchor(v, ctx)
	if err != nil {
		return nil, err
	}
	if ctx.inRangeVector {
		if hasModifier(v) {
			return &chplan.Filter{Input: input, Predicate: timeBoundExpr(s.TimestampColumn, anchor)}, nil
		}
		return input, nil
	}
	if ctx.step > 0 && !ctx.start.IsZero() && !ctx.end.IsZero() {
		if hasAbsoluteAt(v) {
			return wrapRangeAbsoluteAtBroadcast(input, nil, anchor, ctx, s), nil
		}
		return wrapRangeLatestPerSeries(input, nil, anchor, ctx, s), nil
	}
	if ctx.metadataFullRange {
		return wrapMetadataFullRange(input, nil, ctx.start, ctx.end, s), nil
	}
	return wrapInstantLatestPerSeries(input, nil, anchor, s), nil
}

func lowerTimeSeriesHistogramQuantile(arg parser.Expr, phi phiArg, s schema.Metrics, ctx lowerCtx) (chplan.Node, error) {
	input, err := lower(arg, s, ctx)
	if err != nil {
		return nil, err
	}
	le := &chplan.MapAccess{
		Map: &chplan.ColumnRef{Name: s.AttributesColumn},
		Key: &chplan.LitString{V: "le"},
	}
	bound := &chplan.FuncCall{Name: "toFloat64OrNull", Args: []chplan.Expr{le}}
	input = &chplan.Filter{
		Input: input,
		Predicate: &chplan.Binary{
			Op: chplan.OpAnd,
			Left: &chplan.FuncCall{
				Name: "mapContains",
				Args: []chplan.Expr{&chplan.ColumnRef{Name: s.AttributesColumn}, &chplan.LitString{V: "le"}},
			},
			Right: &chplan.FuncCall{Name: "isNotNull", Args: []chplan.Expr{bound}},
		},
	}
	attrs := &chplan.MapWithoutKeys{
		Map:  &chplan.ColumnRef{Name: s.AttributesColumn},
		Keys: []string{"le"},
	}
	param := chplan.Expr(&chplan.LitFloat{V: phi.lit})
	if phi.expr != nil {
		param = phi.expr
	}
	agg := &chplan.Aggregate{
		Input:          input,
		GroupBy:        []chplan.Expr{attrs, &chplan.ColumnRef{Name: s.TimestampColumn}},
		GroupByAliases: []string{s.AttributesColumn, s.TimestampColumn},
		AggFuncs: []chplan.AggFunc{{
			Name:   "quantilePrometheusHistogram",
			Params: []chplan.Expr{param},
			Args:   []chplan.Expr{bound, &chplan.ColumnRef{Name: s.ValueColumn}},
			Alias:  s.ValueColumn,
		}},
	}
	return &chplan.Project{
		Input: agg,
		Projections: []chplan.Projection{
			{Expr: &chplan.LitString{V: ""}, Alias: s.MetricNameColumn},
			{Expr: &chplan.ColumnRef{Name: s.AttributesColumn}, Alias: s.AttributesColumn},
			{Expr: &chplan.ColumnRef{Name: s.TimestampColumn}, Alias: s.TimestampColumn},
			{Expr: &chplan.ColumnRef{Name: s.ValueColumn}, Alias: s.ValueColumn},
		},
	}, nil
}
