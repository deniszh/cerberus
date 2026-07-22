package promql

import (
	"fmt"
	"math"
	"time"

	"github.com/prometheus/prometheus/promql/parser"
)

// withTimeSeriesBounds computes the same conservative storage interval
// Prometheus uses before evaluating selectors. Keeping this small visitor here
// preserves Cerberus's parser-only production dependency boundary.
func withTimeSeriesBounds(expr parser.Expr, ctx lowerCtx) (lowerCtx, error) {
	if ctx.start.IsZero() || ctx.end.IsZero() {
		return ctx, fmt.Errorf("promql: native TimeSeries source requires query evaluation time context (use LowerAt)")
	}
	minTS, maxTS := int64(math.MaxInt64), int64(math.MinInt64)
	var evalRange time.Duration
	parser.Inspect(expr, func(node parser.Node, path []parser.Node) error {
		switch n := node.(type) {
		case *parser.MatrixSelector:
			evalRange = n.Range
		case *parser.VectorSelector:
			start, end := timeRangeForSelector(ctx, n, path, evalRange)
			if start < minTS {
				minTS = start
			}
			if end > maxTS {
				maxTS = end
			}
			evalRange = 0
		}
		return nil
	})
	if maxTS == math.MinInt64 {
		return ctx, nil
	}
	ctx.timeSeriesStart = time.UnixMilli(minTS).UTC()
	ctx.timeSeriesEnd = time.UnixMilli(maxTS).UTC()
	return ctx, nil
}

func timeRangeForSelector(ctx lowerCtx, n *parser.VectorSelector, path []parser.Node, evalRange time.Duration) (int64, int64) {
	start, end := ctx.start.UnixMilli(), ctx.end.UnixMilli()
	subOffset, subRange, subTS := timeSeriesSubqueryTimes(path, ctx)
	if subTS != nil {
		start, end = *subTS, *subTS
	}

	switch {
	case n.Timestamp != nil:
		start, end = *n.Timestamp, *n.Timestamp
	case n.StartOrEnd == parser.START:
		start, end = ctx.start.UnixMilli(), ctx.start.UnixMilli()
	case n.StartOrEnd == parser.END:
		start, end = ctx.end.UnixMilli(), ctx.end.UnixMilli()
	default:
		start -= durationMillis(subOffset + subRange)
		end -= durationMillis(subOffset)
	}

	if evalRange == 0 {
		start -= durationMillis(instantLookback) - 1
	} else {
		start -= durationMillis(evalRange) - 1
	}
	start -= durationMillis(n.OriginalOffset)
	end -= durationMillis(n.OriginalOffset)
	return start, end
}

func timeSeriesSubqueryTimes(path []parser.Node, ctx lowerCtx) (time.Duration, time.Duration, *int64) {
	var offset, queryRange time.Duration
	var timestamp *int64
	for _, node := range path {
		sub, ok := node.(*parser.SubqueryExpr)
		if !ok {
			continue
		}
		offset += sub.OriginalOffset
		queryRange += sub.Range
		var ts int64
		switch {
		case sub.Timestamp != nil:
			ts = *sub.Timestamp
		case sub.StartOrEnd == parser.START:
			ts = ctx.start.UnixMilli()
		case sub.StartOrEnd == parser.END:
			ts = ctx.end.UnixMilli()
		default:
			continue
		}
		offset = sub.OriginalOffset
		queryRange = sub.Range
		timestamp = &ts
	}
	return offset, queryRange, timestamp
}

func durationMillis(d time.Duration) int64 { return int64(d / time.Millisecond) }
