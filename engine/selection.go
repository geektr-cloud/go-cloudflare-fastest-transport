package engine

import "context"

// SelectionObserver receives the value selected for one RoundTrip. The callback
// runs synchronously after selection and before the upstream exchange. A panic
// is recovered and does not affect the request.
type SelectionObserver func(Edge)

type selectionObserverKey struct{}
type excludedEdgesKey struct{}
type excludedEdgeSet map[Edge]struct{}

// WithSelectionObserver registers an observer for the selected edge. A nil
// observer disables observation for requests using the returned context.
func WithSelectionObserver(ctx context.Context, observer SelectionObserver) context.Context {
	return context.WithValue(ctx, selectionObserverKey{}, observer)
}

// WithExcludedEdges adds edges that selection must skip. Exclusions are matched
// by PoolID and IP, apply only inside Top-N, and accumulate across calls.
func WithExcludedEdges(ctx context.Context, edges ...Edge) context.Context {
	merged := make(excludedEdgeSet)
	if previous, ok := ctx.Value(excludedEdgesKey{}).(excludedEdgeSet); ok {
		for edge := range previous {
			merged[edge] = struct{}{}
		}
	}
	for _, edge := range edges {
		merged[edge] = struct{}{}
	}
	return context.WithValue(ctx, excludedEdgesKey{}, merged)
}

func selectionObserver(ctx context.Context) SelectionObserver {
	observer, _ := ctx.Value(selectionObserverKey{}).(SelectionObserver)
	return observer
}

func excludedEdges(ctx context.Context) excludedEdgeSet {
	excluded, _ := ctx.Value(excludedEdgesKey{}).(excludedEdgeSet)
	return excluded
}

func observeSelection(ctx context.Context, edge Edge) {
	observer := selectionObserver(ctx)
	if observer == nil {
		return
	}
	defer func() {
		_ = recover()
	}()
	observer(edge)
}
