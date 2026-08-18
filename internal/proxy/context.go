package proxy

import (
	"context"

	"github.com/faultgate/faultgate/internal/routing"
)

func withRoute(ctx context.Context, route *routing.Route) context.Context {
	return context.WithValue(ctx, routeKey, route)
}

func routeFromContext(ctx context.Context) *routing.Route {
	return ctx.Value(routeKey).(*routing.Route)
}

type requestState struct {
	requestID        uint64
	selectedUpstream string
	retries          int
	body             []byte
	bodyComplete     bool
	bodyPresent      bool
	retryableBody    bool
	faultInjected    bool
	policyRejected   bool
}

func withRequestState(ctx context.Context, state *requestState) context.Context {
	return context.WithValue(ctx, requestStateKey, state)
}

func requestStateFromContext(ctx context.Context) *requestState {
	return ctx.Value(requestStateKey).(*requestState)
}
