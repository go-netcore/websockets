// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package websockets

import (
	"github.com/go-netcore/abs/http"
	"github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core"
	"github.com/go-netcore/ginject"
	"github.com/go-netcore/websockets/internal"
)

type IWebSocket = websockets.IWebSocket
type Options = websockets.Options
type IWebSocketCloseError = websockets.IWebSocketCloseError
type WebSocketCloseStatus = websockets.WebSocketCloseStatus
type WebSocketState = websockets.WebSocketState
type WebSocketMessageType = websockets.WebSocketMessageType

// AddWebSocketsHub register websocket-hub components to DI container.
func AddWebSocketsHub(services ginject.IServiceCollection) {
	ginject.AddSingleton[*HubClients, *HubClients](services)
	ginject.AddSingleton[IHubGroup, *internal.HubGroup](services)
	ginject.AddTransient[IHubContext, *hubContext](services)
}

// UseWebSockets register websocket middleware to HTTP pipeline.
func UseWebSockets(configure func(options *Options), app http.IApplicationBuilder) {
	options := core.New[*Options]()
	if configure != nil {
		configure(options)
	}
	app.UseMiddleware(&webSocketMiddleware{}, options)
}

// UseWebSocketsHub register the websocket hub middleware, it is
// necessary to call the AddWebSocketsHub method to register the
// necessary dependency services, and use UseWebSockets to register
// the necessary middleware for websocket. The generic parameter
// ‘THub’ is the implementation class of the IHub that inherits
// the Hub abstract class, and the parameter path is the routing
// address of the endpoint of the request connection.
//
// The registration order must be after UseWebSockets.
func UseWebSocketsHub[THub IHub](path string, app http.IApplicationBuilder) {
	UseWebSocketsHubCore(core.TypeOf[THub](), path, app)
}

// UseWebSocketsHubCore register the websocket hub middleware, it
// is necessary to call the AddWebSocketsHub method to register the
// necessary dependency services, and use UseWebSockets to register
// the necessary middleware for websocket. The parameter hubType is
// the type information of the implementation class of the IHub
// interface that inherits the Hub abstract class (obtained through
// core.TypeOf[]), and the parameter path is the routing address of
// the endpoint of the request connection.
//
// The registration order must be after UseWebSockets.
func UseWebSocketsHubCore(hubType core.Type, path string, app http.IApplicationBuilder) {
	if !hubType.AssignableTo(core.TypeOf[IHub]()) {
		panic("argument 'hubType' not assignable to websockets.IHub")
	}
	app.MapWhen(func(context http.IHttpContext) bool {
		return context.Request().Path().Get() == path
	}, func(scope http.IApplicationBuilder) {
		scope.UseMiddleware(&webSocketHubMiddleware{}, hubType)
	})
}
