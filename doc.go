// Copyright (c) 2025 18lii. All rights reserved.
// Use of this source code is governed by the Apache License 2.0
// that can be found in the LICENSE file.

// Package websockets implements RFC 6455 WebSocket support for the
// GO-NETCORE HTTP pipeline.
//
// UseWebSockets installs an IHttpWebSocketFeature on requests that the host
// has marked as upgradable. The HTTP host must provide IHttpRequestFeature,
// IHttpUpgradeFeature, request services, and an IMiddlewareFactory; this
// package does not listen on TCP, perform TLS, or parse HTTP requests.
//
// # Basic upgrade
//
// Register the middleware before any component that accepts the upgrade:
//
//	websockets.UseWebSockets(func(options *websockets.Options) {
//		options.KeepAliveInterval().Set(30 * time.Second)
//		options.IdleTimeout().Set(2 * time.Minute)
//	}, app)
//
// The configured supervisor is available from the request context:
//
//	app.UseAsync(func(ctx http.IHttpContext, next http.RequestHandler) threading.Task {
//		supervisor := ctx.WebSocket()
//		if supervisor == nil || !supervisor.IsWebSocketRequest() {
//			return next(ctx)
//		}
//		return supervisor.AcceptWebSocketAsync().ContinueWithA2(func(ws websockets.IWebSocket, _ ...any) {
//			// Use ws.ReceiveAsync, ws.SendAsync, and ws.CloseAsync here.
//		})
//	})
//
// # Hub
//
// A Hub provides connection lifecycle callbacks and group/client broadcast
// management. Embed Hub and implement OnReceiveAsync:
//
//	type ChatHub struct {
//		websockets.Hub
//	}
//
//	func (h *ChatHub) OnReceiveAsync(messageType websockets.WebSocketMessageType, message []byte, err error) threading.Task {
//		if err != nil {
//			return threading.CompletedTask()
//		}
//		return h.Clients().Groups([]string{"room"}).SendStringAsync(string(message), nil, nil)
//	}
//
// Register the Hub services and middleware in this order:
//
//	websockets.AddWebSocketsHub(services)
//	websockets.UseWebSockets(nil, app)
//	websockets.UseWebSocketsHub[*ChatHub]("/chat", app)
//
// UseWebSocketsHub uses a MapWhen branch for the exact path. The branch
// short-circuits later outer middleware, so place authentication and any
// other handshake gate before it.
//
// # Configuration
//
// Options are snapshots. Configure them before accepting traffic and use
// Clone when a connection needs an independent copy. The defaults are:
//
//	KeepAliveInterval: 120s
//	Retry:             5
//	Read/write limit:  1 MiB
//	HandshakeTimeout:  30s
//	IdleTimeout:       5m
//	CompressionLevel:  1 (-1 disables compression)
//	SendTimeout:       30s
//
// # Security and lifecycle
//
// Browser requests with an Origin must match AllowedOrigins unless
// AllowAnyOrigin is explicitly enabled. Origin is not authentication:
// hosts must reject unauthorized connections before the handshake and
// should use TLS in production.
//
// A connection belongs to one request and one Hub instance. Await Task
// results for sends, receives, and closes. Closing or aborting a connection
// releases its transport; callers must not reuse the Hub context afterward.
//
// # Limitations
//
// This package does not implement RFC 8441 extended CONNECT, a complete
// compression-context reuse matrix, structured metrics, or a peer-confirmed
// bidirectional close handshake. Read cancellation depends on deadlines or
// closing the underlying stream.
package websockets
