# GO-NETCORE WebSocket Middleware

[![Go Reference](https://pkg.go.dev/badge/github.com/go-netcore/websockets.svg)](https://pkg.go.dev/github.com/go-netcore/websockets)
[![Go 1.21+](https://img.shields.io/badge/Go-1.21%2B-00ADD8?logo=go&style=flat-square)](https://go.dev/dl/)
[![Apache-2.0 License](https://img.shields.io/badge/license-Apache--2.0-blue.svg?style=flat-square)](LICENSE)
[![Latest Tag](https://img.shields.io/github/v/tag/go-netcore/websockets.svg?style=flat-square)](https://github.com/go-netcore/websockets/tags)

<div align="left">

[中文](README.md) | English

</div>

`websockets` provides RFC 6455 WebSocket upgrade, handshake, frame encoding/decoding, connection state management, and Hub/group connection management for the GO-NETCORE HTTP pipeline. It installs `IHttpWebSocketFeature` through `UseWebSockets`; the host-provided `IHttpUpgradeFeature` performs the transport upgrade. The module does not provide an HTTP server, TLS, authentication, or authorization.

## Requirements

- Go 1.21 or later.
- `github.com/go-netcore/abs v1.0.2` or a compatible version.
- `github.com/go-netcore/core v1.0.2` or a compatible version.
- `github.com/go-netcore/ginject v1.0.1` or a compatible version.
- The HTTP host must provide `IHttpRequestFeature`, `IHttpUpgradeFeature`, and a request service container.
- Hub usage requires the services registered by `AddWebSocketsHub`.

## Installation

```bash
go get github.com/go-netcore/websockets@latest
```

## Quick Start

The following program builds a pipeline with the WebSocket middleware installed. It does not listen on a port; the actual upgrade is provided by `ghost`, `banality`, or a custom host:

```go
package main

import (
	"fmt"
	"time"

	abshttp "github.com/go-netcore/abs/http"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/collection/generic"
	"github.com/go-netcore/core/logging"
	"github.com/go-netcore/ginject"
	netcorehttp "github.com/go-netcore/http"
	"github.com/go-netcore/websockets"
)

func main() {
	services := core.New[*ginject.ServiceCollection]()
	ginject.AddSingleton[abshttp.IMiddlewareFactory, *abshttp.MiddlewareFactory](services)
	ginject.AddSingleton[logging.ILogger, *logging.Logger](services)

	app := core.New[*netcorehttp.ApplicationBuilder](services.BuildServiceProvider(nil))
	websockets.UseWebSockets(func(options *websockets.Options) {
		options.KeepAliveInterval().Set(30 * time.Second)
		options.IdleTimeout().Set(2 * time.Minute)
		options.AllowedOrigins.Add(generic.StringValue("https://app.example.com"))
	}, app)

	fmt.Printf("websocket middleware ready: %t\n", app.Build() != nil)
}
```

Output:

```text
websocket middleware ready: true
```

In a real host, accept upgrade requests after installing the middleware:

```go
app.UseAsync(func(ctx abshttp.IHttpContext, next abshttp.RequestHandler) threading.Task {
	supervisor := ctx.WebSocket()
	if supervisor == nil || !supervisor.IsWebSocketRequest() {
		return next(ctx)
	}
	return supervisor.AcceptWebSocketAsync().ContinueWithA2(func(socket websockets.IWebSocket, _ ...any) {
		// Use socket.ReceiveAsync, SendAsync, and CloseAsync to handle the connection.
	})
})
```

## Configuration

`UseWebSockets` accepts `*Options`; defaults are initialized during construction. Configure options before accepting traffic. Mutating `AllowedOrigins` or `AllowAnyOrigin` while serving requests is not guaranteed to be concurrency-safe.

- `KeepAliveInterval()`: heartbeat interval, 120 seconds by default; a non-positive value disables heartbeat and half-open detection.
- `Retry()`: heartbeat failures before aborting a connection, 5 by default.
- `MaxReadBufferSize()` / `MaxWriteBufferSize()`: read/write message limits, 1 MiB by default.
- `HandshakeTimeout()`: handshake timeout, 30 seconds by default.
- `IdleTimeout()`: maximum idle time between inbound frames, 5 minutes by default; a non-positive value disables the read deadline.
- `CompressionLevel()`: permessage-deflate level; `-1` disables compression, `0` uses the default, and `1` through `9` select a level.
- `AutoWriteContinuation()`: automatically split messages larger than the write buffer, false by default.
- `SendMessageTimeout()`: maximum duration of one send including generated continuation frames, 30 seconds by default; a non-positive value disables the write deadline.
- `AllowedOrigins`: browser `Origin` allowlist. Requests with an `Origin` must match; an empty list rejects browser requests.
- `AllowAnyOrigin`: explicitly permits any `Origin`; use only in a controlled environment.

`Options.Clone()` returns an independent snapshot. Handshakes and connections use that snapshot instead of sharing mutable configuration state.

## Hub and Groups

A Hub manages connection lifecycle and broadcast operations after a WebSocket is established:

```go
type ChatHub struct {
	websockets.Hub
}

func (h *ChatHub) OnReceiveAsync(messageType websockets.WebSocketMessageType, message []byte, err error) threading.Task {
	if err != nil {
		return threading.CompletedTask()
	}
	return h.Clients().Groups([]string{"room"}).SendStringAsync(string(message), nil, nil)
}
```

Register the services and pipeline middleware:

```go
websockets.AddWebSocketsHub(services)
websockets.UseWebSockets(nil, app)
websockets.UseWebSocketsHub[*ChatHub]("/chat", app)
```

`UseWebSocketsHub` must be registered after `UseWebSockets`. Hub callbacks `OnConnectedAsync`, `OnReceiveAsync`, and `OnDisconnectedAsync` are awaited serially. Disconnecting a client removes it from the client collection and all groups.

Use `IHubContext` from any DI-managed location to broadcast to individual clients or groups. `IClientProxy` send tasks wait for fan-out completion and preserve per-connection ordering.

## Security and Deployment

- Non-browser clients without an `Origin` are not rejected by the Origin allowlist; browser traffic should use exact scheme, host, and port entries.
- `AllowAnyOrigin` weakens Origin validation. Do not enable it without evaluating cross-site and CSRF risk.
- This module does not implement JWT, cookie, session, or authorization checks. Reject unauthorized connections in host middleware before the handshake; `UseWebSockets` only installs the WebSocket feature.
- Do not keep long-lived JWTs in URL query strings. If a query token is required, limit its lifetime and protect logs, proxies, and browser history.
- Use TLS in production and let a trusted reverse proxy or host handle upgrades and timeouts.

## Lifecycle and Concurrency

1. Register `logging.ILogger`, `IMiddlewareFactory`, and other dependencies before calling `UseWebSockets`.
2. In the HTTP pipeline, `UseWebSockets` must precede `UseWebSocketsHub`; the Hub `MapWhen` branch short-circuits later outer middleware.
3. After a successful handshake, the connection enters `Open`. Reads return message boundaries, while fragmented, control, and compressed messages are handled by the connection state machine.
4. `CloseAsync`, read/write failures, and cancellation transition the connection state and release the underlying stream. Do not send after the connection is closed.
5. A Hub instance serves one connection; do not reuse a Hub context across connections.
6. Await `threading.Task` results for sends, receives, and closes instead of relying on implicit goroutine lifetime.

## Current Limitations

- RFC 8441 extended CONNECT and a full compression-context reuse matrix are not implemented.
- An active server close sends Close and closes the transport without waiting for the peer to complete a full bidirectional close handshake.
- Read cancellation cannot force a synchronous read already blocked in the underlying socket; interruption depends on deadlines or closing the stream.
- Hub logging is primarily textual and does not expose structured connection counts, active groups, or send-error rates.
- Custom `IHubGroup` implementations remain limited by the Hub's internal group adapter; evaluate compatibility before replacing it.
- Authentication, authorization, TLS, and server listening are outside this module.

## Documentation

- [API Reference](https://pkg.go.dev/github.com/go-netcore/websockets)
- [Guides](https://doc.go-netcore.net/en/websockets)
- [Source Repository](https://github.com/go-netcore/websockets)

## License

This project is licensed under the [Apache License 2.0](LICENSE).
