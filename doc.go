// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

// Package websockets implements the WebSocket extension.
//
// The package implements the WebSocket RFC 6455 protocol as
// middleware. Registered to the HTTP pipeline via UseWebSockets,
// the WebSocket protocol upgrade is managed by an instance of
// the IWebSocketSupervisor interface in http.IHttpContext, which
// accepts upgrade requests through configure HTTP pipeline middleware.
//
// # Enable WebSocket upgrade
//
//		// in HTTP pipeline configure, registration order is strictly enforced
//		UseWebSockets(func(options *Options) {
//		    // configure options...
//		}, app)
//
//		// accept WebSocket upgrade middleware
//		app.UseAsync(func(context http.IHttpContext, next http.RequestHandler) task.Task {
//		    if context.WebSocket().IsWebSocketRequest() {
//		        return context.WebSocket().AcceptWebSocketAsync().ContinueWithA2(func(ws websockets.IWebSocket, states ...any) {
//		            buf := bytes.NewBuffer(make([]byte, 0))
//		            var err error
//		            for err == nil {
//		                buf.Reset()
//		                ws.ReceiveAsync(buf, nil).ContinueWithA2(func(result websockets.IReceiveResult, states ...any) {
//		                    err = result.Error()
//		                    if err == nil {
//		                        // do something
//		                    } else {
//		                        // do something
//		                    }
//		                    // ...
//		                })
//		            }
//		        })
//		    }
//		    return next(context)
//		})
//
// # WebSocket Hub
//
// In addition to the basic WebSocket implementation, an abstract Hub
// class for IHub has been implemented to support IoC. This not only
// simplifies the WebSocket protocol upgrade process but also provides
// connection management for clients.
//
// Inherit abstract class Hub and implement the method IHub.OnReceiveAsync
// of IHub:
//
//		// define subclass of abstract class 'Hub'
//		type ExampleHub struct {
//		    Hub  // inherit abstract class Hub
//		    // ...
//		}
//
//		// override the connected event
//		func(t *ExampleHub) OnConnectedAsync() task.Task {
//		    // do something...
//		    return t.Hub.OnConnectedAsync()
//		}
//
//		// override the disconnected event
//		func(t *ExampleHub) OnDisconnectedAsync(err error) task.Task {
//		    // do something...
//		    return t.Hub.OnDisconnectedAsync()
//		}
//
//		// message receive event must be implemented
//		func(t *ExampleHub) OnReceiveAsync(messageType WebSocketMessageType, message []byte, err error) task.Task {
//		    // do something...
//		    return task.CompletedTask()
//		}
//
// Using AddWebSocketsHub to register components in DI container, then
// use UseWebSocketsHub to register the middleware in the HTTP pipeline:
//
//		// in DI contract configure
//		AddWebSocketsHub(services)
//
//		// in HTTP pipeline configure, registration order is strictly enforced
//		UseWebSockets(func(options *Options) {
//		    // configure options...
//		}, app)
//
//		// use hub middleware
//		UseWebSocketsHub[*ExampleHub]("your_path", app)
//
// # About IHubContext
//
// An IHubContext instance can be obtained from any location via the
// DI container to send messages:
//
//		func SomeMethod(provider core.IServiceProvider) {
//		    ctx := ginject.GetRequiredService[IHubContext]()
//		    if proxy, ok := ctx.Clients.Client("client_id"); ok {
//		        proxy.SendStringAsync("your_message", func(connectionId string, err error) {
//		            fmt.println(connectionId, err.Error())
//		        }, nil)
//		    }
//		}
//
// # Muttering
//
// Although many excellent developers have developed multiple
// WebSocket implementations (e.g., Gorilla, nhooyr), the APIs
// of these implementations are difficult to integrate with
// IHttpContext interface. Forced by necessity to implement
// a new WebSocket solution.
//
// # Core Object
//
// IHub,
// Hub,
// IHubContext
package websockets
// @ Create by 18lii 2025-3-17