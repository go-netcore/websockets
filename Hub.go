// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package websockets

import (
	"github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/collection/generic"
	"github.com/go-netcore/core/threading"
)

// Hub is a webSocket hub abstract class; inherits and override
// corresponding methods to implement user requirements.
// Subclasses must implement the IHub.OnReceiveAsync to implement
// the IHub.
//
// See package information or https://github.com/go-netcore/example.git https://doc.go-netcore.net/websockets
type Hub struct {
	_clients *HubClients
	_context IHubConnectionContext
}

func (t *Hub) Ctor() {}

func (t *Hub) Ctor_(clients *HubClients) {
	t._clients = clients
}

// OnConnectedAsync is the websocket connection event,
// which is triggered after a successful connection;
//
// When inheriting this class and override this method,
// be sure to call this method in the subclass.
//
//	type ExampleHub struct {
//	    websockets.Hub        // inherit abstract class
//	    ...
//	}
//	// override
//	func(t *ExampleHub) OnConnectedAsync() {
//	    ...
//	    // call parent class method
//	    return t.Hub.OnConnectedAsync()
//	}
func (t *Hub) OnConnectedAsync() threading.Task {
	return threading.RunTaskA1(func(h *Hub) {
		if h == nil || h._clients == nil || h._clients.Clients == nil || h._context == nil {
			return
		}
		if h._context.WebSocket() == nil {
			return
		}
		proxy := &clientProxy{}
		proxy.Ctor_(map[string]websockets.IWebSocket{
			h._context.ConnectionId(): h._context.WebSocket(),
		})
		h._clients.Clients.TryAdd(h._context.ConnectionId(), proxy)
	}, nil, t)
}

// OnDisconnectedAsync is the websocket disconnection
// event, which is triggered after a successful
// disconnection;
//
// When inheriting this class and override this method,
// be sure to call this method in the subclass.
//
//	type ExampleHub struct {
//	    websockets.Hub        // inherit abstract class
//	    ...
//	}
//	// override
//	func(t *ExampleHub) OnDisconnectedAsync() {
//	    ...
//	    // call parent class method
//	    return t.Hub.OnDisconnectedAsync()
//	}
func (t *Hub) OnDisconnectedAsync(err error) threading.Task {
	return threading.RunTaskA1(func(h *Hub) {
		if h == nil || h._clients == nil || h._context == nil {
			return
		}
		id := h._context.ConnectionId()
		if h._clients.Clients != nil {
			h._clients.Clients.TryRemove(id)
		}
		if h._clients.HubGroups != nil {
			h._clients.HubGroups.RemoveConnection(generic.StringValue(id))
		}
	}, nil, t)
}

// Groups represents instance of connection
// group management.
func (t *Hub) Groups() IHubGroup {
	if t == nil || t._clients == nil {
		return nil
	}
	return t._clients.HubGroups
}

// Clients represents collection of client connection instances.
func (t *Hub) Clients() IHubClients {
	if t == nil || t._clients == nil {
		return nil
	}
	return t._clients
}

// Context represents the information encapsulation  of the
// current connection.
func (t *Hub) Context() core.Property[IHubConnectionContext] {
	return core.PropertyFactory(func() IHubConnectionContext {
		return t._context
	}, func(context IHubConnectionContext) {
		t._context = context
	})
}
