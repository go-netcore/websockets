// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package websockets

import (
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/threading"
)

// IHub is an integrated interface for events and properties of
// websocket.
type IHub interface {
	// OnConnectedAsync is the websocket connection event, which
	// is triggered after a successful connection.
	OnConnectedAsync() threading.Task
	// OnDisconnectedAsync is the websocket disconnection event,
	// which is triggered after a successful disconnection.
	OnDisconnectedAsync(err error) threading.Task
	// OnReceiveAsync is a websocket receive message event, which
	// is triggered after the server receives a client message.
	OnReceiveAsync(messageType WebSocketMessageType, message []byte, err error) threading.Task
	// Clients represents collection of client connection instances.
	Clients() IHubClients
	// Groups 属性，连接分组管理类实例
	Groups() IHubGroup
	// Context hub上下文
	Context() core.Property[IHubConnectionContext]
}
