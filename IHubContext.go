// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package websockets

// IHubContext is websocket-hub context for global, after configuring
// the application using the AddWebSocketsHub and UseWebSocketsHub
// methods, this interface instance can be obtained at any location
// by using DI container or constructing injection.
type IHubContext interface {
	// Clients represents an instance of the websocket client manager.
	Clients() IHubClients
	// Groups represents an instance of the websocket client group
	// manager.
	Groups() IHubGroup
}
