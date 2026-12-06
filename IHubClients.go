// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package websockets

// IHubClients is websocket client management interface,
// used to get single/group client proxy instances.
type IHubClients interface {
	// Client get the proxy of single client by connection
	// id.
	Client(connectionId string) (IClientProxy, bool)
	// Groups get the proxy of multi client by array of
	// group symbol.
	Groups(groups []string) IClientProxy
}
