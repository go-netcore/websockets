// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package websockets

type hubContext struct {
	_clients *HubClients
}

func (t *hubContext) Ctor() {
	t._clients = nil
}

func (t *hubContext) Ctor_(clients *HubClients) {
	t._clients = clients
}

func (t *hubContext) Clients() IHubClients {
	return t._clients
}

func (t *hubContext) Groups() IHubGroup {
	return t._clients.HubGroups
}
