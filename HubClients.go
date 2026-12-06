// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package websockets

import (
	"github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/collection/generic"
	"github.com/go-netcore/websockets/internal"
)

type HubClients struct {
	Clients   *generic.ConcurrentDictionary[string, *clientProxy]
	HubGroups *internal.HubGroup
}

func (t *HubClients) Ctor() {}

func (t *HubClients) Ctor_(groups IHubGroup) {
	t.Clients = core.New[*generic.ConcurrentDictionary[string, *clientProxy]]()
	t.HubGroups = groups.(*internal.HubGroup)
}

func (t *HubClients) Client(connectionId string) (IClientProxy, bool) {
	return t.Clients.TryGet(connectionId)
}

func (t *HubClients) Groups(groups []string) IClientProxy {
	var cs map[string]websockets.IWebSocket
	for _, v := range groups {
		if g, ok := t.HubGroups.Group.TryGet(v); ok {
			g.ForEach(func(i int, item generic.StringValue) {
				if proxy, ok := t.Clients.TryGet(item.ToString()); ok {
					for key, val := range proxy._websockets {
						cs[key] = val
					}
				}
			})
		}
	}
	return core.New[*clientProxy](cs)
}

func (t *HubClients) HubGroup() IHubGroup {
	return t.HubGroups
}
