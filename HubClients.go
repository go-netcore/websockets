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
	t.HubGroups = newHubGroup(groups)
}

func (t *HubClients) Client(connectionId string) (IClientProxy, bool) {
	if t == nil || t.Clients == nil {
		return nil, false
	}
	return t.Clients.TryGet(connectionId)
}

func (t *HubClients) Groups(groups []string) IClientProxy {
	cs := make(map[string]websockets.IWebSocket)
	if t == nil || t.Clients == nil || t.HubGroups == nil {
		proxy := &clientProxy{}
		proxy.Ctor_(cs)
		return proxy
	}
	for _, v := range groups {
		members, ok := t.HubGroups.Members(v)
		if !ok {
			continue
		}
		for _, item := range members {
			if proxy, ok := t.Clients.TryGet(item.ToString()); ok && proxy != nil {
				for key, val := range proxy._websockets {
					if val != nil {
						cs[key] = val
					}
				}
			}
		}
	}
	proxy := &clientProxy{}
	proxy.Ctor_(cs)
	return proxy
}

func (t *HubClients) HubGroup() IHubGroup {
	if t == nil {
		return nil
	}
	return t.HubGroups
}

func newHubGroup(groups IHubGroup) *internal.HubGroup {
	if group, ok := groups.(*internal.HubGroup); ok && group != nil {
		return group
	}
	group := core.New[*internal.HubGroup]()
	group.Ctor()
	return group
}
