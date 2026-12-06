// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/collection"
	"github.com/go-netcore/core/collection/generic"
	"github.com/go-netcore/core/threading"
	"sync"
)

type HubGroup struct {
	Group *generic.ConcurrentDictionary[string, collection.IList[generic.StringValue]]
	_mu   sync.RWMutex
}

func (t *HubGroup) Ctor() {
	t.Group = core.New[*generic.ConcurrentDictionary[string, collection.IList[generic.StringValue]]]()
}

func (t *HubGroup) AddAsync(connectionId generic.StringValue, group string) threading.Task {
	t._mu.Lock()
	t.ensure()
	list := &collection.List[generic.StringValue]{}
	list.Ctor()
	v, _ := t.Group.GetOrAdd(group, list)
	if v.IndexOf(connectionId, &generic.StringValueEqualityComparer{}) < 0 {
		v.Add(connectionId)
	}
	t._mu.Unlock()
	return threading.CompletedTask()
}
func (t *HubGroup) RemoveAsync(connectionId generic.StringValue, group string) threading.Task {
	t._mu.Lock()
	defer t._mu.Unlock()
	t.ensure()
	if v, ok := t.Group.TryGet(group); ok {
		v.Remove(connectionId, &generic.StringValueEqualityComparer{})
		if v.Count() == 0 {
			t.Group.TryRemove(group)
		}
	}
	return threading.CompletedTask()
}

// Members returns a snapshot of the specified group.
func (t *HubGroup) Members(group string) ([]generic.StringValue, bool) {
	t._mu.RLock()
	defer t._mu.RUnlock()
	if t.Group == nil {
		return nil, false
	}
	v, ok := t.Group.TryGet(group)
	if !ok {
		return nil, false
	}
	members := make([]generic.StringValue, v.Count())
	v.ForEach(func(i int, item generic.StringValue) {
		members[i] = item
	})
	return members, true
}

// Count returns the number of members in the specified group.
func (t *HubGroup) Count(group string) int {
	members, ok := t.Members(group)
	if !ok {
		return 0
	}
	return len(members)
}

// RemoveConnection removes a connection from all groups.
func (t *HubGroup) RemoveConnection(connectionId generic.StringValue) {
	t._mu.Lock()
	defer t._mu.Unlock()
	t.ensure()
	groups := make([]string, 0)
	t.Group.ForEach(func(key string, _ collection.IList[generic.StringValue]) {
		groups = append(groups, key)
	})
	for _, group := range groups {
		v, ok := t.Group.TryGet(group)
		if !ok {
			continue
		}
		v.Remove(connectionId, &generic.StringValueEqualityComparer{})
		if v.Count() == 0 {
			t.Group.TryRemove(group)
		}
	}
}

func (t *HubGroup) ensure() {
	if t.Group == nil {
		t.Group = core.New[*generic.ConcurrentDictionary[string, collection.IList[generic.StringValue]]]()
	}
}
