// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/collection"
	"github.com/go-netcore/core/collection/generic"
	"github.com/go-netcore/core/threading"
)

type HubGroup struct {
	Group *generic.ConcurrentDictionary[string, collection.IList[generic.StringValue]]
}

func (t *HubGroup) Ctor() {
	t.Group = core.New[*generic.ConcurrentDictionary[string, collection.IList[generic.StringValue]]]()
}

func (t *HubGroup) AddAsync(connectionId generic.StringValue, group string) threading.Task {
	if v, ok := t.Group.TryGet(group); ok {
		v.Add(connectionId)
	} else {
		l := core.New[*collection.List[generic.StringValue]]()
		l.Add(connectionId)
		t.Group.TryAdd(group, l)
	}
	return threading.CompletedTask()
}
func (t *HubGroup) RemoveAsync(connectionId generic.StringValue, group string) threading.Task {
	if v, ok := t.Group.TryGet(group); ok {
		v.Remove(connectionId, &generic.StringValueEqualityComparer{})
	}
	return threading.CompletedTask()
}
