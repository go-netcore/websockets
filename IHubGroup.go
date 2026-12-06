// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package websockets

import (
	"github.com/go-netcore/core/collection/generic"
	"github.com/go-netcore/core/threading"
)

// IHubGroup 分组管理类接口
type IHubGroup interface {
	// AddAsync 异步方法，添加指定id的连接到指定的组
	AddAsync(connectionId generic.StringValue, group string) threading.Task
	// RemoveAsync 异步方法，从指定的组中移除指定id的连接
	RemoveAsync(connectionId generic.StringValue, group string) threading.Task
}
