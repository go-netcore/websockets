// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"github.com/go-netcore/abs/http"
	"github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core/threading"
)

// HubConnectionContext websocket hub上下文类
type HubConnectionContext struct {
	_id string
	_ws websockets.IWebSocket
	_c  http.IHttpContext
}

func (t *HubConnectionContext) Ctor() {}

func (t *HubConnectionContext) Ctor4Default(id string, ws websockets.IWebSocket, c http.IHttpContext) {
	t._id = id
	t._ws = ws
	t._c = c
}

// ConnectionId 属性，当前连接的唯一id
func (t *HubConnectionContext) ConnectionId() string {
	return t._id
}

// HttpContext 属性，当前连接的http上下文
func (t *HubConnectionContext) HttpContext() http.IHttpContext {
	return t._c
}

func (t *HubConnectionContext) WebSocket() websockets.IWebSocket {
	return t._ws
}

// CloseAsync 异步方法，关闭websocket连接
func (t *HubConnectionContext) CloseAsync(cancellationToken *threading.CancellationToken) threading.Task {
	if t == nil || t._ws == nil {
		return threading.CompletedTask()
	}
	return t._ws.CloseAsync(websockets.Normal, "normal closure", cancellationToken)
}
