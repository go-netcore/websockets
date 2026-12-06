// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"github.com/go-netcore/abs/http"
	"github.com/go-netcore/abs/http/features"
	"github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/threading"
	"github.com/go-netcore/logging"
)


type reference struct {
	upgrade		features.IHttpUpgradeFeature
}

type HttpWebSocketFeature struct {
	_context http.IHttpContext
	_options *websockets.Options
	_handshake	*WebSocketHandshake
	_ref		*features.FeatureReferences[reference]
	_status		map[int]string
	_logger		logging.ILogger[HttpWebSocketFeature]
}

func (t *HttpWebSocketFeature) Ctor() {
	t._status = make(map[int]string)
	t._status[200] = "ok"
	t._status[400] = "Bad Request"
	t._status[405] = "Method Not Allowed"
	t._status[500] = "Internal Server Error"
	l := &logging.GenericLogger[HttpWebSocketFeature]{}
	l.Ctor()
	t._logger = l
}

func (t *HttpWebSocketFeature) Ctor_(context http.IHttpContext, handshake *WebSocketHandshake, options *websockets.Options) {
	t.Ctor()
	t._context = context
	t._options = options
	t._handshake = handshake
	t._ref = &features.FeatureReferences[reference]{}
	t._ref.CtorCollection(context.Features())
}

func (t *HttpWebSocketFeature) Options() websockets.Options {
	return *t._options
}

func (t *HttpWebSocketFeature) IsWebSocketRequest() bool {
	features.Fetch[reference, features.IHttpUpgradeFeature, any](t._ref, &t._ref.Cache.upgrade, nil, nil)
	return t._ref.Cache.upgrade != nil && t._ref.Cache.upgrade.UpgradeProtocol() == "websocket"
}

func (t *HttpWebSocketFeature) AcceptAsync(subprotocol ...string) threading.TaskAny[websockets.IWebSocket] {
	u := features.Fetch[reference, features.IHttpUpgradeFeature, any](t._ref, &t._ref.Cache.upgrade, nil, nil)
	return threading.ContinueWith(u.UpgradeAsync(), func(r IO.Stream, a ...any) websockets.IWebSocket {
		return t._handshake.Invoke(r, t._context, subprotocol...)
	})
}
