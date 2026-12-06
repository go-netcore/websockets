// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"strings"

	"github.com/go-netcore/abs/http"
	"github.com/go-netcore/abs/http/features"
	"github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core/threading"
)

type reference struct {
	upgrade features.IHttpUpgradeFeature
}

type HttpWebSocketFeature struct {
	_context   http.IHttpContext
	_options   *websockets.Options
	_handshake *WebSocketHandshake
	_ref       *features.FeatureReferences[reference]
}

func (t *HttpWebSocketFeature) Ctor() {}

func (t *HttpWebSocketFeature) Ctor_(context http.IHttpContext, handshake *WebSocketHandshake, options *websockets.Options) {
	t.Ctor()
	t._context = context
	t._options = options
	t._handshake = handshake
	t._ref = &features.FeatureReferences[reference]{}
	t._ref.CtorCollection(context.Features())
}

func (t *HttpWebSocketFeature) Options() websockets.Options {
	if t == nil || t._options == nil {
		options := websockets.Options{}
		options.Ctor()
		return options
	}
	return t._options.Clone()
}

func (t *HttpWebSocketFeature) IsWebSocketRequest() bool {
	if t == nil || t._ref == nil {
		return false
	}
	features.Fetch[reference, features.IHttpUpgradeFeature, any](t._ref, &t._ref.Cache.upgrade, nil, nil)
	return t._ref.Cache.upgrade != nil && strings.EqualFold(t._ref.Cache.upgrade.UpgradeProtocol(), "websocket")
}

func (t *HttpWebSocketFeature) AcceptAsync(subprotocol ...string) threading.TaskAny[websockets.IWebSocket] {
	if t == nil || t._ref == nil || t._handshake == nil {
		return threading.FromResult[websockets.IWebSocket](nil)
	}
	u := features.Fetch[reference, features.IHttpUpgradeFeature, any](t._ref, &t._ref.Cache.upgrade, nil, nil)
	if u == nil {
		return threading.FromResult[websockets.IWebSocket](nil)
	}
	upgrade := u.UpgradeAsync()
	return threading.RunTaskAny[websockets.IWebSocket](func(states ...any) websockets.IWebSocket {
		stream := upgrade.Result()
		socket := t._handshake.Invoke(stream, t._context, subprotocol...)
		if socket == nil && stream != nil {
			_ = stream.CloseAsync().Result()
		}
		return socket
	}, nil)
}
