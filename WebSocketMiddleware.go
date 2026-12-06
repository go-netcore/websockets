// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package websockets

import (
	"github.com/go-netcore/abs/http"
	"github.com/go-netcore/abs/http/features"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/logging"
	"github.com/go-netcore/core/threading"
	"github.com/go-netcore/websockets/internal"
)

type webSocketMiddleware struct {
	_options		*Options 																							/* websocket 配置信息 */
	_handshake		*internal.WebSocketHandshake
}

func (t *webSocketMiddleware) Ctor() {}

func (t *webSocketMiddleware) Ctor_(logger logging.ILogger, options *Options) {
	if options == nil {
		options = &Options{}
		options.Ctor()
	}
	t._options = options
	r := core.New[*internal.FrameReaderBuilder](options.MaxReadBufferSize().Get())
	r.Add(r.ConsumeReader)
	r.Add(r.AnalyseByte0H)
	r.Add(r.AnalyseByte0L)
	r.Add(r.AnalyseByte10)
	r.Add(r.AnalyseByte1X)
	r.Add(r.AnalyseMasker)
	w := core.New[*internal.FrameWriterBuilder](options.MaxWriteBufferSize().Get())
	w.Add(w.WriteByte0H)
	w.Add(w.WriteByte0L)
	w.Add(w.WriteBuffer)
	w.Add(w.WriteByte1X)
	t._handshake = core.New[*internal.WebSocketHandshake](r.Build(), w.Build(), options, logger)
}

func (t *webSocketMiddleware) InvokeAsync(context http.IHttpContext, next http.RequestHandler) threading.Task {
	obj := context.Features().Get(core.TypeOf[features.IHttpUpgradeFeature]())
	if upgrade, ok := obj.(features.IHttpUpgradeFeature); ok {
		if upgrade.IsUpgradableRequest() && context.Features().Get(core.TypeOf[features.IHttpWebSocketFeature]()) == nil {
			feature := &internal.HttpWebSocketFeature{}
			feature.Ctor_(context, t._handshake, t._options)
			context.Features().Set(core.TypeOf[features.IHttpWebSocketFeature](), feature)
		}
	}
	return next(context)
}
