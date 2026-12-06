// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"net/url"
)

import (
	"github.com/go-netcore/abs/http"
	"github.com/go-netcore/abs/http/header"
	"github.com/go-netcore/abs/http/methods"
	"github.com/go-netcore/abs/http/status"
	"github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/collection/generic"
	"github.com/go-netcore/core/logging"
)

const WebSocketKey = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
var _status = map[int]string{
	200: "ok",
	400: "Bad Request",
	405: "Method Not Allowed",
	500: "Internal Server ERROR",
}

type WebSocketHandshake struct {
	_reader			ReadFrameHandler
	_writer			WriteFrameHandler
	_options *websockets.Options
	_logger  logging.ILogger
}

func (t *WebSocketHandshake) Ctor() {}

func (t *WebSocketHandshake) Ctor_(reader ReadFrameHandler, writer WriteFrameHandler, options *websockets.Options, logger logging.ILogger) {
	t._reader = reader
	t._writer = writer
	t._options = options
	t._logger = logger
}

func (t *WebSocketHandshake) Invoke(r IO.Stream, context http.IHttpContext, sub ...string) websockets.IWebSocket {
	if r == nil {
		panic("upgrade stream is nil，check websocket request")
	}
	//1、验证请求
	code, err := t.verify(context.Request().Method().Get(), context.Request().Headers())
	if err != nil {
		t._logger.Log(logging.ERROR, "accept websocket request error: %s", err.Error())
		context.Response().StatusCode().Set(code)
		context.Response().Headers().Set("Sec-Websocket-Version", "13")
		context.Response().CompleteAsync()
		return nil
	}
	//2、分析扩展协议
	extensions := context.Request().Headers().ParseWebSocketExtensions()
	compression := false
	for _, ext := range extensions {
		if ext[""] == "permessage-deflate" {
			compression = true
		}
		continue
	}
	compression = compression && t._options.CompressionLevel().Get() > 0
	//3、设置响应头
	key := context.Request().Headers().Get(header.SecWebSocketKey)
	h := sha1.New()
	h.Write([]byte(key))
	h.Write([]byte(WebSocketKey))
	context.Response().StatusCode().Set(status.SwitchingProtocols)
	context.Response().Headers().Upgrade().Set([]string{ "websocket" })
	context.Response().Headers().Connection().Set([]string{ "Upgrade" })
	context.Response().Headers().SecWebSocketAccept().Set([]string{ base64.StdEncoding.EncodeToString(h.Sum(nil)) })
	if len(sub) > 0 {
		context.Response().Headers().WebSocketSubProtocols().Set([]string{ sub[0] })
	}
	if compression {
		context.Response().Headers().SecWebSocketExtensions().Set([]string{ "permessage-deflate; server_no_context_takeover; client_no_context_takeover" })
	}
	context.Response().Headers().Del(header.SecWebSocketProtocol)
	//4、创建websocket连接实例
	ws := &DefaultWebsocket{}
	ws.Ctor_(r, t._options, t._reader, t._writer, compression)
	//5、握手
	r.WriteTimeout().Set(t._options.HandshakeTimeout().Get())
	context.Response().CompleteAsync().Wait()
	r.ReadTimeout().Set(0)
	r.WriteTimeout().Set(t._options.SendMessageTimeout().Get())
	//6、更新连接状态并返回连接实例
	ws._exchanger._state.Store(Open)
	return ws
}
func (t *WebSocketHandshake) verify(method methods.HttpMethod, h header.IHeader) (int, error) {
	const badHandshake = "the client is not using the websocket protocol: "
	//检查upgrade标头
	if !h.ContainsValue(header.Upgrade, "websocket") {
		return status.BadRequest, errors.New(badHandshake+"'websocket' token not found in 'Upgrade' header")
	}
	//检查请求方法
	if !methods.IsGet(method) {
		return status.MethodNotAllowed, errors.New(badHandshake+"request method is not GET")
	}
	//检查版本
	if !h.ContainsValue(header.SecWebSocketVersion, "13") {
		return status.BadRequest, errors.New("unsupported version: 13 not found in 'Sec-Websocket-Version' header")
	}
	//检查扩展协议
	if len(h.SecWebSocketExtensions().Get()) > 0 && !h.ContainsValue(header.SecWebSocketExtensions, "permessage-deflate") {
		return status.InternalServerError, errors.New("application specific 'Sec-WebSocket-Extensions' headers are unsupported")
	}
	//检查accept key
	key := h.Get("Sec-Websocket-Key")
	r := key == ""
	if !r {
		decoded, err := base64.StdEncoding.DecodeString(key)
		r = err != nil || len(decoded) != 16
	}
	if r {
		return status.InternalServerError, errors.New("not a websocket handshake: 'Sec-WebSocket-Key' header must be Base64 encoded value of 16-byte in length")
	}
	//检查跨域配置
	if t._options.AllowedOrigins != nil && len(t._options.AllowedOrigins) > 0 && !t._options.AllowedOrigins.Any(func(value generic.StringValue) bool {
		origin := h.Get("Origin")
		u, err := url.Parse(origin)
		return origin == "" || (err == nil &&  value.EqualASCIIDisregardCase(generic.StringValue(u.Host)))
	}) {
		return status.Forbidden, errors.New("websocket: request origin not allowed by Options.AllowedOrigins")
	}
	return 200, nil
}
