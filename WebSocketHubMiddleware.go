// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package websockets

import (
	"bytes"
	"fmt"
	"github.com/go-netcore/websockets/internal"
	"net"
)

import (
	"github.com/go-netcore/abs/http"
	"github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/guid"
	"github.com/go-netcore/core/logging"
	"github.com/go-netcore/core/threading"
)

type webSocketHubMiddleware struct {
	_logger  logging.ILogger
	_hubType core.Type
}

func (t *webSocketHubMiddleware) Ctor() {}

func (t *webSocketHubMiddleware) Ctor_(logger logging.ILogger, hubType core.Type) {
	t._logger = logger
	t._hubType = hubType
}

func (t *webSocketHubMiddleware) InvokeAsync(context http.IHttpContext, next http.RequestHandler) threading.Task {
	m := context.WebSocket()
	if m.IsWebSocketRequest() {
		hub := context.RequestServices().Get().CreateInstance(t._hubType).(IHub)
		source := core.New[*threading.CancellationTokenSource]()
		token := source.Token()
		return m.AcceptWebSocketAsync().ContinueWithA2(func(ws websockets.IWebSocket, states  ...any) {
			if ws == nil { return }
			h := states[0].(IHub)
			c := states[1].(http.IHttpContext)
			s := threading.CreateEventWaitHandle(threading.Auto)

			id := guid.NewGuid().ToMicrosoftString()
			t._logger.Log(logging.INFORMATION, "WebSocket connected - [%s]", id)
			c.Response()
			h.Context().Set(core.New[*internal.HubConnectionContext](id, ws, c)) /* 设置Hub上下文 */
			h.OnConnectedAsync()
			token.Register(func(a []any) {
				a[0].(websockets.IWebSocket).CloseAsync(websockets.Normal, "", nil).ContinueWith(func(states ...any) {
					states[0].(threading.EventWaitHandle).Set()
				}, a[1])
			}, ws, s)
			threading.WaitAnyTask(listener(id, ws, h, t._logger, token), heartbeat(id, ws, s, t._logger, token)) /* 等待任何线程完成 */
		}, hub, context)
	}
	return next(context)
}

// listener
// 消息监听
func listener(id string, ws websockets.IWebSocket, hub IHub, logger logging.ILogger, token *threading.CancellationToken) threading.Task {
	buf := bytes.NewBuffer(make([]byte, 0))
	var err error
	for err == nil {
		buf.Reset()
		ws.ReceiveAsync(buf, threading.CreateLinkedTokenSource(token).Token()).ContinueWithA2(func(r websockets.IReceiveResult, states ...any) {
			i, e, l, b, t :=
				states[0].(string),
				states[1].(IHub),
				states[2].(logging.ILogger),
				states[3].(*bytes.Buffer),
				states[4].(*threading.CancellationToken)
			err = r.Error()
			if err == nil {
				switch r.MessageType() {
				case websockets.TextMessage, websockets.BinaryMessage:
					msg := b.Bytes()
					e.OnReceiveAsync(r.MessageType(), msg, nil)
				case websockets.PingMessage:
					ws.SendAsync(websockets.PongMessage, nil, nil)
				case websockets.PongMessage:
				}
			} else {
				switch r.Error().(type) {
				case IWebSocketCloseError:
					err = r.Error()
					cer := r.Error().(IWebSocketCloseError)
					l.Log(logging.INFORMATION, fmt.Sprintf("websocket closed - code:%d text: %s - connection [%s] closed", cer.Code(), cer.Error(), i))
					hub.OnDisconnectedAsync(err)
					threading.CreateLinkedTokenSource(t).Cancel()
				case net.Error:
					err = r.Error()
					ner := r.Error().(net.Error)
					if ner.Timeout() {
						l.Log(logging.INFORMATION, fmt.Sprintf("websocket closed - code:%d text: %s - connection [%s] closed", 1000, "normal closure", i))
					} else {
						l.Log(logging.INFORMATION, fmt.Sprintf("websocket closed - %s - connection [%s] closed", ner.Error(), i))
					}
					hub.OnDisconnectedAsync(err)
					threading.CreateLinkedTokenSource(t).Cancel()
				default:
					l.Log(logging.ERROR, fmt.Sprintf("websocket receive message error - %s - connect [%s]", r.Error().Error(), i))
					e.OnReceiveAsync(r.MessageType(), []byte{}, err)
				}
			}
		}, id, hub, logger, buf, token).Wait()
	}
	return threading.CompletedTask()
}

// heartbeat
// 心跳监听
func heartbeat(id string, ws websockets.IWebSocket, signal threading.EventWaitHandle, logger logging.ILogger, token *threading.CancellationToken) threading.Task {
	cancel := threading.CreateLinkedTokenSource(token).Token()
	return threading.RunTaskA5(func(n string, w websockets.IWebSocket, s threading.EventWaitHandle, l logging.ILogger, c *threading.CancellationToken) {
		options := w.Options()
		count := options.Retry().Get()
		for !<- s.WaitOne(int(options.KeepAliveInterval().Get().Milliseconds())) {
			w.SendAsync(websockets.PingMessage, []byte("heartbeat"), nil).ContinueWithA2(func(err error, states ...any) {
				if err != nil {
					states[0].(logging.ILogger).Log(logging.ERROR, fmt.Sprintf("websocket connection [%s] heartbeat failed: %s", n, err.Error()))
					count--
				}
			}, l)
			if count == 0 {
				threading.CreateLinkedTokenSource(c).Cancel()
				return
			}
		}
	}, cancel, id, ws, signal, logger, cancel)
}
