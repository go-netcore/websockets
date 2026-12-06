// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"github.com/go-netcore/core/threading"
	"net"
	"sync"
	"sync/atomic"
	"unsafe"
)

import (
	"github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core/IO"
)

var (
	_errFrameType = errors.New("websocket bad message type")
	_errInvalidControlFrame = errors.New("websocket invalid control frame")
	_errWriteTimeout = &NetError{msg: "websocket write timeout", timeout: true, temporary: true}

)
var (
	_errNone			= errors.New("websocket not shaking hands")
	_errConnecting		= errors.New("websocket is connecting")
	_errCloseSent		= errors.New("server send close, connection will be closed")
	_errCloseReceived	= errors.New("client send close, connection will be closed")
	_errClosed			= errors.New("websocket connection already closed")
	_errAborted			= errors.New("websocket has net error,  already aborted")

)

type WebSocketDuplexExchanger struct {
	_stream			IO.Stream																							//upgrade原始字节流
	_options		*websockets.Options																					//websocket配置参数
	_reader			ReadFrameHandler																					//消息读取委托管道
	_r				IO.Stream																							//消息读取器
	_writer			WriteFrameHandler																					//消息发送委托管道
	_w				IO.Stream																							//消息写入器
	_state			atomic.Uint32																						//连接状态
	_rmu			sync.Mutex																							//读锁
	_wmu			sync.Mutex																							//写锁
	_smu			sync.Mutex																							//状态锁
	_rsv1			byte																								//压缩标记
	_c				bool																								//是否允许压缩
}

func (t *WebSocketDuplexExchanger) Ctor() {}

var (
	noError error
	zero64	int64
)

func (t *WebSocketDuplexExchanger) ReadAsync(buffer *bytes.Buffer, cancellationToken *threading.CancellationToken) threading.TaskAny[IReceiveResult] {
	return threading.RunTaskF21(func(exc *WebSocketDuplexExchanger, b *bytes.Buffer) IReceiveResult {
		exc._rmu.Lock()
		defer exc._rmu.Unlock()
		frameType, continuation, n, fin, remain, err := noFrame, false, zero64, false, zero64, noError
		for err == nil && !fin {
			var current int																								//当前帧类型
			c := &ReadContext{ _remaining: remain, _ecr: exc._c }
			current, n, fin, err = exc._reader(b, exc._r, c)
			remain = c._remaining
			switch {
			case current == TextMessage || current == BinaryMessage:													//已读取了数据，应有后续分片，但帧类型不为continuation
				if continuation {
					err = ErrUnexpectedMessage
				} else {
					frameType = current
				}
			case err != nil:
				switch err.(type) {
				case IWebSocketCloseError:
					exc._state.Store(CloseReceived)
					exc._stream.CloseAsync().ContinueWith(func(states ...any) {
						exc._state.Store(Closed)
					})
				case net.Error:
					exc._state.Store(Aborted)
					exc._stream.CloseAsync()
				}
			}
			continuation = !fin
		}
		return &ReceiveResult{ _t: frameType, _c: n, _e: err}
	}, cancellationToken, t, buffer)
}

func (t *WebSocketDuplexExchanger) WriteAsync(messageType int, data []byte, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	return threading.RunTaskF31(func(exc *WebSocketDuplexExchanger, m int, d []byte) error {
		exc._wmu.Lock()
		defer exc._wmu.Unlock()
		var err error
		switch exc._state.Load() {
		case None:
			err = _errNone
		case Connecting:
			err = _errConnecting
		case CloseSent:
			err = _errCloseSent
		case CloseReceived:
			err = _errCloseReceived
		case Closed:
			err = _errClosed
		case Aborted:
			err = _errAborted
		case Open:
			frameType, size, continuation, next := *(*int)(unsafe.Pointer(&m)), int64(len(d)), 1, Open
			if frameType == CloseMessage {
				exc._state.Store(CloseSent)
				next = Closed
			}
			for err == nil && exc._options.MaxWriteBufferSize().Get() > 0 && size > exc._options.MaxWriteBufferSize().Get() {
				if !exc._options.AutoWriteContinuation().Get() {
					return ErrMessageTooLarge
				}
				p := d[:exc._options.MaxWriteBufferSize().Get()]
				err = exc._writer(frameType * continuation, p, exc._w, &WriteContext{ _byte0: exc._rsv1, _fin: false })
				if err != nil {
					return err
				}
				d = d[exc._options.MaxWriteBufferSize().Get():]
				continuation = 0
				size = int64(len(d))
			}
			err = exc._writer(frameType * continuation, d, exc._w, &WriteContext{ _byte0: exc._rsv1, _fin: true})
			exc._state.Store(next)
		}
		return err
	}, cancellationToken, t, messageType, data)
}
func (t *WebSocketDuplexExchanger) CloseAsync(status uint32, description string, cancellationToken *threading.CancellationToken) threading.Task {
	buf := make([]byte, 2+len(description))
	binary.BigEndian.PutUint16(buf, uint16(status))
	copy(buf[2:], description)
	return t.WriteAsync(CloseMessage, buf, cancellationToken)
}
