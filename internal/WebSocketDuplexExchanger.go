// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"
)

import (
	"github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/threading"
)

var (
	_errFrameType           = errors.New("websocket bad message type")
	_errInvalidControlFrame = errors.New("websocket invalid control frame")
	_errInvalidUTF8         = errors.New("websocket text message is not valid UTF-8")
	_errNilReceiveBuffer    = errors.New("websocket receive buffer cannot be nil")
)

var (
	_errNone          = errors.New("websocket not shaking hands")
	_errConnecting    = errors.New("websocket is connecting")
	_errCloseSent     = errors.New("server send close, connection will be closed")
	_errCloseReceived = errors.New("client send close, connection will be closed")
	_errClosed        = errors.New("websocket connection already closed")
	_errAborted       = errors.New("websocket has net error, already aborted")
	_errCanceled      = errors.New("websocket operation canceled")
)

type WebSocketDuplexExchanger struct {
	_stream  IO.Stream
	_options *websockets.Options
	_reader  ReadFrameHandler
	_r       IO.Stream
	_writer  WriteFrameHandler
	_w       IO.Stream
	_state   atomic.Uint32
	_rmu     sync.Mutex
	_wmu     sync.Mutex
	_rsv1    byte
	_c       bool

	_partial     []byte
	_partialType int
	_fragmented  bool
	_compressed  bool
}

func (t *WebSocketDuplexExchanger) Ctor() {}

func (t *WebSocketDuplexExchanger) ReadAsync(buffer *bytes.Buffer, cancellationToken *threading.CancellationToken) threading.TaskAny[IReceiveResult] {
	return threading.RunTaskAny[IReceiveResult](func(states ...any) IReceiveResult {
		exc := states[0].(*WebSocketDuplexExchanger)
		b := states[1].(*bytes.Buffer)
		exc._rmu.Lock()
		defer exc._rmu.Unlock()
		dispose := exc.interruptOnCancellation(cancellationToken)
		defer dispose()
		if b == nil {
			return &ReceiveResult{_e: _errNilReceiveBuffer}
		}
		if cancellationToken != nil && cancellationToken.IsCancel() {
			return &ReceiveResult{_e: _errCanceled}
		}
		switch exc._state.Load() {
		case None:
			return &ReceiveResult{_e: _errNone}
		case Connecting:
			return &ReceiveResult{_e: _errConnecting}
		case Closed:
			return &ReceiveResult{_e: _errClosed}
		case Aborted:
			return &ReceiveResult{_e: _errAborted}
		}

		for {
			if cancellationToken != nil && cancellationToken.IsCancel() {
				return &ReceiveResult{_e: _errCanceled}
			}
			exc.applyReadDeadline()
			frame := &bytes.Buffer{}
			c := &ReadContext{_ecr: exc._c}
			frameType, n, fin, err := exc._reader(frame, exc._r, c)
			if err != nil {
				exc.clearPartial()
				exc.closeOnReadError(err)
				return &ReceiveResult{_t: frameType, _c: n, _e: err}
			}
			switch frameType {
			case PingMessage, PongMessage:
				b.Reset()
				_, _ = b.Write(frame.Bytes())
				return &ReceiveResult{_t: frameType, _c: int64(frame.Len())}
			case TextMessage, BinaryMessage:
				if exc._fragmented {
					err = newProtocolError("new data frame before fragmented message completed")
					exc.clearPartial()
					exc.closeOnReadError(err)
					return &ReceiveResult{_t: frameType, _c: n, _e: err}
				}
				exc._partial = append(exc._partial[:0], frame.Bytes()...)
				exc._partialType = frameType
				exc._compressed = c._decompress
				exc._fragmented = !fin
				if !fin {
					if err = exc.checkMessageLimit(); err != nil {
						exc.clearPartial()
						exc.closeOnReadError(err)
						return &ReceiveResult{_t: frameType, _c: n, _e: err}
					}
					continue
				}
				return exc.completeMessage(b)
			case continuationFrame:
				if !exc._fragmented {
					err = newProtocolError("unexpected continuation frame")
					exc.clearPartial()
					exc.closeOnReadError(err)
					return &ReceiveResult{_t: frameType, _c: n, _e: err}
				}
				exc._partial = append(exc._partial, frame.Bytes()...)
				exc._fragmented = !fin
				if !fin {
					if err = exc.checkMessageLimit(); err != nil {
						exc.clearPartial()
						exc.closeOnReadError(err)
						return &ReceiveResult{_t: frameType, _c: n, _e: err}
					}
					continue
				}
				return exc.completeMessage(b)
			default:
				err = newProtocolError("unexpected frame type")
				exc.clearPartial()
				exc.closeOnReadError(err)
				return &ReceiveResult{_t: frameType, _c: n, _e: err}
			}
		}
	}, nil, t, buffer)
}

func (t *WebSocketDuplexExchanger) WriteAsync(messageType int, data []byte, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	return threading.RunTaskAny[error](func(states ...any) error {
		exc := states[0].(*WebSocketDuplexExchanger)
		m := states[1].(int)
		d := states[2].([]byte)
		exc._wmu.Lock()
		defer exc._wmu.Unlock()
		dispose := exc.interruptOnCancellation(cancellationToken)
		defer dispose()
		if cancellationToken != nil && cancellationToken.IsCancel() {
			return _errCanceled
		}
		exc.applyWriteDeadline()

		if err := exc.writeStateError(); err != nil {
			return err
		}
		switch m {
		case TextMessage, BinaryMessage, PingMessage, PongMessage, CloseMessage:
		default:
			return _errFrameType
		}
		if m >= CloseMessage && len(d) > maxControlFramePayloadSize {
			return ErrControlFrame
		}
		if m == CloseMessage {
			if err := validateClosePayload(d); err != nil {
				return err
			}
		}
		if m == TextMessage && !utf8.Valid(d) {
			return _errInvalidUTF8
		}

		payload := d
		compressed := false
		if (m == TextMessage || m == BinaryMessage) && exc._c {
			var err error
			payload, err = compressMessage(d, exc._options.CompressionLevel().Get())
			if err != nil {
				return err
			}
			compressed = true
		}

		limit := exc._options.MaxWriteBufferSize().Get()
		if m < CloseMessage && limit > 0 && int64(len(payload)) > limit && !exc._options.AutoWriteContinuation().Get() {
			return ErrMessageTooLarge
		}

		if err := exc.writeMessageFrames(m, payload, compressed, limit); err != nil {
			exc.abortWrite()
			return err
		}
		if m == CloseMessage {
			exc._state.Store(Closed)
			_ = exc._stream.CloseAsync().Result()
		} else if state := exc._state.Load(); state == Closed || state == Aborted {
			// 并发读错误或关闭已经结束连接，发送完成不能再把状态恢复为 Open。
			return _errAborted
		}
		return nil
	}, nil, t, messageType, data)
}

func (t *WebSocketDuplexExchanger) CloseAsync(status uint32, description string, cancellationToken *threading.CancellationToken) threading.Task {
	return threading.RunTaskWithError(func(states ...any) error {
		exc := states[0].(*WebSocketDuplexExchanger)
		code := states[1].(uint32)
		text := states[2].(string)
		if exc == nil {
			return nil
		}
		dispose := exc.interruptOnCancellation(cancellationToken)
		defer dispose()
		if cancellationToken != nil && cancellationToken.IsCancel() {
			return _errCanceled
		}
		exc._wmu.Lock()
		defer exc._wmu.Unlock()
		exc.applyWriteDeadline()
		switch exc._state.Load() {
		case Closed, Aborted:
			return nil
		case CloseSent:
			exc.finishClose()
			return nil
		}
		exc.writeCloseLocked(code, text)
		if state := exc._state.Load(); state == Aborted {
			return _errAborted
		}
		return nil
	}, nil, t, status, description)
}

func (t *WebSocketDuplexExchanger) applyReadDeadline() {
	if t == nil || t._stream == nil || !t._stream.CanTimeout() {
		return
	}
	t._stream.ReadTimeout().Set(t._options.IdleTimeout().Get())
}

func (t *WebSocketDuplexExchanger) applyWriteDeadline() {
	if t == nil || t._stream == nil || !t._stream.CanTimeout() {
		return
	}
	t._stream.WriteTimeout().Set(t._options.SendMessageTimeout().Get())
}

func (t *WebSocketDuplexExchanger) interruptOnCancellation(token *threading.CancellationToken) func() {
	if t == nil || token == nil {
		return func() {}
	}
	return token.RegisterDisposable(func([]any) {
		// 关闭底层连接是中断阻塞读写最可靠的方式；连接一旦取消即不可继续复用。
		_ = t._stream.Close()
	})
}

func (t *WebSocketDuplexExchanger) writeMessageFrames(messageType int, payload []byte, compressed bool, limit int64) error {
	if messageType >= CloseMessage || limit <= 0 || int64(len(payload)) <= limit || !t._options.AutoWriteContinuation().Get() {
		return t.writeFrame(messageType, payload, true, compressed, true)
	}
	first := true
	for len(payload) > 0 {
		n := int64(len(payload))
		if n > limit {
			n = limit
		}
		fin := n == int64(len(payload))
		if err := t.writeFrame(messageTypeForFragment(messageType, first), payload[:n], fin, compressed, first); err != nil {
			return err
		}
		payload = payload[n:]
		first = false
	}
	if first {
		return t.writeFrame(messageType, nil, true, compressed, true)
	}
	return nil
}

func (t *WebSocketDuplexExchanger) writeFrame(messageType int, payload []byte, fin bool, compressed bool, first bool) error {
	var rsv1 byte
	if compressed && first && messageType == TextMessage || compressed && first && messageType == BinaryMessage {
		rsv1 = t._rsv1
	}
	return t._writer(messageType, payload, t._w, &WriteContext{_byte0: rsv1, _fin: fin})
}

func (t *WebSocketDuplexExchanger) completeMessage(buffer *bytes.Buffer) IReceiveResult {
	message := append([]byte(nil), t._partial...)
	messageType := t._partialType
	compressed := t._compressed
	t.clearPartial()
	if compressed {
		var err error
		message, err = decompressMessage(message, t._options.MaxReadBufferSize().Get())
		if err != nil {
			t.closeOnReadError(err)
			return &ReceiveResult{_t: messageType, _e: err}
		}
	}
	if messageType == TextMessage && !utf8.Valid(message) {
		err := &CloseError{code: InvalidPayloadData, text: "invalid utf8 text message"}
		t.closeOnReadError(err)
		return &ReceiveResult{_t: messageType, _e: err}
	}
	limit := t._options.MaxReadBufferSize().Get()
	if limit > 0 && int64(len(message)) > limit {
		t.closeOnReadError(ErrMessageTooLarge)
		return &ReceiveResult{_t: messageType, _e: ErrMessageTooLarge}
	}
	buffer.Reset()
	_, _ = buffer.Write(message)
	return &ReceiveResult{_t: messageType, _c: int64(len(message))}
}

func (t *WebSocketDuplexExchanger) checkMessageLimit() error {
	limit := t._options.MaxReadBufferSize().Get()
	if limit > 0 && int64(len(t._partial)) > limit {
		return ErrMessageTooLarge
	}
	return nil
}

func (t *WebSocketDuplexExchanger) clearPartial() {
	t._partial = nil
	t._partialType = 0
	t._fragmented = false
	t._compressed = false
}

func (t *WebSocketDuplexExchanger) writeStateError() error {
	switch t._state.Load() {
	case None:
		return _errNone
	case Connecting:
		return _errConnecting
	case CloseSent:
		return _errCloseSent
	case CloseReceived:
		return _errCloseReceived
	case Closed:
		return _errClosed
	case Aborted:
		return _errAborted
	}
	return nil
}

func (t *WebSocketDuplexExchanger) closeOnReadError(err error) {
	state := t._state.Load()
	if state == Closed || state == Aborted {
		return
	}
	if closeErr, ok := err.(IWebSocketCloseError); ok {
		switch closeErr.Code() {
		case websockets.Abnormal, websockets.Empty, websockets.TLSHandshake:
			t.abort()
			return
		}
		if state == CloseSent {
			t.finishClose()
			return
		}
		t._wmu.Lock()
		t.writeCloseLocked(uint32(closeErr.Code()), closeErr.Error())
		t._wmu.Unlock()
		return
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		t.abort()
		return
	}
	if errors.Is(err, ErrUnexpectedEOF) {
		t.abort()
		return
	}
	t._wmu.Lock()
	t.writeCloseLocked(ProtocolError, err.Error())
	t._wmu.Unlock()
}

func (t *WebSocketDuplexExchanger) writeCloseLocked(status uint32, description string) {
	for {
		state := t._state.Load()
		if state == Closed || state == Aborted {
			return
		}
		if t._state.CompareAndSwap(state, CloseSent) {
			break
		}
	}
	payload := makeClosePayload(status, description)
	if err := t._writer(CloseMessage, payload, t._w, &WriteContext{_fin: true}); err != nil {
		t.abort()
		return
	}
	t.finishClose()
}

func (t *WebSocketDuplexExchanger) abortWrite() {
	t.abort()
}

func (t *WebSocketDuplexExchanger) abort() {
	for {
		state := t._state.Load()
		if state == Aborted {
			break
		}
		if t._state.CompareAndSwap(state, Aborted) {
			break
		}
	}
	_ = t._stream.Close()
}

func (t *WebSocketDuplexExchanger) finishClose() {
	for {
		state := t._state.Load()
		if state == Closed || state == Aborted {
			break
		}
		if t._state.CompareAndSwap(state, Closed) {
			break
		}
	}
	_ = t._stream.Close()
}

func messageTypeForFragment(messageType int, first bool) int {
	if first {
		return messageType
	}
	return continuationFrame
}

func makeClosePayload(status uint32, description string) []byte {
	if !ValidCloseCodes[WebSocketCloseStatus(status)] || status == Empty || status == Abnormal || status == TLSHandshake {
		status = ProtocolError
	}
	description = strings.ToValidUTF8(description, "\uFFFD")
	text := []byte(description)
	for len(text) > maxControlFramePayloadSize-2 {
		_, size := utf8.DecodeLastRune(text)
		text = text[:len(text)-size]
	}
	payload := make([]byte, 2+len(text))
	binary.BigEndian.PutUint16(payload[:2], uint16(status))
	copy(payload[2:], text)
	return payload
}

func validateClosePayload(payload []byte) error {
	if len(payload) == 0 {
		return nil
	}
	if len(payload) == 1 {
		return newProtocolError("invalid close frame payload length")
	}
	closeCode := binary.BigEndian.Uint16(payload[:2])
	if !ValidCloseCodes[WebSocketCloseStatus(closeCode)] {
		return ErrBadCloseCode
	}
	if !utf8.Valid(payload[2:]) {
		return ErrInvalidClosePayload
	}
	return nil
}

func compressMessage(data []byte, level int) ([]byte, error) {
	if level <= 0 {
		return append([]byte(nil), data...), nil
	}
	buffer := &bytes.Buffer{}
	writer, err := flate.NewWriter(buffer, level)
	if err != nil {
		return nil, err
	}
	if _, err = writer.Write(data); err != nil {
		return nil, err
	}
	if err = writer.Flush(); err != nil {
		return nil, err
	}
	compressed := append([]byte(nil), buffer.Bytes()...)
	if len(compressed) >= 4 && bytes.Equal(compressed[len(compressed)-4:], []byte{0x00, 0x00, 0xff, 0xff}) {
		compressed = compressed[:len(compressed)-4]
	}
	return compressed, nil
}

func decompressMessage(data []byte, limit int64) ([]byte, error) {
	source := make([]byte, 0, len(data)+9)
	source = append(source, data...)
	// RFC 7692 removes the sync-flush marker from the wire. Re-add it and
	// finish the DEFLATE stream so flate.Reader can report a clean EOF.
	source = append(source, 0x00, 0x00, 0xff, 0xff, 0x01, 0x00, 0x00, 0xff, 0xff)
	reader := flate.NewReader(bytes.NewReader(source))
	defer reader.Close()
	var output []byte
	var err error
	if limit > 0 {
		output, err = io.ReadAll(io.LimitReader(reader, limit+1))
	} else {
		output, err = io.ReadAll(reader)
	}
	if err != nil {
		return nil, err
	}
	if limit > 0 && int64(len(output)) > limit {
		return nil, ErrMessageTooLarge
	}
	return output, nil
}
