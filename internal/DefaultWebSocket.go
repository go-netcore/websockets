// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"bytes"
	"errors"
	"io"

	"github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/threading"
)

const (
	TextMessage   = 1
	BinaryMessage = 2
	CloseMessage  = 8
	PingMessage   = 9
	PongMessage   = 10
)
const (
	None          uint32 = 0
	Connecting    uint32 = 1
	Open          uint32 = 2
	CloseSent     uint32 = 3
	CloseReceived uint32 = 4
	Closed        uint32 = 5
	Aborted       uint32 = 6
)
const (
	Normal             uint32 = 1000
	Unavailable        uint32 = 1001
	ProtocolError      uint32 = 1002
	InvalidMessageType uint32 = 1003
	Empty              uint32 = 1005
	Abnormal           uint32 = 1006
	InvalidPayloadData uint32 = 1007
	PolicyViolation    uint32 = 1008
	MessageTooLarge    uint32 = 1009
	MandatoryExtension uint32 = 1010
	ServerError        uint32 = 1011
	ServiceRestart     uint32 = 1012
	TryAgainLater      uint32 = 1013
	TLSHandshake       uint32 = 1015
)

// RFC 6455第5.2节中的帧头部分常量
const (
	//offset 0
	finalBit = 0x80
	rsv1Bit  = 0x40
	rsv2Bit  = 0x20
	rsv3Bit  = 0x10
	//offset 1
	maskBit                    = 0x80
	maxControlFramePayloadSize = 125
	continuationFrame          = 0
	noFrame                    = -1
)

var (
	ValidCloseCodes        = websockets.ValidCloseCodes
	ErrMessageTooLarge     = &CloseError{MessageTooLarge, "websocket message too large"}
	ErrBadCloseCode        = &CloseError{ProtocolError, "bad close code"}
	ErrInvalidClosePayload = &CloseError{InvalidPayloadData, "invalid utf8 payload in close frame"}
	ErrUnexpectedEOF       = &CloseError{Abnormal, io.ErrUnexpectedEOF.Error()}
	ErrControlFrame        = &CloseError{ProtocolError, "control frame payload exceeds 125 bytes"}
)

func newProtocolError(text string) error {
	return &CloseError{code: ProtocolError, text: text}
}

type WebSocketMessageType = websockets.WebSocketMessageType
type WebSocketCloseStatus = websockets.WebSocketCloseStatus
type WebSocketState = websockets.WebSocketState
type IWebSocketCloseError = websockets.IWebSocketCloseError
type Options = websockets.Options

type IReceiveResult = websockets.IReceiveResult

type ReceiveResult struct {
	_c int64
	_t int
	_e error
}

func (t *ReceiveResult) Ctor() {}

func (t *ReceiveResult) Count() int64 {
	return t._c
}

func (t *ReceiveResult) MessageType() WebSocketMessageType {
	return WebSocketMessageType(t._t)
}
func (t *ReceiveResult) Error() error {
	return t._e
}

type CloseError struct {
	// RFC 6455, 11.7.~
	code uint32
	text string
}

func (t *CloseError) Code() WebSocketCloseStatus {
	return WebSocketCloseStatus(t.code)
}

func (t *CloseError) Error() string {
	return t.text
}

type DefaultWebsocket struct {
	IO.StreamBase
	_exchanger *WebSocketDuplexExchanger
}

func (t *DefaultWebsocket) Ctor() {}

func (t *DefaultWebsocket) Ctor_(s IO.Stream, options *Options, reader ReadFrameHandler, writer WriteFrameHandler, cpr bool) {
	if options == nil {
		options = &Options{}
		options.Ctor()
	}
	w := &NormalWriter{s: s, b: bytes.NewBuffer(make([]byte, 0))}
	var rsv1 byte
	if cpr {
		rsv1 = rsv1Bit
	}
	w.WriteTimeout().Set(options.SendMessageTimeout().Get())
	t._exchanger = &WebSocketDuplexExchanger{_stream: s, _options: options, _reader: reader, _r: &DecryptReader{_ws: s}, _writer: writer, _w: w, _c: cpr, _rsv1: rsv1}
	t._exchanger._state.Store(Connecting)
}

func (t *DefaultWebsocket) SendAsync(messageType WebSocketMessageType, data []byte, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	if t == nil || t._exchanger == nil {
		return threading.FromResult(errors.New("websocket is not initialized"))
	}
	return t._exchanger.WriteAsync(int(messageType), data, cancellationToken)
}

func (t *DefaultWebsocket) ReceiveAsync(buffer *bytes.Buffer, cancellationToken *threading.CancellationToken) threading.TaskAny[IReceiveResult] {
	if t == nil || t._exchanger == nil {
		return threading.FromResult[IReceiveResult](&ReceiveResult{_e: errors.New("websocket is not initialized")})
	}
	return t._exchanger.ReadAsync(buffer, cancellationToken)
}

func (t *DefaultWebsocket) CloseAsync(status WebSocketCloseStatus, description string, cancellationToken *threading.CancellationToken) threading.Task {
	if t == nil || t._exchanger == nil {
		return threading.CompletedTask()
	}
	return t._exchanger.CloseAsync(uint32(status), description, cancellationToken)
}

func (t *DefaultWebsocket) State() WebSocketState {
	if t == nil || t._exchanger == nil {
		return websockets.None
	}
	return WebSocketState(t._exchanger._state.Load())
}

func (t *DefaultWebsocket) Options() Options {
	if t == nil || t._exchanger == nil || t._exchanger._options == nil {
		options := Options{}
		options.Ctor()
		return options
	}
	return t._exchanger._options.Clone()
}
