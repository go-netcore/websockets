// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"bytes"
	"compress/flate"
	"errors"
	"github.com/go-netcore/core/threading"
	"io"
	"strconv"
	"sync"
	"time"
)

import (
	"github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core/IO"
)

const (
	TextMessage					= 1
	BinaryMessage				= 2
	CloseMessage				= 8
	PingMessage					= 9
	PongMessage					= 10
)
const (
	None					uint32 = 0
	Connecting		 		uint32 = 1
	Open			 		uint32 = 2
	CloseSent		 		uint32 = 3
	CloseReceived	 		uint32 = 4
	Closed			 		uint32 = 5
	Aborted			 		uint32 = 6
)
const (
	Normal             		uint32 = 1000
	Unavailable        		uint32 = 1001
	ProtocolError      		uint32 = 1002
	InvalidMessageType 		uint32 = 1003
	Empty              		uint32 = 1005
	Abnormal           		uint32 = 1006
	InvalidPayloadData 		uint32 = 1007
	PolicyViolation    		uint32 = 1008
	MessageTooLarge			uint32 = 1009
	MandatoryExtension 		uint32 = 1010
	ServerError				uint32 = 1011
	ServiceRestart			uint32 = 1012
	TryAgainLater			uint32 = 1013
	TLSHandshake			uint32 = 1015
)
// RFC 6455第5.2节中的帧头部分常量
const (
	//offset 0
	finalBit				= 0x80
	rsv1Bit				= 0x40
	rsv2Bit				= 0x20
	rsv3Bit				= 0x10
	//offset 1
	maskBit 				= 0x80
	maxFrameHeaderSize		= 2 + 8 + 4 // Fixed header + length + mask
	maxControlFramePayloadSize	= 125
	writeWait		= time.Second
	defaultReadBufferSize		= 4096
	defaultWriteBufferSize		= 4096
	continuationFrame			= 0
	noFrame						= -1
)

var (
	ValidCloseCodes = websockets.ValidCloseCodes
	ErrReadLimit				= errors.New("websocket read limit exceeded")
	ErrMessageTooLarge			= errors.New("websocket message too large")
	ErrBadCloseCode				= &CloseError{ Unavailable, "bad close code"}
	ErrInvalidClosePayload		= errors.New("invalid utf8 payload in close frame")
	ErrUnexpectedEOF			= &CloseError{ Abnormal, io.ErrUnexpectedEOF.Error()}
	ErrUnexpectedMessage		= errors.New("websocket internal error, unexpected text or binary in Reader")
	ErrControlFrame				= errors.New("len > 125 for control")
)

type WebSocketMessageType 	= websockets.WebSocketMessageType
type WebSocketCloseStatus 	= websockets.WebSocketCloseStatus
type WebSocketState			= websockets.WebSocketState
type IWebSocketCloseError	= websockets.IWebSocketCloseError
type Options				= websockets.Options

type NetError struct {
	msg       string
	temporary bool
	timeout   bool
}
type IReceiveResult = websockets.IReceiveResult
func (t *NetError) Error() string {
	return t.msg
}
func (t *NetError) Temporary() bool {
	return t.temporary
}
func (t *NetError) Timeout() bool {
	return t.timeout
}

type ReceiveResult struct {
	_c		int64
	_t		int
	_e		error

}
func (t *ReceiveResult) Ctor() {}

func (t *ReceiveResult) Count() int64 {
	return t._c
}

func (t *ReceiveResult) MessageType() WebSocketMessageType {
	return  WebSocketMessageType(t._t)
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
	_exchanger		*WebSocketDuplexExchanger
	_mu				sync.Mutex
}

func (t *DefaultWebsocket) Ctor() {}

func (t *DefaultWebsocket) Ctor_(s IO.Stream, options *Options, reader ReadFrameHandler, writer WriteFrameHandler, cpr bool) {
	var w IO.Stream
	var rsv1 byte
	if cpr {
		b := bytes.NewBuffer(make([]byte, 0))
		f, _ := flate.NewWriter(&SegmentationWriter{ w: b }, options.CompressionLevel().Get())
		w = &CompressionWriter{ s: s, w: f, b: b}
		rsv1 = rsv1Bit
	} else {
		w = &NormalWriter{ s: s, b: bytes.NewBuffer(make([]byte, 0)) }
	}
	w.WriteTimeout().Set(options.SendMessageTimeout().Get())
	t._exchanger = &WebSocketDuplexExchanger{ _stream: s, _options: options, _reader: reader, _r: &DecryptReader{ _ws: s }, _writer: writer, _w: w, _c: cpr, _rsv1: rsv1}
	t._exchanger._state.Store(Connecting)
}

func (t *DefaultWebsocket) SendAsync(messageType WebSocketMessageType, data []byte, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	return t._exchanger.WriteAsync(int(messageType), data, cancellationToken)
}

func (t *DefaultWebsocket) ReceiveAsync(buffer *bytes.Buffer, cancellationToken *threading.CancellationToken) threading.TaskAny[IReceiveResult] {
	return t._exchanger.ReadAsync(buffer, cancellationToken)
}

func (t *DefaultWebsocket)  CloseAsync(status WebSocketCloseStatus, description string, cancellationToken *threading.CancellationToken) threading.Task {
	if !ValidCloseCodes[status] {
		panic("not support close status code: " + strconv.FormatInt(int64(status), 10))
	}
	return t._exchanger.CloseAsync(uint32(status), description, cancellationToken)
}

func (t *DefaultWebsocket) State() WebSocketState {
	return WebSocketState(t._exchanger._state.Load())
}

func (t *DefaultWebsocket) Options() Options {
	return *t._exchanger._options
}
