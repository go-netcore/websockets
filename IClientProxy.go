// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package websockets

import "unsafe"

import (
	"github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core/threading"
)

// IClientProxy define the method for sending websocket messages
// to the client.
type IClientProxy interface {
	// SendStringAsync send text message to all connections of the
	// current proxy.
	//
	// TextMessage = 1
	SendStringAsync(message string, err func(connectionId string, err error), cancellationToken *threading.CancellationToken) threading.Task
	// SendBinaryAsync send binary message to all connections of the
	// current proxy.
	//
	// TextMessage = 2
	SendBinaryAsync(message []byte, err func(connectionId string, err error), cancellationToken *threading.CancellationToken) threading.Task
	// CloseAsync close all connections to the current proxy, be
	// sure to use the correct status code.
	CloseAsync(status WebSocketCloseStatus, description string, cancellationToken *threading.CancellationToken) threading.Task
}

type clientProxy struct {
	_websockets map[string]websockets.IWebSocket
}

func (t *clientProxy) Ctor() {}

func (t *clientProxy) Ctor_(websockets map[string]websockets.IWebSocket) {
	t._websockets = websockets
}

func (t *clientProxy) SendStringAsync(message string, err func(string, error), cancellationToken *threading.CancellationToken) threading.Task {
	for k, ws := range t._websockets {
		ws.SendAsync(websockets.TextMessage, *(*[]byte)(unsafe.Pointer(&message)), threading.CreateLinkedTokenSource(cancellationToken).Token()).ContinueWithA2(func(r error, states ...any) {
			if r != nil {
				states[1].(func(string, error))(states[0].(string), r)
			}
		}, k, err)
	}
	return threading.CompletedTask()
}

func (t *clientProxy) SendBinaryAsync(message []byte, err func(string, error), cancellationToken *threading.CancellationToken) threading.Task {
	for k, ws := range t._websockets {
		ws.SendAsync(websockets.BinaryMessage, message, threading.CreateLinkedTokenSource(cancellationToken).Token()).ContinueWithA2(func(r error, states ...any) {
			if r != nil {
				states[1].(func(string, error))(states[0].(string), r)
			}
		}, k, err)
	}
	return threading.CompletedTask()
}

func (t *clientProxy) CloseAsync(status WebSocketCloseStatus, description string, cancellationToken *threading.CancellationToken) threading.Task {
	for _, ws := range t._websockets {
		ws.CloseAsync(status, description, threading.CreateLinkedTokenSource(cancellationToken).Token())
	}
	return threading.CompletedTask()
}