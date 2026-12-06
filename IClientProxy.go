// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by a BSD-style license that can
// be found in the LICENSE file.

package websockets

import (
	"errors"
	"fmt"
	"sync"
)

import (
	"github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core/threading"
)

const clientProxyFanoutLimit = 32

var (
	errClientProxyNilTask   = errors.New("websocket send returned a nil task")
	errClientProxyCanceled  = errors.New("websocket client proxy operation canceled")
	errClientProxyQueueGone = errors.New("websocket client proxy queue is unavailable")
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
	_dispatcher *sendDispatcher
}

var sharedSendDispatcher = &sendDispatcher{_queues: make(map[string]*connectionQueue)}

func (t *clientProxy) Ctor() {}

func (t *clientProxy) Ctor_(websockets map[string]websockets.IWebSocket) {
	t._websockets = websockets
	t._dispatcher = sharedSendDispatcher
}

func (t *clientProxy) SendStringAsync(message string, err func(string, error), cancellationToken *threading.CancellationToken) threading.Task {
	payload := []byte(message)
	return t.broadcast(cancellationToken, err, func(ws websockets.IWebSocket) error {
		task := ws.SendAsync(websockets.TextMessage, payload, cancellationToken)
		if task == nil {
			return errClientProxyNilTask
		}
		result := task.Result()
		if task.IsCanceled() {
			return taskFailure(task)
		}
		return result
	})
}

func (t *clientProxy) SendBinaryAsync(message []byte, err func(string, error), cancellationToken *threading.CancellationToken) threading.Task {
	payload := append([]byte(nil), message...)
	return t.broadcast(cancellationToken, err, func(ws websockets.IWebSocket) error {
		task := ws.SendAsync(websockets.BinaryMessage, payload, cancellationToken)
		if task == nil {
			return errClientProxyNilTask
		}
		result := task.Result()
		if task.IsCanceled() {
			return taskFailure(task)
		}
		return result
	})
}

func (t *clientProxy) CloseAsync(status WebSocketCloseStatus, description string, cancellationToken *threading.CancellationToken) threading.Task {
	return t.broadcast(cancellationToken, nil, func(ws websockets.IWebSocket) error {
		task := ws.CloseAsync(status, description, cancellationToken)
		if task == nil {
			return errClientProxyNilTask
		}
		task.Wait()
		return taskFailure(task)
	})
}

type clientProxyJob struct {
	id     string
	socket websockets.IWebSocket
	queue  *connectionQueue
	token  *threading.CancellationToken
	report func(string, error)
	send   func(websockets.IWebSocket) error
	done   func(error)
}

func (t *clientProxy) broadcast(cancellationToken *threading.CancellationToken, report func(string, error), operation func(websockets.IWebSocket) error) threading.Task {
	if t == nil || len(t._websockets) == 0 {
		return threading.CompletedTask()
	}
	if cancellationToken != nil && cancellationToken.IsCancel() {
		return threading.FromError(errClientProxyCanceled)
	}
	dispatcher := t.dispatcher()
	jobs := make([]*clientProxyJob, 0, len(t._websockets))
	results := make(chan error, len(t._websockets))
	for id, socket := range t._websockets {
		if socket == nil {
			continue
		}
		jobs = append(jobs, &clientProxyJob{
			id:     id,
			socket: socket,
			token:  cancellationToken,
			report: report,
			send:   operation,
			done: func(err error) {
				results <- err
			},
		})
	}
	if len(jobs) == 0 {
		return threading.CompletedTask()
	}
	// 在返回任务前同步登记队列，保证连续调用的广播按调用顺序进入每连接 FIFO。
	for _, job := range jobs {
		dispatcher.submit(job)
	}
	return threading.RunTaskWithError(func(states ...any) error {
		failures := make([]error, 0, len(jobs))
		for range jobs {
			if err := <-results; err != nil {
				failures = append(failures, err)
			}
		}
		return errors.Join(failures...)
	}, nil)
}

func (t *clientProxy) dispatcher() *sendDispatcher {
	if t != nil && t._dispatcher != nil {
		return t._dispatcher
	}
	return sharedSendDispatcher
}

type sendDispatcher struct {
	_mu      sync.Mutex
	_cond    *sync.Cond
	_queues  map[string]*connectionQueue
	_ready   []*clientProxyJob
	_started bool
}

type connectionQueue struct {
	pending []*clientProxyJob
	running bool
}

func (t *sendDispatcher) submit(job *clientProxyJob) {
	if job == nil {
		return
	}
	t._mu.Lock()
	defer t._mu.Unlock()
	t.ensureStartedLocked()
	if t._queues == nil {
		t._queues = make(map[string]*connectionQueue)
	}
	queue := t._queues[job.id]
	if queue == nil {
		queue = &connectionQueue{}
		t._queues[job.id] = queue
	}
	job.queue = queue
	queue.pending = append(queue.pending, job)
	if queue.running {
		return
	}
	queue.running = true
	t._ready = append(t._ready, job)
	t._cond.Signal()
}

func (t *sendDispatcher) ensureStartedLocked() {
	if t._cond == nil {
		t._cond = sync.NewCond(&t._mu)
	}
	if t._queues == nil {
		t._queues = make(map[string]*connectionQueue)
	}
	if t._started {
		return
	}
	t._started = true
	for index := 0; index < clientProxyFanoutLimit; index++ {
		threading.RunTask(func(...any) {
			t.worker()
		}, nil)
	}
}

func (t *sendDispatcher) worker() {
	for {
		t._mu.Lock()
		for len(t._ready) == 0 {
			t._cond.Wait()
		}
		job := t._ready[0]
		t._ready[0] = nil
		t._ready = t._ready[1:]
		t._mu.Unlock()

		err := t.runJob(job)
		if err != nil {
			reportClientProxyError(job.report, job.id, err)
		}
		t.finish(job)
		if job.done != nil {
			job.done(err)
		}
	}
}

func (t *sendDispatcher) runJob(job *clientProxyJob) (err error) {
	if job == nil {
		return errClientProxyQueueGone
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("websocket client proxy panic: %v", recovered)
		}
	}()
	if job.token != nil && job.token.IsCancel() {
		return errClientProxyCanceled
	}
	if job.send == nil {
		return errClientProxyQueueGone
	}
	return job.send(job.socket)
}

func (t *sendDispatcher) finish(job *clientProxyJob) {
	t._mu.Lock()
	defer t._mu.Unlock()
	queue := job.queue
	if queue == nil || len(queue.pending) == 0 {
		return
	}
	queue.pending[0] = nil
	queue.pending = queue.pending[1:]
	if len(queue.pending) > 0 {
		t._ready = append(t._ready, queue.pending[0])
		t._cond.Signal()
		return
	}
	queue.running = false
	if t._queues[job.id] == queue {
		delete(t._queues, job.id)
	}
}

func reportClientProxyError(report func(string, error), connectionID string, err error) {
	if report == nil || err == nil {
		return
	}
	defer func() {
		_ = recover()
	}()
	report(connectionID, err)
}
