// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package websockets

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"time"
)

import (
	"github.com/go-netcore/abs/http"
	"github.com/go-netcore/abs/http/status"
	"github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/guid"
	"github.com/go-netcore/core/logging"
	"github.com/go-netcore/core/threading"
	"github.com/go-netcore/websockets/internal"
)

const (
	hubCallbackTimeout = time.Second * 30
	hubCleanupTimeout  = time.Second * 5
)

var (
	errHeartbeatTimeout = errors.New("websocket heartbeat timed out waiting for pong")
	errTaskTimeout      = errors.New("websocket task timed out")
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
	supervisor := context.WebSocket()
	if supervisor == nil || !supervisor.IsWebSocketRequest() {
		return next(context)
	}
	services := context.RequestServices().Get()
	if services == nil {
		t.fail(context, "websocket hub request services are not available")
		return threading.CompletedTask()
	}
	hub, err := createHubInstance(services, t._hubType)
	if err != nil {
		t.fail(context, "websocket hub type cannot be resolved: "+err.Error())
		return threading.CompletedTask()
	}
	accepted := supervisor.AcceptWebSocketAsync()
	return threading.RunTaskWithError(func(states ...any) error {
		socket := accepted.Result()
		if socket == nil {
			return nil
		}
		t.serve(context, socket, hub)
		return nil
	}, nil)
}

func createHubInstance(services core.IServiceProvider, hubType core.Type) (hub IHub, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			hub = nil
			err = fmt.Errorf("websocket hub construction panic: %v", recovered)
		}
	}()
	instance := services.CreateInstance(hubType)
	hub, ok := instance.(IHub)
	if !ok || hub == nil {
		return nil, errors.New("websocket hub instance does not implement IHub")
	}
	return hub, nil
}

func (t *webSocketHubMiddleware) serve(context http.IHttpContext, ws websockets.IWebSocket, hub IHub) {
	id := guid.NewGuid().ToMicrosoftString()
	abort := context.RequestAborted().Get()
	source := threading.CreateLinkedTokenSource(abort)
	token := source.Token()
	liveness := &hubLiveness{}
	var serveErr error

	// 所有退出路径（正常断开、回调失败、同步 panic）都必须执行同一套收尾逻辑。
	defer func() {
		if recovered := recover(); recovered != nil {
			serveErr = fmt.Errorf("websocket hub serve panic: %v", recovered)
			logClient(t._logger, logging.ERROR, id, "%s", serveErr.Error())
		}
		defer func() {
			if recovered := recover(); recovered != nil {
				logClient(t._logger, logging.ERROR, id, "websocket hub cleanup panic: %v", recovered)
			}
			source.Dispose()
			t.log(logging.INFORMATION, "WebSocket disconnected - [%s]", id)
		}()

		source.Cancel()
		closeTask, err := invokeTask(func() threading.Task {
			return ws.CloseAsync(websockets.Normal, "normal closure", nil)
		})
		if err == nil {
			err = awaitTaskWithTimeout(closeTask, hubCleanupTimeout)
		}
		if err != nil && serveErr == nil {
			serveErr = err
		}
		if err := awaitHubCallback("OnDisconnectedAsync", id, t._logger, func() threading.Task {
			return hub.OnDisconnectedAsync(serveErr)
		}); err != nil && serveErr == nil {
			serveErr = err
		}
		hub.Context().Set(nil)
	}()

	hubContext := &internal.HubConnectionContext{}
	hubContext.Ctor4Default(id, ws, context)
	hub.Context().Set(hubContext)
	t.log(logging.INFORMATION, "WebSocket connected - [%s]", id)
	if err := awaitHubCallback("OnConnectedAsync", id, t._logger, hub.OnConnectedAsync); err != nil {
		serveErr = err
		return
	}

	done := make(chan error, 2)
	threading.RunTaskWithError(func(...any) error {
		done <- runHubWorker("listener", id, t._logger, func() error {
			return listener(id, ws, hub, t._logger, token, liveness)
		})
		return nil
	}, nil)
	threading.RunTaskWithError(func(...any) error {
		done <- runHubWorker("heartbeat", id, t._logger, func() error {
			return heartbeat(id, ws, t._logger, token, liveness)
		})
		return nil
	}, nil)
	serveErr = <-done
	source.Cancel()

	select {
	case <-done:
	case <-time.After(hubCleanupTimeout):
		t.log(logging.ERROR, "WebSocket worker cleanup timed out - [%s]", id)
	}
}

func (t *webSocketHubMiddleware) fail(context http.IHttpContext, message string) {
	t.log(logging.ERROR, "%s", message)
	if context == nil || context.Response() == nil || context.Response().HasStarted() {
		return
	}
	context.Response().StatusCode().Set(status.InternalServerError)
	if err := awaitTaskWithTimeout(context.Response().CompleteAsync(), hubCleanupTimeout); err != nil {
		t.log(logging.ERROR, "websocket hub failure response could not be completed: %s", err.Error())
	}
}

func (t *webSocketHubMiddleware) log(level logging.LogLevel, format string, args ...any) {
	if t._logger != nil {
		t._logger.Log(level, format, args...)
	}
}

type hubLiveness struct {
	_mu          sync.Mutex
	_sent        uint64
	_acked       uint64
	_lastInbound time.Time
	_lastPong    time.Time
}

func (t *hubLiveness) inbound() {
	t._mu.Lock()
	t._lastInbound = time.Now()
	t._mu.Unlock()
}

func (t *hubLiveness) pong() {
	t._mu.Lock()
	// 任意 Pong 都证明对端仍可读；清空此前累计的待确认 Ping。
	t._acked = t._sent
	t._lastPong = time.Now()
	t._mu.Unlock()
}

func (t *hubLiveness) pingSent() {
	t._mu.Lock()
	t._sent++
	t._mu.Unlock()
}

func (t *hubLiveness) outstanding() bool {
	t._mu.Lock()
	defer t._mu.Unlock()
	return t._sent > t._acked
}

func listener(id string, ws websockets.IWebSocket, hub IHub, logger logging.ILogger, token *threading.CancellationToken, liveness *hubLiveness) error {
	buffer := bytes.NewBuffer(make([]byte, 0))
	for token == nil || !token.IsCancel() {
		buffer.Reset()
		result := ws.ReceiveAsync(buffer, token).Result()
		if result == nil {
			return errors.New("websocket receive returned a nil result")
		}
		if err := result.Error(); err != nil {
			if closeError, ok := err.(IWebSocketCloseError); ok {
				logClient(logger, logging.INFORMATION, id, "websocket closed - code:%d text:%s", closeError.Code(), closeError.Error())
				return err
			}
			logClient(logger, logging.INFORMATION, id, "websocket receive ended - %s", err.Error())
			return err
		}
		liveness.inbound()
		switch result.MessageType() {
		case websockets.TextMessage, websockets.BinaryMessage:
			message := append([]byte(nil), buffer.Bytes()...)
			if err := awaitHubCallback("OnReceiveAsync", id, logger, func() threading.Task {
				return hub.OnReceiveAsync(result.MessageType(), message, nil)
			}); err != nil {
				return err
			}
		case websockets.PingMessage:
			payload := append([]byte(nil), buffer.Bytes()...)
			task := ws.SendAsync(websockets.PongMessage, payload, token)
			if task == nil {
				return errors.New("websocket pong send returned a nil task")
			}
			if err := task.Result(); err != nil {
				return err
			}
		case websockets.PongMessage:
			liveness.pong()
		}
	}
	return nil
}

func heartbeat(id string, ws websockets.IWebSocket, logger logging.ILogger, token *threading.CancellationToken, liveness *hubLiveness) error {
	if token == nil {
		return nil
	}
	options := ws.Options()
	interval := options.KeepAliveInterval().Get()
	retry := options.Retry().Get()
	if interval <= 0 {
		// 禁用心跳时仍要等待连接取消，不能让 heartbeat worker 提前退出并关闭连接。
		<-token.Done()
		return nil
	}
	if retry <= 0 {
		retry = 1
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	failures := 0
	for {
		select {
		case <-token.Done():
			return nil
		case <-ticker.C:
			if liveness.outstanding() {
				failures++
				logClient(logger, logging.ERROR, id, "websocket heartbeat received no pong")
			} else {
				failures = 0
			}
			if failures >= retry {
				return errHeartbeatTimeout
			}
			task := ws.SendAsync(websockets.PingMessage, []byte("heartbeat"), token)
			if task == nil {
				failures++
				logClient(logger, logging.ERROR, id, "websocket heartbeat send returned a nil task")
				if failures >= retry {
					return errors.New("websocket heartbeat send returned a nil task")
				}
				continue
			}
			if err := task.Result(); err != nil {
				failures++
				logClient(logger, logging.ERROR, id, "websocket heartbeat send failed: %s", err.Error())
				if failures >= retry {
					return err
				}
				continue
			}
			liveness.pingSent()
		}
	}
}

func runHubWorker(name string, connectionID string, logger logging.ILogger, worker func() error) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("websocket hub %s panic: %v", name, recovered)
			logClient(logger, logging.ERROR, connectionID, "%s", err.Error())
		}
	}()
	return worker()
}

func awaitHubCallback(name string, connectionID string, logger logging.ILogger, callback func() threading.Task) error {
	task, err := invokeTask(callback)
	if err != nil {
		err = fmt.Errorf("websocket hub %s panicked: %w", name, err)
		logClient(logger, logging.ERROR, connectionID, "%s", err.Error())
		return err
	}
	return awaitHubTask(name, task, connectionID, logger)
}

func invokeTask(callback func() threading.Task) (task threading.Task, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			task = nil
			err = fmt.Errorf("%v", recovered)
		}
	}()
	return callback(), nil
}

func awaitHubTask(name string, task threading.Task, connectionID string, logger logging.ILogger) error {
	if task == nil {
		return nil
	}
	err := awaitTaskWithTimeout(task, hubCallbackTimeout)
	if errors.Is(err, errTaskTimeout) {
		err = fmt.Errorf("websocket hub %s timed out", name)
		logClient(logger, logging.ERROR, connectionID, "%s", err.Error())
	} else if err != nil {
		logClient(logger, logging.ERROR, connectionID, "websocket hub %s failed: %s", name, err.Error())
	}
	return err
}

func awaitTaskWithTimeout(task threading.Task, timeout time.Duration) error {
	if task == nil {
		return nil
	}
	milliseconds := -1
	if timeout > 0 {
		milliseconds = int(timeout / time.Millisecond)
		if milliseconds == 0 {
			milliseconds = 1
		}
	}
	<-task.AsyncWaitHandle().WaitOne(milliseconds)
	if !task.IsCompleted() && !task.IsCanceled() {
		return errTaskTimeout
	}
	return taskFailure(task)
}

func taskFailure(task threading.Task) error {
	if task == nil {
		return nil
	}
	if failed, ok := task.(threading.TaskWithError); ok {
		if err := failed.Error(); err != nil {
			return err
		}
	}
	if task.IsCanceled() {
		return errors.New("websocket task was canceled or panicked")
	}
	return nil
}

func logClient(logger logging.ILogger, level logging.LogLevel, connectionID string, format string, args ...any) {
	if logger != nil {
		logger.Log(level, format+" - connection [%s]", append(args, connectionID)...)
	}
}
