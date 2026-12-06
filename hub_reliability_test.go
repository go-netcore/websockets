package websockets

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	abswebsockets "github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/threading"
)

type hubTestReceiveResult struct {
	messageType abswebsockets.WebSocketMessageType
	data        []byte
	err         error
}

func (t *hubTestReceiveResult) Count() int64                                    { return int64(len(t.data)) }
func (t *hubTestReceiveResult) MessageType() abswebsockets.WebSocketMessageType { return t.messageType }
func (t *hubTestReceiveResult) Error() error                                    { return t.err }

type hubTestCloseError struct{}

func (hubTestCloseError) Code() abswebsockets.WebSocketCloseStatus { return abswebsockets.Normal }
func (hubTestCloseError) Error() string                            { return "closed" }

type orderedReceiveSocket struct {
	mu       sync.Mutex
	results  []abswebsockets.IReceiveResult
	receives int
}

func (t *orderedReceiveSocket) SendAsync(abswebsockets.WebSocketMessageType, []byte, *threading.CancellationToken) threading.TaskAny[error] {
	return threading.FromResult[error](nil)
}

func (t *orderedReceiveSocket) ReceiveAsync(buffer *bytes.Buffer, _ *threading.CancellationToken) threading.TaskAny[abswebsockets.IReceiveResult] {
	t.mu.Lock()
	index := t.receives
	t.receives++
	t.mu.Unlock()
	if index >= len(t.results) {
		return threading.FromResult[abswebsockets.IReceiveResult](&hubTestReceiveResult{err: hubTestCloseError{}})
	}
	result := t.results[index]
	if concrete, ok := result.(*hubTestReceiveResult); ok {
		buffer.Write(concrete.data)
	}
	return threading.FromResult(result)
}

func (t *orderedReceiveSocket) CloseAsync(abswebsockets.WebSocketCloseStatus, string, *threading.CancellationToken) threading.Task {
	return threading.CompletedTask()
}
func (t *orderedReceiveSocket) State() abswebsockets.WebSocketState { return abswebsockets.Open }
func (t *orderedReceiveSocket) Options() abswebsockets.Options {
	options := core.New[abswebsockets.Options]()
	return options
}
func (t *orderedReceiveSocket) receiveCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.receives
}

type receiveOrderHub struct {
	context core.Property[IHubConnectionContext]
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func newReceiveOrderHub() *receiveOrderHub {
	hub := &receiveOrderHub{started: make(chan struct{}), release: make(chan struct{})}
	hub.context = core.PropertyFactory(func() IHubConnectionContext { return nil }, func(IHubConnectionContext) {})
	return hub
}

func (t *receiveOrderHub) OnConnectedAsync() threading.Task { return threading.CompletedTask() }
func (t *receiveOrderHub) OnDisconnectedAsync(error) threading.Task {
	return threading.CompletedTask()
}
func (t *receiveOrderHub) OnReceiveAsync(abswebsockets.WebSocketMessageType, []byte, error) threading.Task {
	return threading.RunTask(func(...any) {
		t.once.Do(func() { close(t.started) })
		<-t.release
	}, nil)
}
func (t *receiveOrderHub) Clients() IHubClients { return nil }
func (t *receiveOrderHub) Groups() IHubGroup    { return nil }
func (t *receiveOrderHub) Context() core.Property[IHubConnectionContext] {
	return t.context
}

func TestHubListenerWaitsForOnReceiveBeforeNextFrame(t *testing.T) {
	socket := &orderedReceiveSocket{results: []abswebsockets.IReceiveResult{
		&hubTestReceiveResult{messageType: abswebsockets.TextMessage, data: []byte("first")},
	}}
	hub := newReceiveOrderHub()
	done := make(chan error, 1)
	go func() {
		done <- listener("test", socket, hub, nil, nil, &hubLiveness{})
	}()
	select {
	case <-hub.started:
	case <-time.After(time.Second):
		t.Fatal("OnReceiveAsync did not start")
	}
	if got := socket.receiveCount(); got != 1 {
		t.Fatalf("receive count before callback completion = %d, want 1", got)
	}
	close(hub.release)
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("listener returned nil after close frame")
		}
	case <-time.After(time.Second):
		t.Fatal("listener did not stop")
	}
}

type heartbeatSocket struct {
	options abswebsockets.Options
	sent    atomic.Int64
}

func (t *heartbeatSocket) SendAsync(abswebsockets.WebSocketMessageType, []byte, *threading.CancellationToken) threading.TaskAny[error] {
	t.sent.Add(1)
	return threading.FromResult[error](nil)
}
func (t *heartbeatSocket) ReceiveAsync(*bytes.Buffer, *threading.CancellationToken) threading.TaskAny[abswebsockets.IReceiveResult] {
	return threading.FromResult[abswebsockets.IReceiveResult](&hubTestReceiveResult{err: hubTestCloseError{}})
}
func (t *heartbeatSocket) CloseAsync(abswebsockets.WebSocketCloseStatus, string, *threading.CancellationToken) threading.Task {
	return threading.CompletedTask()
}
func (t *heartbeatSocket) State() abswebsockets.WebSocketState { return abswebsockets.Open }
func (t *heartbeatSocket) Options() abswebsockets.Options      { return t.options.Clone() }

func TestHeartbeatRequiresPong(t *testing.T) {
	options := core.New[*abswebsockets.Options]()
	options.KeepAliveInterval().Set(15 * time.Millisecond)
	options.Retry().Set(2)
	socket := &heartbeatSocket{options: options.Clone()}
	source := threading.NewCancellationTokenSource()
	defer source.Dispose()
	done := make(chan error, 1)
	go func() {
		done <- heartbeat("test", socket, nil, source.Token(), &hubLiveness{})
	}()
	select {
	case err := <-done:
		if !errors.Is(err, errHeartbeatTimeout) {
			t.Fatalf("heartbeat error = %v, want %v", err, errHeartbeatTimeout)
		}
	case <-time.After(time.Second):
		t.Fatal("heartbeat did not detect missing pong")
	}
	if socket.sent.Load() == 0 {
		t.Fatal("heartbeat did not send any ping")
	}
}

func TestHeartbeatDisabledWaitsForCancellation(t *testing.T) {
	options := &abswebsockets.Options{}
	options.KeepAliveInterval().Set(0)
	socket := &heartbeatSocket{options: options.Clone()}
	source := threading.NewCancellationTokenSource()
	defer source.Dispose()
	done := make(chan error, 1)
	go func() {
		done <- heartbeat("test", socket, nil, source.Token(), &hubLiveness{})
	}()

	select {
	case err := <-done:
		t.Fatalf("disabled heartbeat exited early: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	source.Cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("disabled heartbeat returned %v after cancellation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("disabled heartbeat did not stop after cancellation")
	}
	if socket.sent.Load() != 0 {
		t.Fatalf("disabled heartbeat sent %d pings", socket.sent.Load())
	}
}

type delayedSendSocket struct {
	release chan struct{}
}

func (t *delayedSendSocket) SendAsync(abswebsockets.WebSocketMessageType, []byte, *threading.CancellationToken) threading.TaskAny[error] {
	return threading.RunTaskAny[error](func(...any) error {
		<-t.release
		return nil
	}, nil)
}
func (t *delayedSendSocket) ReceiveAsync(*bytes.Buffer, *threading.CancellationToken) threading.TaskAny[abswebsockets.IReceiveResult] {
	return threading.FromResult[abswebsockets.IReceiveResult](&hubTestReceiveResult{err: hubTestCloseError{}})
}
func (t *delayedSendSocket) CloseAsync(abswebsockets.WebSocketCloseStatus, string, *threading.CancellationToken) threading.Task {
	return threading.CompletedTask()
}
func (t *delayedSendSocket) State() abswebsockets.WebSocketState { return abswebsockets.Open }
func (t *delayedSendSocket) Options() abswebsockets.Options {
	options := core.New[abswebsockets.Options]()
	return options
}

func TestClientProxyWaitsForFanoutCompletion(t *testing.T) {
	socket := &delayedSendSocket{release: make(chan struct{})}
	proxy := &clientProxy{_websockets: map[string]abswebsockets.IWebSocket{"c1": socket}}
	task := proxy.SendStringAsync("hello", nil, nil)
	time.Sleep(20 * time.Millisecond)
	if task.IsCompleted() {
		t.Fatal("fanout task completed before the socket send")
	}
	close(socket.release)
	task.Wait()
	if err := taskFailure(task); err != nil {
		t.Fatalf("fanout failed: %v", err)
	}
}

type recordingSendSocket struct {
	mu       sync.Mutex
	messages []string
}

func (t *recordingSendSocket) SendAsync(_ abswebsockets.WebSocketMessageType, payload []byte, _ *threading.CancellationToken) threading.TaskAny[error] {
	t.mu.Lock()
	t.messages = append(t.messages, string(payload))
	t.mu.Unlock()
	return threading.FromResult[error](nil)
}
func (t *recordingSendSocket) ReceiveAsync(*bytes.Buffer, *threading.CancellationToken) threading.TaskAny[abswebsockets.IReceiveResult] {
	return threading.FromResult[abswebsockets.IReceiveResult](&hubTestReceiveResult{err: hubTestCloseError{}})
}
func (t *recordingSendSocket) CloseAsync(abswebsockets.WebSocketCloseStatus, string, *threading.CancellationToken) threading.Task {
	return threading.CompletedTask()
}
func (t *recordingSendSocket) State() abswebsockets.WebSocketState { return abswebsockets.Open }
func (t *recordingSendSocket) Options() abswebsockets.Options {
	options := core.New[abswebsockets.Options]()
	return options
}

func TestClientProxyPreservesPerConnectionSendOrder(t *testing.T) {
	socket := &recordingSendSocket{}
	proxy := &clientProxy{_websockets: map[string]abswebsockets.IWebSocket{"c1": socket}}
	first := proxy.SendStringAsync("first", nil, nil)
	second := proxy.SendStringAsync("second", nil, nil)
	first.Wait()
	second.Wait()
	for _, task := range []threading.Task{first, second} {
		if err := taskFailure(task); err != nil {
			t.Fatalf("send failed: %v", err)
		}
	}
	socket.mu.Lock()
	defer socket.mu.Unlock()
	if len(socket.messages) != 2 || socket.messages[0] != "first" || socket.messages[1] != "second" {
		t.Fatalf("messages = %v", socket.messages)
	}
}

type concurrencySendSocket struct {
	current *atomic.Int64
	maximum *atomic.Int64
}

func (t *concurrencySendSocket) SendAsync(abswebsockets.WebSocketMessageType, []byte, *threading.CancellationToken) threading.TaskAny[error] {
	current := t.current.Add(1)
	for {
		maximum := t.maximum.Load()
		if current <= maximum || t.maximum.CompareAndSwap(maximum, current) {
			break
		}
	}
	time.Sleep(2 * time.Millisecond)
	t.current.Add(-1)
	return threading.FromResult[error](nil)
}
func (t *concurrencySendSocket) ReceiveAsync(*bytes.Buffer, *threading.CancellationToken) threading.TaskAny[abswebsockets.IReceiveResult] {
	return threading.FromResult[abswebsockets.IReceiveResult](&hubTestReceiveResult{err: hubTestCloseError{}})
}
func (t *concurrencySendSocket) CloseAsync(abswebsockets.WebSocketCloseStatus, string, *threading.CancellationToken) threading.Task {
	return threading.CompletedTask()
}
func (t *concurrencySendSocket) State() abswebsockets.WebSocketState { return abswebsockets.Open }
func (t *concurrencySendSocket) Options() abswebsockets.Options {
	options := core.New[abswebsockets.Options]()
	return options
}

func TestClientProxyBoundsFanoutConcurrency(t *testing.T) {
	var current, maximum atomic.Int64
	sockets := make(map[string]abswebsockets.IWebSocket)
	for index := 0; index < 128; index++ {
		sockets[fmt.Sprintf("c%d", index)] = &concurrencySendSocket{current: &current, maximum: &maximum}
	}
	task := (&clientProxy{_websockets: sockets}).SendStringAsync("hello", nil, nil)
	task.Wait()
	if err := taskFailure(task); err != nil {
		t.Fatalf("fanout failed: %v", err)
	}
	if got := maximum.Load(); got < 2 || got > clientProxyFanoutLimit {
		t.Fatalf("fanout concurrency = %d, want 2..%d", got, clientProxyFanoutLimit)
	}
}

type blockingSendSocket struct {
	release chan struct{}
	entered atomic.Int64
}

func (t *blockingSendSocket) SendAsync(abswebsockets.WebSocketMessageType, []byte, *threading.CancellationToken) threading.TaskAny[error] {
	t.entered.Add(1)
	<-t.release
	return threading.FromResult[error](nil)
}
func (t *blockingSendSocket) ReceiveAsync(*bytes.Buffer, *threading.CancellationToken) threading.TaskAny[abswebsockets.IReceiveResult] {
	return threading.FromResult[abswebsockets.IReceiveResult](&hubTestReceiveResult{err: hubTestCloseError{}})
}
func (t *blockingSendSocket) CloseAsync(abswebsockets.WebSocketCloseStatus, string, *threading.CancellationToken) threading.Task {
	return threading.CompletedTask()
}
func (t *blockingSendSocket) State() abswebsockets.WebSocketState { return abswebsockets.Open }
func (t *blockingSendSocket) Options() abswebsockets.Options {
	options := abswebsockets.Options{}
	return options
}

func TestClientProxyFanoutUsesBoundedWorkerPool(t *testing.T) {
	const connections = 512
	socket := &blockingSendSocket{release: make(chan struct{})}
	sockets := make(map[string]abswebsockets.IWebSocket, connections)
	for index := 0; index < connections; index++ {
		sockets[fmt.Sprintf("c%d", index)] = socket
	}
	baseline := runtime.NumGoroutine()
	task := (&clientProxy{_websockets: sockets}).SendStringAsync("hello", nil, nil)
	deadline := time.Now().Add(time.Second)
	for socket.entered.Load() < clientProxyFanoutLimit && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := socket.entered.Load(); got != clientProxyFanoutLimit {
		close(socket.release)
		task.Wait()
		t.Fatalf("entered sends = %d, want %d", got, clientProxyFanoutLimit)
	}
	if delta := runtime.NumGoroutine() - baseline; delta > clientProxyFanoutLimit*2+2 {
		t.Fatalf("fanout grew goroutines by %d, want at most %d", delta, clientProxyFanoutLimit*2+2)
	}
	close(socket.release)
	task.Wait()
	if err := taskFailure(task); err != nil {
		t.Fatalf("fanout failed: %v", err)
	}
}

type panicSendSocket struct{}

func (*panicSendSocket) SendAsync(abswebsockets.WebSocketMessageType, []byte, *threading.CancellationToken) threading.TaskAny[error] {
	panic("send panic")
}
func (*panicSendSocket) ReceiveAsync(*bytes.Buffer, *threading.CancellationToken) threading.TaskAny[abswebsockets.IReceiveResult] {
	return threading.FromResult[abswebsockets.IReceiveResult](&hubTestReceiveResult{err: hubTestCloseError{}})
}
func (*panicSendSocket) CloseAsync(abswebsockets.WebSocketCloseStatus, string, *threading.CancellationToken) threading.Task {
	return threading.CompletedTask()
}
func (*panicSendSocket) State() abswebsockets.WebSocketState { return abswebsockets.Open }
func (*panicSendSocket) Options() abswebsockets.Options {
	return abswebsockets.Options{}
}

func TestClientProxyRecoversSendPanic(t *testing.T) {
	reported := make(chan error, 1)
	task := (&clientProxy{_websockets: map[string]abswebsockets.IWebSocket{"c1": &panicSendSocket{}}}).SendStringAsync("hello", func(_ string, err error) {
		reported <- err
	}, nil)
	task.Wait()
	if err := taskFailure(task); err == nil {
		t.Fatal("panic send completed successfully")
	}
	select {
	case err := <-reported:
		if err == nil {
			t.Fatal("panic send reported a nil error")
		}
	case <-time.After(time.Second):
		t.Fatal("panic send was not reported")
	}
}
