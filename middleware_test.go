package websockets

import (
	"sync"
	"testing"

	abshttp "github.com/go-netcore/abs/http"
	abswebsockets "github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/threading"
)

type middlewareTestResponse struct {
	abshttp.IHttpResponse
	status    int
	started   bool
	completed int
}

func (t *middlewareTestResponse) StatusCode() core.Property[int] {
	return core.PropertyFactory(func() int { return t.status }, func(status int) { t.status = status })
}
func (t *middlewareTestResponse) HasStarted() bool { return t.started }
func (t *middlewareTestResponse) CompleteAsync() threading.Task {
	t.completed++
	t.started = true
	return threading.CompletedTask()
}

type middlewareTestContext struct {
	abshttp.IHttpContext
	supervisor abswebsockets.IWebSocketSupervisor
	services   core.IServiceProvider
	aborted    *threading.CancellationToken
	response   *middlewareTestResponse
}

func (t *middlewareTestContext) WebSocket() abswebsockets.IWebSocketSupervisor { return t.supervisor }
func (t *middlewareTestContext) Response() abshttp.IHttpResponse               { return t.response }
func (t *middlewareTestContext) RequestServices() core.Property[core.IServiceProvider] {
	return core.PropertyFactory(func() core.IServiceProvider { return t.services }, func(s core.IServiceProvider) { t.services = s })
}
func (t *middlewareTestContext) RequestAborted() core.Property[*threading.CancellationToken] {
	return core.PropertyFactory(func() *threading.CancellationToken { return t.aborted }, func(token *threading.CancellationToken) { t.aborted = token })
}

type middlewareTestSupervisor struct {
	socket    abswebsockets.IWebSocket
	websocket bool
}

func (t *middlewareTestSupervisor) IsWebSocketRequest() bool { return t.websocket }
func (t *middlewareTestSupervisor) Protocols() []string      { return nil }
func (t *middlewareTestSupervisor) Options() abswebsockets.Options {
	options := core.New[abswebsockets.Options]()
	return options
}
func (t *middlewareTestSupervisor) AcceptWebSocketAsync() threading.TaskAny[abswebsockets.IWebSocket] {
	return threading.FromResult[abswebsockets.IWebSocket](t.socket)
}

type middlewareTestServices struct {
	instance   any
	panicValue any
}

func (t *middlewareTestServices) GetService(core.Type) any         { return t.instance }
func (t *middlewareTestServices) GetRequiredService(core.Type) any { return t.instance }
func (t *middlewareTestServices) CreateScope() core.IServiceScope  { return nil }
func (t *middlewareTestServices) CreateInstance(core.Type, ...any) any {
	if t.panicValue != nil {
		panic(t.panicValue)
	}
	return t.instance
}

type middlewareTestHub struct {
	mu                sync.Mutex
	context           core.Property[IHubConnectionContext]
	connected         int
	disconnected      int
	panicConnected    bool
	panicReceived     bool
	panicDisconnected bool
}

func newMiddlewareTestHub() *middlewareTestHub {
	hub := &middlewareTestHub{}
	hub.context = core.PropertyFactory(func() IHubConnectionContext { return nil }, func(IHubConnectionContext) {})
	return hub
}

func (t *middlewareTestHub) OnConnectedAsync() threading.Task {
	t.mu.Lock()
	t.connected++
	shouldPanic := t.panicConnected
	t.mu.Unlock()
	if shouldPanic {
		panic("connected callback panic")
	}
	return threading.CompletedTask()
}
func (t *middlewareTestHub) OnDisconnectedAsync(error) threading.Task {
	t.mu.Lock()
	t.disconnected++
	shouldPanic := t.panicDisconnected
	t.mu.Unlock()
	if shouldPanic {
		panic("disconnected callback panic")
	}
	return threading.CompletedTask()
}
func (t *middlewareTestHub) OnReceiveAsync(WebSocketMessageType, []byte, error) threading.Task {
	t.mu.Lock()
	shouldPanic := t.panicReceived
	t.mu.Unlock()
	if shouldPanic {
		panic("receive callback panic")
	}
	return threading.CompletedTask()
}
func (t *middlewareTestHub) Clients() IHubClients { return nil }
func (t *middlewareTestHub) Groups() IHubGroup    { return nil }
func (t *middlewareTestHub) Context() core.Property[IHubConnectionContext] {
	return t.context
}

func TestWebSocketHubMiddlewareServeDisconnectsOnce(t *testing.T) {
	hub := newMiddlewareTestHub()
	socket := &stubWebSocket{}
	context := &middlewareTestContext{
		supervisor: &middlewareTestSupervisor{socket: socket, websocket: true},
		services:   &middlewareTestServices{instance: hub},
		response:   &middlewareTestResponse{},
	}
	middleware := &webSocketHubMiddleware{}
	middleware.Ctor_(nil, core.TypeOf[*middlewareTestHub]())
	middleware.InvokeAsync(context, func(abshttp.IHttpContext) threading.Task {
		t.Fatal("next should not be called for websocket requests")
		return threading.CompletedTask()
	}).Wait()

	if hub.connected != 1 || hub.disconnected != 1 {
		t.Fatalf("connected/disconnected = %d/%d, want 1/1", hub.connected, hub.disconnected)
	}
	if socket.closed != 1 {
		t.Fatalf("socket close count = %d, want 1", socket.closed)
	}
}

func TestWebSocketHubMiddlewareCleansUpAfterConnectedPanic(t *testing.T) {
	hub := newMiddlewareTestHub()
	hub.panicConnected = true
	socket := &stubWebSocket{}
	context := &middlewareTestContext{
		supervisor: &middlewareTestSupervisor{socket: socket, websocket: true},
		services:   &middlewareTestServices{instance: hub},
		response:   &middlewareTestResponse{},
	}
	middleware := &webSocketHubMiddleware{}
	middleware.Ctor_(nil, core.TypeOf[*middlewareTestHub]())
	middleware.InvokeAsync(context, func(abshttp.IHttpContext) threading.Task {
		t.Fatal("next should not be called for websocket requests")
		return threading.CompletedTask()
	}).Wait()

	if hub.connected != 1 || hub.disconnected != 1 {
		t.Fatalf("connected/disconnected = %d/%d, want 1/1", hub.connected, hub.disconnected)
	}
	if socket.closed != 1 {
		t.Fatalf("socket close count = %d, want 1", socket.closed)
	}
	if hub.Context().Get() != nil {
		t.Fatal("hub context was not cleared after connected panic")
	}
}

func TestWebSocketHubMiddlewareCleansUpAfterDisconnectedPanic(t *testing.T) {
	hub := newMiddlewareTestHub()
	hub.panicDisconnected = true
	socket := &stubWebSocket{}
	context := &middlewareTestContext{
		supervisor: &middlewareTestSupervisor{socket: socket, websocket: true},
		services:   &middlewareTestServices{instance: hub},
		response:   &middlewareTestResponse{},
	}
	middleware := &webSocketHubMiddleware{}
	middleware.Ctor_(nil, core.TypeOf[*middlewareTestHub]())
	middleware.InvokeAsync(context, func(abshttp.IHttpContext) threading.Task {
		t.Fatal("next should not be called for websocket requests")
		return threading.CompletedTask()
	}).Wait()

	if hub.disconnected != 1 || socket.closed != 1 {
		t.Fatalf("disconnected/closed = %d/%d, want 1/1", hub.disconnected, socket.closed)
	}
	if hub.Context().Get() != nil {
		t.Fatal("hub context was not cleared after disconnected panic")
	}
}

func TestHubListenerRecoversReceiveCallbackPanic(t *testing.T) {
	hub := newMiddlewareTestHub()
	hub.panicReceived = true
	socket := &orderedReceiveSocket{results: []abswebsockets.IReceiveResult{
		&hubTestReceiveResult{messageType: abswebsockets.TextMessage, data: []byte("hello")},
	}}
	err := runHubWorker("listener", "test", nil, func() error {
		return listener("test", socket, hub, nil, nil, &hubLiveness{})
	})
	if err == nil {
		t.Fatal("listener recovered a panic without reporting an error")
	}
}

func TestWebSocketHubMiddlewareFailurePaths(t *testing.T) {
	tests := []struct {
		name     string
		services core.IServiceProvider
	}{
		{name: "missing services", services: nil},
		{name: "missing hub", services: &middlewareTestServices{}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			response := &middlewareTestResponse{}
			context := &middlewareTestContext{
				supervisor: &middlewareTestSupervisor{websocket: true},
				services:   test.services,
				response:   response,
			}
			middleware := &webSocketHubMiddleware{}
			middleware.InvokeAsync(context, func(abshttp.IHttpContext) threading.Task {
				t.Fatal("next should not be called")
				return threading.CompletedTask()
			}).Wait()
			if response.status != 500 || response.completed != 1 {
				t.Fatalf("response = status %d completed %d", response.status, response.completed)
			}
		})
	}
}

func TestWebSocketHubMiddlewareRecoversDependencyPanic(t *testing.T) {
	response := &middlewareTestResponse{}
	context := &middlewareTestContext{
		supervisor: &middlewareTestSupervisor{websocket: true},
		services:   &middlewareTestServices{panicValue: "constructor failed"},
		response:   response,
	}
	middleware := &webSocketHubMiddleware{}
	middleware.Ctor_(nil, core.TypeOf[*middlewareTestHub]())
	middleware.InvokeAsync(context, func(abshttp.IHttpContext) threading.Task {
		t.Fatal("next should not be called")
		return threading.CompletedTask()
	}).Wait()
	if response.status != 500 || response.completed != 1 {
		t.Fatalf("response = status %d completed %d", response.status, response.completed)
	}
}

func TestWebSocketHubMiddlewarePassesThroughNormalRequests(t *testing.T) {
	called := false
	context := &middlewareTestContext{
		supervisor: &middlewareTestSupervisor{websocket: false},
		response:   &middlewareTestResponse{},
	}
	(&webSocketHubMiddleware{}).InvokeAsync(context, func(abshttp.IHttpContext) threading.Task {
		called = true
		return threading.CompletedTask()
	}).Wait()
	if !called {
		t.Fatal("next was not called")
	}
}
