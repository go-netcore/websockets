package websockets

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	abshttp "github.com/go-netcore/abs/http"
	abswebsockets "github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/collection/generic"
	"github.com/go-netcore/core/threading"
	"github.com/go-netcore/websockets/internal"
)

type stubWebSocket struct {
	mu      sync.Mutex
	sent    [][]byte
	closed  int
	sendErr error
}

type stubHubContext struct {
	id     string
	socket abswebsockets.IWebSocket
}

func (t *stubHubContext) ConnectionId() string                { return t.id }
func (t *stubHubContext) HttpContext() abshttp.IHttpContext   { return nil }
func (t *stubHubContext) WebSocket() abswebsockets.IWebSocket { return t.socket }
func (t *stubHubContext) CloseAsync(*threading.CancellationToken) threading.Task {
	return t.socket.CloseAsync(abswebsockets.Normal, "", nil)
}

func (t *stubWebSocket) SendAsync(messageType abswebsockets.WebSocketMessageType, payload []byte, _ *threading.CancellationToken) threading.TaskAny[error] {
	t.mu.Lock()
	t.sent = append(t.sent, append([]byte(nil), payload...))
	t.mu.Unlock()
	return threading.FromResult(t.sendErr)
}

func (t *stubWebSocket) ReceiveAsync(*bytes.Buffer, *threading.CancellationToken) threading.TaskAny[abswebsockets.IReceiveResult] {
	return threading.FromResult[abswebsockets.IReceiveResult](nil)
}

func (t *stubWebSocket) CloseAsync(abswebsockets.WebSocketCloseStatus, string, *threading.CancellationToken) threading.Task {
	t.mu.Lock()
	t.closed++
	t.mu.Unlock()
	return threading.CompletedTask()
}

func (t *stubWebSocket) State() abswebsockets.WebSocketState { return abswebsockets.Open }

func (t *stubWebSocket) Options() abswebsockets.Options {
	options := core.New[abswebsockets.Options]()
	return options
}

func TestHubClientsGroupsUsesInitializedMap(t *testing.T) {
	group := core.New[*internal.HubGroup]()
	clients := core.New[*HubClients](group)
	socket := &stubWebSocket{}
	clients.Clients.TryAdd("c1", core.New[*clientProxy](map[string]abswebsockets.IWebSocket{"c1": socket}))
	group.AddAsync(generic.StringValue("c1"), "g").Wait()

	proxy := clients.Groups([]string{"g", "missing"})
	proxy.SendStringAsync("hello", nil, nil).Wait()
	if len(socket.sent) != 1 || string(socket.sent[0]) != "hello" {
		t.Fatalf("sent = %q", socket.sent)
	}
}

func TestHubClientsAcceptsNilOrCustomGroup(t *testing.T) {
	clients := &HubClients{}
	clients.Ctor_(nil)
	if clients.Groups([]string{"g"}) == nil {
		t.Fatal("Groups returned nil")
	}
}

func TestHubGroupConcurrentAddAndDeduplicate(t *testing.T) {
	group := core.New[*internal.HubGroup]()
	const count = 200
	var wait sync.WaitGroup
	wait.Add(count)
	for i := 0; i < count; i++ {
		go func(id int) {
			defer wait.Done()
			group.AddAsync(generic.StringValue(fmt.Sprintf("c%d", id)), "room").Wait()
		}(i)
	}
	wait.Wait()
	if got := group.Count("room"); got != count {
		t.Fatalf("room count = %d, want %d", got, count)
	}

	wait.Add(count)
	for i := 0; i < count; i++ {
		go func() {
			defer wait.Done()
			group.AddAsync(generic.StringValue("duplicate"), "duplicate").Wait()
		}()
	}
	wait.Wait()
	if got := group.Count("duplicate"); got != 1 {
		t.Fatalf("duplicate count = %d, want 1", got)
	}
}

func TestHubDisconnectedRemovesClientAndGroups(t *testing.T) {
	group := core.New[*internal.HubGroup]()
	clients := core.New[*HubClients](group)
	hub := core.New[*Hub](clients)
	socket := &stubWebSocket{}
	hub.Context().Set(&stubHubContext{id: "c1", socket: socket})
	hub.OnConnectedAsync().Wait()
	group.AddAsync(generic.StringValue("c1"), "room").Wait()

	if _, ok := clients.Client("c1"); !ok {
		t.Fatal("client was not registered")
	}
	hub.OnDisconnectedAsync(nil).Wait()
	if _, ok := clients.Client("c1"); ok {
		t.Fatal("client was not removed")
	}
	if got := group.Count("room"); got != 0 {
		t.Fatalf("group count = %d, want 0", got)
	}
}

func TestClientProxyReportsSendErrors(t *testing.T) {
	socket := &stubWebSocket{sendErr: errors.New("send failed")}
	proxy := core.New[*clientProxy](map[string]abswebsockets.IWebSocket{"c1": socket})
	reported := make(chan error, 1)
	proxy.SendStringAsync("hello", func(connectionID string, err error) {
		if connectionID != "c1" {
			t.Errorf("connection id = %q", connectionID)
		}
		reported <- err
	}, nil)
	select {
	case err := <-reported:
		if err == nil || err.Error() != "send failed" {
			t.Fatalf("reported error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("send error was not reported")
	}
}

func TestHubWithoutContextDoesNotPanic(t *testing.T) {
	hub := &Hub{}
	hub.OnConnectedAsync().Wait()
	hub.OnDisconnectedAsync(nil).Wait()
	if hub.Clients() != nil || hub.Groups() != nil {
		t.Fatal("uninitialized hub returned clients or groups")
	}
}
