package internal

import (
	"bytes"
	"errors"
	"testing"

	abshttp "github.com/go-netcore/abs/http"
	"github.com/go-netcore/abs/http/header"
	"github.com/go-netcore/abs/http/methods"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/threading"
)

type handshakeTestRequest struct {
	abshttp.IHttpRequest
	method  methods.HttpMethod
	headers *header.DefaultHeader
}

func (t *handshakeTestRequest) Method() core.Property[methods.HttpMethod] {
	return core.PropertyFactory(func() methods.HttpMethod { return t.method }, func(method methods.HttpMethod) { t.method = method })
}
func (t *handshakeTestRequest) Headers() header.IHeader { return t.headers }

type handshakeTestResponse struct {
	abshttp.IHttpResponse
	status      int
	headers     *header.DefaultHeader
	completed   int
	completeErr error
}

func (t *handshakeTestResponse) StatusCode() core.Property[int] {
	return core.PropertyFactory(func() int { return t.status }, func(status int) { t.status = status })
}
func (t *handshakeTestResponse) Headers() header.IHeader { return t.headers }
func (t *handshakeTestResponse) CompleteAsync() threading.Task {
	t.completed++
	if t.completeErr != nil {
		return threading.FromError(t.completeErr)
	}
	return threading.CompletedTask()
}

type handshakeTestContext struct {
	abshttp.IHttpContext
	request  *handshakeTestRequest
	response *handshakeTestResponse
}

func (t *handshakeTestContext) Request() abshttp.IHttpRequest   { return t.request }
func (t *handshakeTestContext) Response() abshttp.IHttpResponse { return t.response }

func TestWebSocketHandshakeInvokeCreatesOpenSocket(t *testing.T) {
	key := "dGhlIHNhbXBsZSBub25jZQ=="
	headers := header.NewDefaultHeader()
	headers.Set(header.Connection, "keep-alive, Upgrade")
	headers.Set(header.Upgrade, "websocket")
	headers.Set(header.SecWebSocketVersion, "13")
	headers.Set(header.SecWebSocketKey, key)
	response := &handshakeTestResponse{headers: header.NewDefaultHeader()}
	context := &handshakeTestContext{
		request:  &handshakeTestRequest{method: methods.Get(), headers: headers},
		response: response,
	}
	options := core.New[*Options]()
	options.MaxReadBufferSize().Set(1024)
	options.MaxWriteBufferSize().Set(1024)
	handshake := &WebSocketHandshake{
		_reader:  newFrameReader(1024),
		_writer:  newFrameWriter(),
		_options: options,
	}
	stream := newTestStream(clientFrame(true, false, TextMessage, []byte("hello")))
	socket := handshake.Invoke(stream, context)
	if socket == nil {
		t.Fatal("handshake returned nil socket")
	}
	if response.status != 101 || response.completed != 1 {
		t.Fatalf("response = status %d completed %d", response.status, response.completed)
	}
	if got := response.headers.Get(header.SecWebSocketAccept); got != "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=" {
		t.Fatalf("accept = %q", got)
	}
	if socket.State() != WebSocketState(Open) {
		t.Fatalf("state = %d, want Open", socket.State())
	}

	if err := socket.SendAsync(TextMessage, []byte("ok"), nil).Result(); err != nil {
		t.Fatalf("send: %v", err)
	}
	frames := parseServerFrames(t, stream.Bytes())
	if len(frames) != 1 || string(frames[0].payload) != "ok" {
		t.Fatalf("written frames = %+v", frames)
	}

	buffer := &bytes.Buffer{}
	result := socket.ReceiveAsync(buffer, nil).Result()
	if result.Error() != nil || buffer.String() != "hello" {
		t.Fatalf("receive = %q, %v", buffer.String(), result.Error())
	}
	if options := socket.Options(); options.MaxReadBufferSize().Get() != 1024 {
		t.Fatalf("options snapshot = %d", options.MaxReadBufferSize().Get())
	}
}

func TestWebSocketHandshakeNegotiatesBrowserCompressionAndProtocol(t *testing.T) {
	headers := validHandshakeHeader()
	headers.Set(header.SecWebSocketExtensions, "permessage-deflate; client_max_window_bits")
	headers.Set(header.SecWebSocketProtocol, "superchat, chat")
	response := &handshakeTestResponse{headers: header.NewDefaultHeader()}
	context := &handshakeTestContext{
		request:  &handshakeTestRequest{method: methods.Get(), headers: headers},
		response: response,
	}
	options := core.New[*Options]()
	handshake := &WebSocketHandshake{_options: options}
	socket := handshake.Invoke(newTestStream(nil), context, "chat", "superchat")
	if socket == nil {
		t.Fatal("browser handshake returned no socket")
	}
	if response.status != 101 {
		t.Fatalf("status = %d, want 101", response.status)
	}
	if got := response.headers.Get(header.SecWebSocketProtocol); got != "chat" {
		t.Fatalf("subprotocol = %q, want chat", got)
	}
	if got := response.headers.Get(header.SecWebSocketExtensions); got == "" {
		t.Fatal("permessage-deflate was not negotiated")
	}
}

func TestWebSocketHandshakeSubProtocolIsCaseSensitive(t *testing.T) {
	headers := validHandshakeHeader()
	headers.Set(header.SecWebSocketProtocol, "chat")
	response := &handshakeTestResponse{headers: header.NewDefaultHeader()}
	context := &handshakeTestContext{
		request:  &handshakeTestRequest{method: methods.Get(), headers: headers},
		response: response,
	}
	options := core.New[*Options]()
	handshake := &WebSocketHandshake{_options: options}
	if socket := handshake.Invoke(newTestStream(nil), context, "Chat"); socket != nil {
		t.Fatal("case-insensitive subprotocol match returned a socket")
	}
	if response.status != 400 {
		t.Fatalf("status = %d, want 400", response.status)
	}
}

func TestWebSocketHandshakeClosesStreamWhen101WriteFails(t *testing.T) {
	headers := validHandshakeHeader()
	response := &handshakeTestResponse{headers: header.NewDefaultHeader(), completeErr: errors.New("write failed")}
	context := &handshakeTestContext{
		request:  &handshakeTestRequest{method: methods.Get(), headers: headers},
		response: response,
	}
	options := core.New[*Options]()
	handshake := &WebSocketHandshake{_options: options}
	stream := newTestStream(nil)
	if socket := handshake.Invoke(stream, context); socket != nil {
		t.Fatal("101 write failure returned a socket")
	}
	if !stream.closed {
		t.Fatal("101 write failure did not close the upgraded stream")
	}
}

func TestWebSocketHandshakeInvokeFailureWritesResponse(t *testing.T) {
	headers := validHandshakeHeader()
	headers.Set(header.SecWebSocketKey, "bad")
	response := &handshakeTestResponse{headers: header.NewDefaultHeader()}
	context := &handshakeTestContext{
		request:  &handshakeTestRequest{method: methods.Get(), headers: headers},
		response: response,
	}
	options := core.New[*Options]()
	handshake := &WebSocketHandshake{_options: options}
	if socket := handshake.Invoke(newTestStream(nil), context); socket != nil {
		t.Fatal("invalid handshake returned a socket")
	}
	if response.status != 400 || response.completed != 1 {
		t.Fatalf("response = status %d completed %d", response.status, response.completed)
	}
}
