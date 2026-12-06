package internal

import (
	"encoding/base64"
	"testing"

	"github.com/go-netcore/core"

	"github.com/go-netcore/abs/http/header"
	"github.com/go-netcore/abs/http/methods"
	"github.com/go-netcore/abs/http/status"
	"github.com/go-netcore/core/collection"
	"github.com/go-netcore/core/collection/generic"
)

func TestWebSocketHandshakeVerify(t *testing.T) {
	options := core.New[*Options]()
	handshake := &WebSocketHandshake{_options: options}

	tests := []struct {
		name   string
		method methods.HttpMethod
		mutate func(*header.DefaultHeader)
		code   int
	}{
		{name: "valid", method: methods.Get(), mutate: func(*header.DefaultHeader) {}, code: status.OK},
		{name: "missing connection upgrade", method: methods.Get(), mutate: func(h *header.DefaultHeader) { h.Del(header.Connection) }, code: status.BadRequest},
		{name: "post", method: methods.Post(), mutate: func(*header.DefaultHeader) {}, code: status.MethodNotAllowed},
		{name: "version", method: methods.Get(), mutate: func(h *header.DefaultHeader) { h.Set(header.SecWebSocketVersion, "12") }, code: status.BadRequest},
		{name: "bad key", method: methods.Get(), mutate: func(h *header.DefaultHeader) { h.Set(header.SecWebSocketKey, "bad") }, code: status.BadRequest},
		{name: "unknown extension is ignored", method: methods.Get(), mutate: func(h *header.DefaultHeader) {
			h.Set(header.SecWebSocketExtensions, "x-custom")
		}, code: status.OK},
		{name: "browser deflate parameters", method: methods.Get(), mutate: func(h *header.DefaultHeader) {
			h.Set(header.SecWebSocketExtensions, "permessage-deflate; client_max_window_bits")
		}, code: status.OK},
		{name: "malformed extension", method: methods.Get(), mutate: func(h *header.DefaultHeader) {
			h.Set(header.SecWebSocketExtensions, "permessage-deflate; =15")
		}, code: status.BadRequest},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			h := validHandshakeHeader()
			test.mutate(h)
			code, err := handshake.verify(test.method, h)
			if code != test.code {
				t.Fatalf("status = %d, want %d (err=%v)", code, test.code, err)
			}
			if test.code == status.OK && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestWebSocketHandshakeOriginPolicy(t *testing.T) {
	options := core.New[*Options]()
	options.AllowedOrigins = collection.List[generic.StringValue]{generic.StringValue("example.com")}
	handshake := &WebSocketHandshake{_options: options}

	h := validHandshakeHeader()
	h.Set(header.Origin, "https://example.com")
	if code, err := handshake.verify(methods.Get(), h); code != status.OK || err != nil {
		t.Fatalf("allowed origin = %d, %v", code, err)
	}

	h.Set(header.Origin, "https://evil.example")
	if code, err := handshake.verify(methods.Get(), h); code != status.Forbidden || err == nil {
		t.Fatalf("denied origin = %d, %v", code, err)
	}

	h.Del(header.Origin)
	if code, err := handshake.verify(methods.Get(), h); code != status.OK || err != nil {
		t.Fatalf("empty origin = %d, %v", code, err)
	}
}

func TestWebSocketHandshakeOriginRequiresExplicitPolicy(t *testing.T) {
	options := core.New[*Options]()
	handshake := &WebSocketHandshake{_options: options}

	h := validHandshakeHeader()
	h.Del(header.Origin)
	if code, err := handshake.verify(methods.Get(), h); code != status.OK || err != nil {
		t.Fatalf("native client without origin = %d, %v", code, err)
	}
	h.Set(header.Origin, "https://example.com")
	if code, err := handshake.verify(methods.Get(), h); code != status.Forbidden || err == nil {
		t.Fatalf("empty allowlist = %d, %v", code, err)
	}

	options.AllowAnyOrigin = true
	if code, err := handshake.verify(methods.Get(), h); code != status.OK || err != nil {
		t.Fatalf("explicit any origin = %d, %v", code, err)
	}
}

func TestWebSocketHandshakeOriginComparesSchemeAndPort(t *testing.T) {
	options := core.New[*Options]()
	options.AllowedOrigins = collection.List[generic.StringValue]{generic.StringValue("http://example.com")}
	handshake := &WebSocketHandshake{_options: options}

	h := validHandshakeHeader()
	h.Set(header.Origin, "https://example.com")
	if code, err := handshake.verify(methods.Get(), h); code != status.Forbidden || err == nil {
		t.Fatalf("scheme mismatch = %d, %v", code, err)
	}
	h.Set(header.Origin, "http://example.com:80")
	if code, err := handshake.verify(methods.Get(), h); code != status.OK || err != nil {
		t.Fatalf("default port match = %d, %v", code, err)
	}
	h.Set(header.Origin, "http://example.com:8080")
	if code, err := handshake.verify(methods.Get(), h); code != status.Forbidden || err == nil {
		t.Fatalf("port mismatch = %d, %v", code, err)
	}
}

func TestWebSocketHandshakeNilStreamDoesNotPanic(t *testing.T) {
	handshake := &WebSocketHandshake{}
	if socket := handshake.Invoke(nil, nil); socket != nil {
		t.Fatalf("socket = %v, want nil", socket)
	}
}

func TestWebSocketHandshakeNilContextDoesNotPanic(t *testing.T) {
	handshake := &WebSocketHandshake{}
	if socket := handshake.Invoke(newTestStream(nil), nil); socket != nil {
		t.Fatalf("socket = %v, want nil", socket)
	}
}

func validHandshakeHeader() *header.DefaultHeader {
	h := header.NewDefaultHeader()
	h.Set(header.Connection, "keep-alive, Upgrade")
	h.Set(header.Upgrade, "websocket")
	h.Set(header.SecWebSocketVersion, "13")
	h.Set(header.SecWebSocketKey, base64.StdEncoding.EncodeToString([]byte("0123456789abcdef")))
	return h
}
