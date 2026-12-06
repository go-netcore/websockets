// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/go-netcore/abs/http"
	"github.com/go-netcore/abs/http/header"
	"github.com/go-netcore/abs/http/methods"
	"github.com/go-netcore/abs/http/status"
	"github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/collection"
	"github.com/go-netcore/core/collection/generic"
	"github.com/go-netcore/core/logging"
	"github.com/go-netcore/core/threading"
)

const WebSocketKey = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

type WebSocketHandshake struct {
	_reader  ReadFrameHandler
	_writer  WriteFrameHandler
	_options *websockets.Options
	_logger  logging.ILogger
}

func (t *WebSocketHandshake) Ctor() {}

func (t *WebSocketHandshake) Ctor_(reader ReadFrameHandler, writer WriteFrameHandler, options *websockets.Options, logger logging.ILogger) {
	t._reader = reader
	t._writer = writer
	t._options = options
	t._logger = logger
}

func (t *WebSocketHandshake) Invoke(r IO.Stream, context http.IHttpContext, sub ...string) websockets.IWebSocket {
	if t == nil || context == nil || context.Request() == nil || context.Response() == nil {
		if t != nil {
			t.logError("websocket request context is not available")
		}
		return nil
	}
	if r == nil {
		t.logError("upgrade stream is nil, check websocket request")
		context.Response().StatusCode().Set(status.BadRequest)
		context.Response().CompleteAsync().Wait()
		return nil
	}
	options := optionsSnapshot(t._options)
	//1、验证请求
	code, err := t.verifyWithOptions(context.Request().Method().Get(), context.Request().Headers(), &options)
	if err != nil {
		t.logError("accept websocket request error: %s", err.Error())
		t.reject(context, code)
		return nil
	}
	selectedProtocol, ok := selectSubProtocol(context.Request().Headers(), sub)
	if !ok {
		t.logError("none of the configured websocket subprotocols were offered by the client")
		t.reject(context, status.BadRequest)
		return nil
	}
	//2、分析扩展协议
	extensions, err := parseWebSocketExtensions(context.Request().Headers())
	if err != nil {
		t.logError("websocket extension negotiation failed: %s", err.Error())
		t.reject(context, status.BadRequest)
		return nil
	}
	compression := negotiatePerMessageDeflate(extensions) && options.CompressionLevel().Get() >= 0
	//3、设置响应头
	key := context.Request().Headers().Get(header.SecWebSocketKey)
	h := sha1.New()
	h.Write([]byte(key))
	h.Write([]byte(WebSocketKey))
	context.Response().StatusCode().Set(status.SwitchingProtocols)
	context.Response().Headers().Upgrade().Set([]string{"websocket"})
	context.Response().Headers().Connection().Set([]string{"Upgrade"})
	context.Response().Headers().SecWebSocketAccept().Set([]string{base64.StdEncoding.EncodeToString(h.Sum(nil))})
	if selectedProtocol != "" {
		context.Response().Headers().WebSocketSubProtocols().Set([]string{selectedProtocol})
	}
	if compression {
		context.Response().Headers().SecWebSocketExtensions().Set([]string{"permessage-deflate; server_no_context_takeover; client_no_context_takeover"})
	}
	//4、创建websocket连接实例
	ws := &DefaultWebsocket{}
	ws.Ctor_(r, &options, t._reader, t._writer, compression)
	//5、握手
	r.WriteTimeout().Set(options.HandshakeTimeout().Get())
	if err := waitTask(context.Response().CompleteAsync(), options.HandshakeTimeout().Get(), nil); err != nil {
		t.logError("write websocket handshake response failed: %s", err.Error())
		_ = r.CloseAsync().Result()
		return nil
	}
	r.ReadTimeout().Set(options.IdleTimeout().Get())
	r.WriteTimeout().Set(options.SendMessageTimeout().Get())
	//6、更新连接状态并返回连接实例
	ws._exchanger._state.Store(Open)
	return ws
}

func optionsSnapshot(options *websockets.Options) websockets.Options {
	if options == nil {
		result := websockets.Options{}
		result.Ctor()
		return result
	}
	return options.Clone()
}

func (t *WebSocketHandshake) reject(context http.IHttpContext, code int) {
	context.Response().StatusCode().Set(code)
	context.Response().Headers().Set("Sec-Websocket-Version", "13")
	if err := waitTask(context.Response().CompleteAsync(), 30*time.Second, nil); err != nil {
		t.logError("write websocket rejection response failed: %s", err.Error())
	}
}

func (t *WebSocketHandshake) verify(method methods.HttpMethod, h header.IHeader) (int, error) {
	return t.verifyWithOptions(method, h, t._options)
}

func (t *WebSocketHandshake) verifyWithOptions(method methods.HttpMethod, h header.IHeader, options *websockets.Options) (int, error) {
	const badHandshake = "the client is not using the websocket protocol: "
	if h == nil {
		return status.BadRequest, errors.New(badHandshake + "request headers are nil")
	}
	//检查upgrade标头
	if !containsHeaderToken(h, header.Upgrade, "websocket") {
		return status.BadRequest, errors.New(badHandshake + "'websocket' token not found in 'Upgrade' header")
	}
	if !containsHeaderToken(h, header.Connection, "Upgrade") {
		return status.BadRequest, errors.New(badHandshake + "'Upgrade' token not found in 'Connection' header")
	}
	//检查请求方法
	if !methods.IsGet(method) {
		return status.MethodNotAllowed, errors.New(badHandshake + "request method is not GET")
	}
	//检查版本
	if !containsHeaderToken(h, header.SecWebSocketVersion, "13") {
		return status.BadRequest, errors.New("unsupported version: 13 not found in 'Sec-Websocket-Version' header")
	}
	//检查扩展协议语法。未知扩展可以被忽略；格式错误则说明握手头不可信。
	if _, err := parseWebSocketExtensions(h); err != nil {
		return status.BadRequest, fmt.Errorf("invalid 'Sec-WebSocket-Extensions' header: %w", err)
	}
	//检查accept key
	key := h.Get("Sec-Websocket-Key")
	r := key == ""
	if !r {
		decoded, err := base64.StdEncoding.DecodeString(key)
		r = err != nil || len(decoded) != 16
	}
	if r {
		return status.BadRequest, errors.New("not a websocket handshake: 'Sec-WebSocket-Key' header must be Base64 encoded value of 16-byte in length")
	}
	//检查跨域配置
	if options == nil {
		empty := optionsSnapshot(nil)
		options = &empty
	}
	origin := strings.TrimSpace(h.Get(header.Origin))
	if origin != "" && !options.AllowAnyOrigin && !allowedOrigin(origin, options.AllowedOrigins) {
		return status.Forbidden, errors.New("websocket: request origin not allowed by Options.AllowedOrigins")
	}
	return status.OK, nil
}

func (t *WebSocketHandshake) logError(format string, args ...any) {
	if t != nil && t._logger != nil {
		t._logger.Log(logging.ERROR, format, args...)
	}
}

func containsHeaderToken(h header.IHeader, name string, expected string) bool {
	for _, value := range h.Values(name) {
		for _, token := range strings.Split(value, ",") {
			if strings.EqualFold(strings.TrimSpace(token), expected) {
				return true
			}
		}
	}
	return false
}

func selectSubProtocol(h header.IHeader, serverProtocols []string) (string, bool) {
	if len(serverProtocols) == 0 {
		return "", true
	}
	offered := make(map[string]struct{})
	for _, value := range h.Values(header.SecWebSocketProtocol) {
		for _, token := range strings.Split(value, ",") {
			token = strings.TrimSpace(token)
			if token != "" {
				offered[token] = struct{}{}
			}
		}
	}
	for _, protocol := range serverProtocols {
		protocol = strings.TrimSpace(protocol)
		if protocol == "" {
			continue
		}
		if _, ok := offered[protocol]; ok {
			return protocol, true
		}
	}
	return "", false
}

type webSocketExtension struct {
	name   string
	params map[string]string
}

func parseWebSocketExtensions(h header.IHeader) ([]webSocketExtension, error) {
	if h == nil {
		return nil, nil
	}
	result := make([]webSocketExtension, 0)
	for _, value := range h.Values(header.SecWebSocketExtensions) {
		parts, err := splitHeaderValue(value, ',')
		if err != nil {
			return nil, err
		}
		for _, part := range parts {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			segments, err := splitHeaderValue(part, ';')
			if err != nil {
				return nil, err
			}
			name := strings.TrimSpace(segments[0])
			if !isHTTPToken(name) {
				return nil, fmt.Errorf("invalid extension name %q", name)
			}
			extension := webSocketExtension{name: name, params: make(map[string]string)}
			for _, segment := range segments[1:] {
				segment = strings.TrimSpace(segment)
				if segment == "" {
					return nil, fmt.Errorf("empty parameter for extension %q", name)
				}
				key, rawValue, hasValue := strings.Cut(segment, "=")
				key = strings.TrimSpace(key)
				if !isHTTPToken(key) {
					return nil, fmt.Errorf("invalid parameter name %q", key)
				}
				lowerKey := strings.ToLower(key)
				if _, exists := extension.params[lowerKey]; exists {
					return nil, fmt.Errorf("duplicate parameter %q", key)
				}
				if hasValue {
					rawValue = strings.TrimSpace(rawValue)
					if len(rawValue) >= 2 && rawValue[0] == '"' && rawValue[len(rawValue)-1] == '"' {
						unquoted, err := strconv.Unquote(rawValue)
						if err != nil {
							return nil, fmt.Errorf("invalid quoted parameter %q", key)
						}
						rawValue = unquoted
					}
					if strings.ContainsAny(rawValue, "\r\n") {
						return nil, fmt.Errorf("invalid parameter value for %q", key)
					}
				}
				extension.params[lowerKey] = rawValue
			}
			result = append(result, extension)
		}
	}
	return result, nil
}

func splitHeaderValue(value string, separator rune) ([]string, error) {
	var result []string
	start := 0
	quoted := false
	escaped := false
	for index, current := range value {
		switch {
		case escaped:
			escaped = false
		case current == '\\' && quoted:
			escaped = true
		case current == '"':
			quoted = !quoted
		case current == separator && !quoted:
			result = append(result, value[start:index])
			start = index + 1
		}
	}
	if quoted || escaped {
		return nil, errors.New("unterminated quoted string")
	}
	result = append(result, value[start:])
	return result, nil
}

func isHTTPToken(value string) bool {
	if value == "" {
		return false
	}
	for _, character := range value {
		if character <= 0x20 || character >= 0x7f || strings.ContainsRune("()<>@,;:\\\"/[]?={}", character) {
			return false
		}
	}
	return true
}

func negotiatePerMessageDeflate(extensions []webSocketExtension) bool {
	for _, extension := range extensions {
		if !strings.EqualFold(extension.name, "permessage-deflate") {
			continue
		}
		supported := true
		for key, value := range extension.params {
			switch key {
			case "client_no_context_takeover", "server_no_context_takeover":
				supported = value == ""
			case "client_max_window_bits":
				supported = value == "" || validWindowBits(value)
			case "server_max_window_bits":
				// Go 的 flate.Writer 固定使用 32K 窗口，无法接受客户端缩窗约束。
				supported = false
			default:
				supported = false
			}
			if !supported {
				break
			}
		}
		if supported {
			return true
		}
	}
	return false
}

func validWindowBits(value string) bool {
	bits, err := strconv.Atoi(value)
	return err == nil && bits >= 8 && bits <= 15
}

func allowedOrigin(origin string, allowed collection.List[generic.StringValue]) bool {
	if origin == "" || strings.EqualFold(origin, "null") {
		return false
	}
	originScheme, originHost, ok := parseOrigin(origin)
	if !ok {
		return false
	}
	for _, value := range allowed {
		allowedText := strings.TrimSpace(value.ToString())
		if allowedText == "" || allowedText == "*" {
			continue
		}
		allowedScheme, allowedHost, ok := parseOrigin(allowedText)
		if !ok {
			continue
		}
		if allowedScheme != "" && !strings.EqualFold(allowedScheme, originScheme) {
			continue
		}
		if strings.EqualFold(allowedHost, originHost) {
			return true
		}
	}
	return false
}

func parseOrigin(value string) (scheme string, host string, ok bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", "", false
	}
	if strings.Contains(value, "://") {
		parsed, err := url.Parse(value)
		if err != nil || parsed.Scheme == "" || parsed.Host == "" {
			return "", "", false
		}
		scheme = strings.ToLower(parsed.Scheme)
		host = canonicalHost(scheme, parsed.Host)
		return scheme, host, host != ""
	}
	if strings.ContainsAny(value, "/?#") {
		return "", "", false
	}
	host = canonicalHost("", value)
	return "", host, host != ""
}

func canonicalHost(scheme, value string) string {
	value = strings.TrimSpace(strings.TrimSuffix(value, "/"))
	host, port, err := net.SplitHostPort(value)
	if err == nil {
		host = strings.TrimSuffix(strings.ToLower(host), ".")
		if (scheme == "http" || scheme == "ws") && port == "80" {
			return host
		}
		if (scheme == "https" || scheme == "wss") && port == "443" {
			return host
		}
		return net.JoinHostPort(host, port)
	}
	return strings.TrimSuffix(strings.ToLower(value), ".")
}

func waitTask(task threading.Task, timeout time.Duration, onTimeout func()) error {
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
		if onTimeout != nil {
			onTimeout()
		}
		return errors.New("websocket task timed out")
	}
	if failed, ok := task.(threading.TaskWithError); ok {
		if err := failed.Error(); err != nil {
			return err
		}
	}
	if task.IsCanceled() {
		return errors.New("websocket task was canceled")
	}
	return nil
}
