package websockets

import (
	"bytes"
	"time"
)
import (
	"github.com/go-netcore/abs/http"
	"github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core/collection"
	"github.com/go-netcore/core/collection/generic"
	"github.com/go-netcore/core/threading"
)

type ExampleHub struct {
	Hub
}

func (t *ExampleHub) OnReceiveAsync(messageType WebSocketMessageType, message []byte, err error) threading.Task {
	return nil
}

var app http.IApplicationBuilder

func ExampleUseWebSockets() {
	// 'app' is the instance of http.IApplicationBuilder

	// configure options for websocket
	UseWebSockets(func(options *Options) {
		options.KeepAliveInterval().Set(time.Second * 10)
		options.Retry().Set(5)
		options.AllowedOrigins.Add("localhost:8080")
		options.AllowedOrigins = collection.List[generic.StringValue]{}
		options.CompressionLevel().Set(1)
		options.AutoWriteContinuation().Set(true)
	}, app)

	// accept websocket protocol
	app.UseAsync(func(context http.IHttpContext, next http.RequestHandler) threading.Task {
		if context.WebSocket().IsWebSocketRequest() {
			return context.WebSocket().AcceptWebSocketAsync().ContinueWithA2(func(ws websockets.IWebSocket, states ...any) {
				buf := bytes.NewBuffer(make([]byte, 0))
				var err error
				for err == nil {
					buf.Reset()
					ws.ReceiveAsync(buf, nil).ContinueWithA2(func(result websockets.IReceiveResult, states ...any) {
						err = result.Error()
						if err == nil {
							// do something
						} else {
							// do something
						}
						// ...
					})
				}
			})
		}
		return next(context)
	})
}

func ExampleUseWebSocketsHub() {
	UseWebSocketsHub[*ExampleHub]("your_path", app)
}

