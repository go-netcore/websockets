package websockets

import (
	"github.com/go-netcore/abs/http"
	"github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core/threading"
)

type IHubConnectionContext interface {
	ConnectionId() string
	HttpContext() http.IHttpContext
	WebSocket() websockets.IWebSocket
	CloseAsync(cancellationToken *threading.CancellationToken) threading.Task
}
