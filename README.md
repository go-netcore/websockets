# GO-NETCORE WebSocket 中间件

[![Go Reference](https://pkg.go.dev/badge/github.com/go-netcore/websockets.svg)](https://pkg.go.dev/github.com/go-netcore/websockets)
[![Go 1.21+](https://img.shields.io/badge/Go-1.21%2B-00ADD8?logo=go&style=flat-square)](https://go.dev/dl/)
[![Apache-2.0 License](https://img.shields.io/badge/license-Apache--2.0-blue.svg?style=flat-square)](LICENSE)
[![Latest Tag](https://img.shields.io/github/v/tag/go-netcore/websockets.svg?style=flat-square)](https://github.com/go-netcore/websockets/tags)

<div align="left">

中文 | [English](README_EN.md)

</div>

`websockets` 为 GO-NETCORE HTTP 管线提供 RFC 6455 WebSocket 升级、握手、帧编解码、连接状态机和 Hub/Group 连接管理。模块通过 `UseWebSockets` 安装 `IHttpWebSocketFeature`，由宿主提供的 `IHttpUpgradeFeature` 完成传输层升级；它不提供 HTTP 服务器、TLS、认证或授权。

## 使用要求

- Go 1.21 或更高版本。
- `github.com/go-netcore/abs v1.0.2` 或兼容版本。
- `github.com/go-netcore/core v1.0.2` 或兼容版本。
- `github.com/go-netcore/ginject v1.0.1` 或兼容版本。
- HTTP 宿主必须提供 `IHttpRequestFeature`、`IHttpUpgradeFeature` 和请求服务容器。
- 使用 Hub 时，依赖注入容器中必须存在 `AddWebSocketsHub` 注册的服务。

## 安装

```bash
go get github.com/go-netcore/websockets@latest
```

## 快速开始

下面的示例构建一个已安装 WebSocket 中间件的管线。它不会监听端口；实际升级由 `ghost`、`banality` 或自定义宿主提供：

```go
package main

import (
	"fmt"
	"time"

	abshttp "github.com/go-netcore/abs/http"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/collection/generic"
	"github.com/go-netcore/core/logging"
	"github.com/go-netcore/ginject"
	netcorehttp "github.com/go-netcore/http"
	"github.com/go-netcore/websockets"
)

func main() {
	services := core.New[*ginject.ServiceCollection]()
	ginject.AddSingleton[abshttp.IMiddlewareFactory, *abshttp.MiddlewareFactory](services)
	ginject.AddSingleton[logging.ILogger, *logging.Logger](services)

	app := core.New[*netcorehttp.ApplicationBuilder](services.BuildServiceProvider(nil))
	websockets.UseWebSockets(func(options *websockets.Options) {
		options.KeepAliveInterval().Set(30 * time.Second)
		options.IdleTimeout().Set(2 * time.Minute)
		options.AllowedOrigins.Add(generic.StringValue("https://app.example.com"))
	}, app)

	fmt.Printf("websocket middleware ready: %t\n", app.Build() != nil)
}
```

输出：

```text
websocket middleware ready: true
```

在真实宿主中，安装中间件后还需要在管线中接受升级请求：

```go
app.UseAsync(func(ctx abshttp.IHttpContext, next abshttp.RequestHandler) threading.Task {
	supervisor := ctx.WebSocket()
	if supervisor == nil || !supervisor.IsWebSocketRequest() {
		return next(ctx)
	}
	return supervisor.AcceptWebSocketAsync().ContinueWithA2(func(socket websockets.IWebSocket, _ ...any) {
		// 使用 socket.ReceiveAsync / SendAsync / CloseAsync 处理连接。
	})
})
```

## 配置

`UseWebSockets` 接收 `*Options`，默认值在构造期确定。配置应在开始接收流量前完成，运行期修改 `AllowedOrigins` 或 `AllowAnyOrigin` 不保证并发安全。

- `KeepAliveInterval()`：心跳间隔，默认 120 秒；非正值关闭心跳和半开连接检测。
- `Retry()`：连接因心跳失败而中止前的失败次数，默认 5。
- `MaxReadBufferSize()` / `MaxWriteBufferSize()`：单个消息的读写上限，默认 1 MiB。
- `HandshakeTimeout()`：握手超时，默认 30 秒。
- `IdleTimeout()`：入站帧之间的最大空闲时间，默认 5 分钟；非正值关闭读期限。
- `CompressionLevel()`：permessage-deflate 压缩级别；`-1` 关闭，`0` 使用默认值，范围为 `1` 到 `9`。
- `AutoWriteContinuation()`：是否自动把超过写缓冲区的消息分片，默认 false。
- `SendMessageTimeout()`：一次发送及其自动分片的最长时间，默认 30 秒；非正值关闭写期限。
- `AllowedOrigins`：允许的浏览器 `Origin` 列表。带 `Origin` 的请求必须匹配；空列表时浏览器请求会被拒绝。
- `AllowAnyOrigin`：显式允许任意 `Origin`，只适用于受控环境。

`Options.Clone()` 返回独立快照；握手和连接读取该快照，不共享可变配置状态。

## Hub 和分组

Hub 在 WebSocket 连接建立后提供连接生命周期和广播能力：

```go
type ChatHub struct {
	websockets.Hub
}

func (h *ChatHub) OnReceiveAsync(messageType websockets.WebSocketMessageType, message []byte, err error) threading.Task {
	if err != nil {
		return threading.CompletedTask()
	}
	return h.Clients().Groups([]string{"room"}).SendStringAsync(string(message), nil, nil)
}
```

注册服务和管线中间件：

```go
websockets.AddWebSocketsHub(services)
websockets.UseWebSockets(nil, app)
websockets.UseWebSocketsHub[*ChatHub]("/chat", app)
```

`UseWebSocketsHub` 的注册顺序必须在 `UseWebSockets` 之后。Hub 的 `OnConnectedAsync`、`OnReceiveAsync` 和 `OnDisconnectedAsync` 回调会串行等待；连接断开时会从客户端集合和分组中清理。

`IHubContext` 可用于从任意依赖注入位置向连接或分组广播消息。`IClientProxy` 的发送任务会等待扇出完成，并保留每个连接的发送顺序。

## 安全与部署

- 非浏览器客户端的 `Origin` 为空时不会被 Origin allowlist 拒绝；浏览器请求应配置精确的 scheme、host 和端口。
- `AllowAnyOrigin` 会放宽 Origin 校验，不应在未评估 CSRF/跨站风险时启用。
- 模块不负责 JWT、Cookie、会话或授权。必须在握手前由宿主的认证/授权中间件拒绝未授权连接；`UseWebSockets` 本身只安装 WebSocket Feature。
- WebSocket 的 JWT 不应长期放在 URL query 中；若必须使用 query，应限制有效期并避免日志、代理和浏览器历史泄露。
- 生产环境应使用 TLS，并由可信反向代理或宿主处理连接升级和超时。

## 生命周期与并发

1. 先注册 `logging.ILogger`、`IMiddlewareFactory` 等依赖，再调用 `UseWebSockets`。
2. 在 HTTP 管线中，`UseWebSockets` 必须早于 `UseWebSocketsHub`；Hub 的 `MapWhen` 分支会短路外层后续中间件。
3. 握手成功后连接进入 `Open`；读取按消息边界返回，分片、控制帧和压缩消息由连接状态机处理。
4. `CloseAsync`、读错误、写错误和取消会迁移连接状态并释放底层流；连接关闭后不应继续发送。
5. 一个 Hub 实例只服务一个连接；Hub 回调不应跨连接复用上下文。
6. 发送、接收和关闭都应使用 `threading.Task` 等待完成，避免依赖隐式 goroutine 生命周期。

## 当前限制

- 未实现 RFC 8441 extended CONNECT 和压缩上下文复用矩阵。
- 服务端主动关闭会发送 Close 后关闭传输，不等待对端完成完整双向关闭握手。
- 读取取消无法强制中断已经阻塞在底层 socket 的同步读取，实际中断依赖流的截止时间或关闭。
- Hub 日志以文本为主，尚未提供连接数、活跃组和发送错误率等结构化指标。
- 自定义 `IHubGroup` 仍受 Hub 内部分组适配限制；需要自定义实现时应先做兼容性评估。
- 模块不提供认证、授权、TLS 或服务器监听。

## 文档

- [API 参考](https://pkg.go.dev/github.com/go-netcore/websockets)
- [指南](https://doc.go-netcore.net/cn/websockets)
- [源码仓库](https://github.com/go-netcore/websockets)

## 许可证

本项目使用 [Apache License 2.0](LICENSE)。
