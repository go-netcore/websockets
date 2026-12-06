package internal

import (
	"bytes"
	"testing"

	"github.com/go-netcore/core"
)

var (
	benchmarkWebSocketSink  *DefaultWebsocket
	benchmarkFrameTypeSink  int
	benchmarkFrameCountSink int64
	benchmarkFrameFinSink   bool
)

func BenchmarkWebSocketFrameReaderText(b *testing.B) {
	payload := bytes.Repeat([]byte("x"), 1024)
	raw := clientFrame(true, false, TextMessage, payload)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		frameType, count, fin, err := readOneFrame(raw, 4096, false)
		if err != nil {
			b.Fatal(err)
		}
		benchmarkFrameTypeSink = frameType
		benchmarkFrameCountSink = count
		benchmarkFrameFinSink = fin
		if benchmarkFrameTypeSink != TextMessage || benchmarkFrameCountSink != 1024 || !benchmarkFrameFinSink {
			b.Fatal("unexpected frame read result")
		}
	}
}

func BenchmarkDefaultWebsocketConstruction(b *testing.B) {
	stream := newTestStream(nil)
	options := core.New[*Options]()
	reader := newFrameReader(4096)
	writer := newFrameWriter()
	b.Run("reflection", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			benchmarkWebSocketSink = core.New[*DefaultWebsocket](stream, options, reader, writer, false)
			if benchmarkWebSocketSink == nil {
				b.Fatal("websocket constructor returned nil")
			}
		}
	})
	b.Run("direct", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			socket := &DefaultWebsocket{}
			socket.Ctor_(stream, options, reader, writer, false)
			benchmarkWebSocketSink = socket
			if benchmarkWebSocketSink == nil {
				b.Fatal("websocket constructor returned nil")
			}
		}
	})
}
