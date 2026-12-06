package internal

import (
	"bytes"
	"encoding/binary"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/threading"
)

type testStream struct {
	IO.StreamBase
	mu           sync.Mutex
	data         []byte
	pos          int
	output       bytes.Buffer
	closed       bool
	readTimeout  time.Duration
	writeTimeout time.Duration
}

func newTestStream(data []byte) *testStream {
	return &testStream{data: append([]byte(nil), data...)}
}

func (t *testStream) Readable() bool   { return true }
func (t *testStream) Writeable() bool  { return true }
func (t *testStream) Seekable() bool   { return true }
func (t *testStream) CanTimeout() bool { return true }

func (t *testStream) Read(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.pos >= len(t.data) {
		return 0, io.EOF
	}
	n := copy(p, t.data[t.pos:])
	t.pos += n
	return n, nil
}

func (t *testStream) ReadByte() (byte, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.pos >= len(t.data) {
		return 0, io.EOF
	}
	b := t.data[t.pos]
	t.pos++
	return b, nil
}

func (t *testStream) Peek(n int) ([]byte, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.pos+n > len(t.data) {
		return nil, io.ErrUnexpectedEOF
	}
	return append([]byte(nil), t.data[t.pos:t.pos+n]...), nil
}

func (t *testStream) Seek(int64, int) (int64, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return int64(t.pos), nil
}

func (t *testStream) Len() core.Property[int64] {
	return core.PropertyFactory(func() int64 {
		t.mu.Lock()
		defer t.mu.Unlock()
		return int64(len(t.data) - t.pos)
	}, func(int64) {})
}

func (t *testStream) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.output.Write(p)
}

func (t *testStream) WriteByte(b byte) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.output.WriteByte(b)
}

func (t *testStream) WriteAsync(p []byte, _ *threading.CancellationToken) threading.TaskAny[error] {
	_, err := t.Write(p)
	return threading.FromResult(err)
}

func (t *testStream) Flush() error { return nil }
func (t *testStream) FlushAsync(*threading.CancellationToken) threading.TaskAny[error] {
	return threading.FromResult[error](nil)
}

func (t *testStream) Close() error {
	t.mu.Lock()
	t.closed = true
	t.mu.Unlock()
	return nil
}

func (t *testStream) CloseAsync() threading.TaskAny[error] {
	return threading.FromResult(t.Close())
}

func (t *testStream) ReadTimeout() core.Property[time.Duration] {
	return core.PropertyFactory(func() time.Duration { return t.readTimeout }, func(d time.Duration) { t.readTimeout = d })
}

func (t *testStream) WriteTimeout() core.Property[time.Duration] {
	return core.PropertyFactory(func() time.Duration { return t.writeTimeout }, func(d time.Duration) { t.writeTimeout = d })
}

func (t *testStream) Bytes() []byte {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]byte(nil), t.output.Bytes()...)
}

func TestFrameReaderMaskedText(t *testing.T) {
	raw := clientFrame(true, false, TextMessage, []byte("hello"))
	frameType, n, fin, err := readOneFrame(raw, 1024, false)
	if err != nil {
		t.Fatalf("read frame: %v", err)
	}
	if frameType != TextMessage || n != 5 || !fin {
		t.Fatalf("frame = (%d,%d,%v), want (%d,5,true)", frameType, n, fin, TextMessage)
	}
}

func TestFrameReaderExtendedLength(t *testing.T) {
	payload := bytes.Repeat([]byte("x"), 130)
	raw := clientFrame(true, false, BinaryMessage, payload)
	frameType, n, fin, err := readOneFrame(raw, 1024, false)
	if err != nil {
		t.Fatalf("read frame: %v", err)
	}
	if frameType != BinaryMessage || n != int64(len(payload)) || !fin {
		t.Fatalf("frame = (%d,%d,%v)", frameType, n, fin)
	}
}

func TestFrameReaderRejectsProtocolViolations(t *testing.T) {
	unmasked := []byte{0x81, 0x05, 'h', 'e', 'l', 'l', 'o'}
	_, _, _, err := readOneFrame(unmasked, 1024, false)
	assertCloseCode(t, err, ProtocolError)

	oversizedPing := clientFrame(true, false, PingMessage, bytes.Repeat([]byte("p"), 126))
	_, _, _, err = readOneFrame(oversizedPing, 1024, false)
	assertCloseCode(t, err, ProtocolError)

	rsv1Continuation := clientFrame(true, true, continuationFrame, []byte("x"))
	_, _, _, err = readOneFrame(rsv1Continuation, 1024, true)
	assertCloseCode(t, err, ProtocolError)
}

func TestFrameReaderClosePayloadBoundaries(t *testing.T) {
	for _, payload := range [][]byte{{0x03, 0xe8}, {0x03, 0xe8, 'o', 'k'}} {
		raw := clientFrame(true, false, CloseMessage, payload)
		frameType, _, _, err := readOneFrame(raw, 1024, false)
		if frameType != CloseMessage {
			t.Fatalf("close frame type = %d", frameType)
		}
		assertCloseCode(t, err, Normal)
	}

	raw := clientFrame(true, false, CloseMessage, []byte{0x03})
	_, _, _, err := readOneFrame(raw, 1024, false)
	assertCloseCode(t, err, ProtocolError)
}

func TestReadAsyncKeepsFragmentationAcrossControlFrame(t *testing.T) {
	raw := append(clientFrame(false, false, TextMessage, []byte("hel")),
		clientFrame(true, false, PingMessage, []byte("x"))...)
	raw = append(raw, clientFrame(true, false, continuationFrame, []byte("lo"))...)
	exchanger, _, _ := newReadExchanger(t, raw, false)

	buffer := &bytes.Buffer{}
	result := exchanger.ReadAsync(buffer, nil).Result()
	if result.Error() != nil || result.MessageType() != PingMessage || buffer.String() != "x" {
		t.Fatalf("ping result = type %d payload %q err %v", result.MessageType(), buffer.String(), result.Error())
	}

	buffer.Reset()
	result = exchanger.ReadAsync(buffer, nil).Result()
	if result.Error() != nil || result.MessageType() != TextMessage || buffer.String() != "hello" || result.Count() != 5 {
		t.Fatalf("message result = type %d payload %q count %d err %v", result.MessageType(), buffer.String(), result.Count(), result.Error())
	}
}

func TestReadAsyncCompressedFragmentation(t *testing.T) {
	compressed, err := compressMessage([]byte("hello compressed"), 1)
	if err != nil {
		t.Fatalf("compress: %v", err)
	}
	split := len(compressed) / 2
	raw := append(clientFrame(false, true, TextMessage, compressed[:split]),
		clientFrame(true, false, continuationFrame, compressed[split:])...)
	exchanger, _, _ := newReadExchanger(t, raw, true)

	buffer := &bytes.Buffer{}
	result := exchanger.ReadAsync(buffer, nil).Result()
	if result.Error() != nil || result.MessageType() != TextMessage || buffer.String() != "hello compressed" {
		t.Fatalf("compressed result = type %d payload %q err %v", result.MessageType(), buffer.String(), result.Error())
	}
}

func TestReadAsyncRejectsInvalidUTF8AndContinuation(t *testing.T) {
	exchanger, _, _ := newReadExchanger(t, clientFrame(true, false, TextMessage, []byte{0xff}), false)
	result := exchanger.ReadAsync(&bytes.Buffer{}, nil).Result()
	assertCloseCode(t, result.Error(), InvalidPayloadData)

	exchanger, _, _ = newReadExchanger(t, clientFrame(true, false, continuationFrame, []byte("x")), false)
	result = exchanger.ReadAsync(&bytes.Buffer{}, nil).Result()
	assertCloseCode(t, result.Error(), ProtocolError)
}

func TestReadAsyncRejectsOversizedFragmentedMessage(t *testing.T) {
	raw := append(clientFrame(false, false, TextMessage, []byte("abcd")),
		clientFrame(true, false, continuationFrame, []byte("e"))...)
	exchanger, _, output := newReadExchanger(t, raw, false)
	exchanger._options.MaxReadBufferSize().Set(4)
	result := exchanger.ReadAsync(&bytes.Buffer{}, nil).Result()
	if result.Error() != ErrMessageTooLarge {
		t.Fatalf("error = %v, want %v", result.Error(), ErrMessageTooLarge)
	}
	assertCloseCode(t, result.Error(), MessageTooLarge)
	frames := parseServerFrames(t, output.Bytes())
	if len(frames) != 1 || frames[0].opcode != CloseMessage {
		t.Fatalf("close response frames = %+v", frames)
	}
	if code := binary.BigEndian.Uint16(frames[0].payload[:2]); code != uint16(MessageTooLarge) {
		t.Fatalf("close response code = %d, want %d", code, MessageTooLarge)
	}
}

func TestReadAsyncCloseEchoesStatus(t *testing.T) {
	payload := make([]byte, 5)
	binary.BigEndian.PutUint16(payload, uint16(Normal))
	copy(payload[2:], "bye")
	exchanger, _, output := newReadExchanger(t, clientFrame(true, false, CloseMessage, payload), false)
	result := exchanger.ReadAsync(&bytes.Buffer{}, nil).Result()
	assertCloseCode(t, result.Error(), Normal)
	frames := parseServerFrames(t, output.Bytes())
	if len(frames) != 1 || frames[0].opcode != CloseMessage {
		t.Fatalf("close response frames = %+v", frames)
	}
	if code := binary.BigEndian.Uint16(frames[0].payload[:2]); code != uint16(Normal) {
		t.Fatalf("close response code = %d", code)
	}
}

func TestReadAsyncUnexpectedEOFAborts(t *testing.T) {
	raw := clientFrame(true, false, TextMessage, []byte("hello"))
	raw = raw[:len(raw)-2]
	exchanger, _, output := newReadExchanger(t, raw, false)
	result := exchanger.ReadAsync(&bytes.Buffer{}, nil).Result()
	assertCloseCode(t, result.Error(), Abnormal)
	if got := len(output.Bytes()); got != 0 {
		t.Fatalf("aborted read wrote %d bytes", got)
	}
	if exchanger._state.Load() != Aborted {
		t.Fatalf("state = %d, want Aborted", exchanger._state.Load())
	}
}

func TestWriteAsyncServerFramesAndFragmentation(t *testing.T) {
	exchanger, _, output := newWriteExchanger(t, false)
	exchanger._options.MaxWriteBufferSize().Set(4)
	exchanger._options.AutoWriteContinuation().Set(true)
	if err := exchanger.WriteAsync(TextMessage, []byte("abcdefghij"), nil).Result(); err != nil {
		t.Fatalf("write: %v", err)
	}
	frames := parseServerFrames(t, output.Bytes())
	if len(frames) != 3 {
		t.Fatalf("frame count = %d, want 3", len(frames))
	}
	if frames[0].opcode != TextMessage || frames[0].fin || string(frames[0].payload) != "abcd" {
		t.Fatalf("first frame = %+v", frames[0])
	}
	if frames[1].opcode != continuationFrame || frames[1].fin || string(frames[1].payload) != "efgh" {
		t.Fatalf("second frame = %+v", frames[1])
	}
	if frames[2].opcode != continuationFrame || !frames[2].fin || string(frames[2].payload) != "ij" {
		t.Fatalf("third frame = %+v", frames[2])
	}
}

func TestWriteAsyncCompressedMessage(t *testing.T) {
	exchanger, _, output := newWriteExchanger(t, true)
	if err := exchanger.WriteAsync(TextMessage, []byte("hello"), nil).Result(); err != nil {
		t.Fatalf("write: %v", err)
	}
	frames := parseServerFrames(t, output.Bytes())
	if len(frames) != 1 || frames[0].rsv1 != rsv1Bit || frames[0].opcode != TextMessage {
		t.Fatalf("frames = %+v", frames)
	}
	message, err := decompressMessage(frames[0].payload, 1024)
	if err != nil || string(message) != "hello" {
		t.Fatalf("decompress = %q, %v", message, err)
	}
}

func TestCloseAsyncSanitizesInvalidStatusAndIsIdempotent(t *testing.T) {
	exchanger, _, output := newWriteExchanger(t, false)
	socket := &DefaultWebsocket{_exchanger: exchanger}
	socket.CloseAsync(websockets.WebSocketCloseStatus(1234), "bad", nil).Wait()
	frames := parseServerFrames(t, output.Bytes())
	if len(frames) != 1 || frames[0].opcode != CloseMessage {
		t.Fatalf("close frames = %+v", frames)
	}
	if code := binary.BigEndian.Uint16(frames[0].payload[:2]); code != uint16(ProtocolError) {
		t.Fatalf("close code = %d, want %d", code, ProtocolError)
	}
	socket.CloseAsync(websockets.Normal, "again", nil).Wait()
	if got := len(parseServerFrames(t, output.Bytes())); got != 1 {
		t.Fatalf("close was not idempotent, frame count = %d", got)
	}
}

func TestCloseAsyncHonorsCancellation(t *testing.T) {
	exchanger, _, output := newWriteExchanger(t, false)
	source := threading.NewCancellationTokenSource()
	source.Cancel()
	exchanger.CloseAsync(Normal, "canceled", source.Token()).Wait()
	if got := len(output.Bytes()); got != 0 {
		t.Fatalf("canceled close wrote %d bytes", got)
	}
	if state := exchanger._state.Load(); state != Open {
		t.Fatalf("state = %d, want Open", state)
	}
}

func TestWriteAsyncValidatesClosePayload(t *testing.T) {
	tests := []struct {
		name    string
		payload []byte
		code    uint32
	}{
		{name: "one byte", payload: []byte{0x03}, code: ProtocolError},
		{name: "bad code", payload: []byte{0x04, 0xd2}, code: ProtocolError},
		{name: "bad utf8", payload: []byte{0x03, 0xe8, 0xff}, code: InvalidPayloadData},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			exchanger, _, output := newWriteExchanger(t, false)
			err := exchanger.WriteAsync(CloseMessage, test.payload, nil).Result()
			assertCloseCode(t, err, test.code)
			if got := len(output.Bytes()); got != 0 {
				t.Fatalf("invalid close payload wrote %d bytes", got)
			}
		})
	}

	exchanger, input, output := newWriteExchanger(t, false)
	payload := []byte{0x03, 0xe8, 'o', 'k'}
	if err := exchanger.WriteAsync(CloseMessage, payload, nil).Result(); err != nil {
		t.Fatalf("valid close payload: %v", err)
	}
	frames := parseServerFrames(t, output.Bytes())
	if len(frames) != 1 || frames[0].opcode != CloseMessage || !bytes.Equal(frames[0].payload, payload) {
		t.Fatalf("close frames = %+v", frames)
	}
	if state := exchanger._state.Load(); state != Closed {
		t.Fatalf("state = %d, want Closed", state)
	}
	if !input.closed {
		t.Fatal("transport was not closed")
	}
}

func TestWriteAsyncRejectsOversizedControl(t *testing.T) {
	exchanger, _, _ := newWriteExchanger(t, false)
	if err := exchanger.WriteAsync(PingMessage, bytes.Repeat([]byte("p"), 126), nil).Result(); err != ErrControlFrame {
		t.Fatalf("error = %v, want %v", err, ErrControlFrame)
	}
}

func TestWriteAsyncRejectsInvalidUTF8(t *testing.T) {
	exchanger, _, _ := newWriteExchanger(t, false)
	if err := exchanger.WriteAsync(TextMessage, []byte{0xff}, nil).Result(); err != _errInvalidUTF8 {
		t.Fatalf("error = %v, want %v", err, _errInvalidUTF8)
	}
}

func TestWriteAsyncHonorsCancellationAndState(t *testing.T) {
	exchanger, _, _ := newWriteExchanger(t, false)
	source := threading.NewCancellationTokenSource()
	source.Cancel()
	if err := exchanger.WriteAsync(TextMessage, []byte("x"), source.Token()).Result(); err != _errCanceled {
		t.Fatalf("canceled write error = %v", err)
	}
	exchanger._state.Store(Connecting)
	if err := exchanger.WriteAsync(TextMessage, []byte("x"), nil).Result(); err != _errConnecting {
		t.Fatalf("connecting write error = %v", err)
	}
}

type parsedFrame struct {
	fin     bool
	rsv1    byte
	opcode  int
	payload []byte
}

func parseServerFrames(t *testing.T, data []byte) []parsedFrame {
	t.Helper()
	frames := make([]parsedFrame, 0)
	for len(data) > 0 {
		if len(data) < 2 {
			t.Fatalf("truncated frame header")
		}
		b0, b1 := data[0], data[1]
		if b1&maskBit != 0 {
			t.Fatalf("server frame is masked")
		}
		length := int(b1 & 0x7f)
		data = data[2:]
		switch length {
		case 126:
			if len(data) < 2 {
				t.Fatalf("truncated extended length")
			}
			length = int(binary.BigEndian.Uint16(data[:2]))
			data = data[2:]
		case 127:
			if len(data) < 8 {
				t.Fatalf("truncated extended length")
			}
			length = int(binary.BigEndian.Uint64(data[:8]))
			data = data[8:]
		}
		if len(data) < length {
			t.Fatalf("truncated payload")
		}
		frames = append(frames, parsedFrame{
			fin:     b0&finalBit != 0,
			rsv1:    b0 & rsv1Bit,
			opcode:  int(b0 & 0xf),
			payload: append([]byte(nil), data[:length]...),
		})
		data = data[length:]
	}
	return frames
}

func readOneFrame(raw []byte, limit int64, compression bool) (int, int64, bool, error) {
	stream := newTestStream(raw)
	reader := &DecryptReader{_ws: stream}
	context := &ReadContext{_ecr: compression}
	buffer := &bytes.Buffer{}
	return newFrameReader(limit)(buffer, reader, context)
}

func newFrameReader(limit int64) ReadFrameHandler {
	builder := core.New[*FrameReaderBuilder](limit)
	builder.Add(builder.ConsumeReader)
	builder.Add(builder.AnalyseByte0H)
	builder.Add(builder.AnalyseByte0L)
	builder.Add(builder.AnalyseByte10)
	builder.Add(builder.AnalyseByte1X)
	builder.Add(builder.AnalyseMasker)
	return builder.Build()
}

func newFrameWriter() WriteFrameHandler {
	builder := core.New[*FrameWriterBuilder](int64(0))
	builder.Add(builder.WriteByte0H)
	builder.Add(builder.WriteByte0L)
	builder.Add(builder.WriteBuffer)
	builder.Add(builder.WriteByte1X)
	return builder.Build()
}

func newReadExchanger(t *testing.T, input []byte, compression bool) (*WebSocketDuplexExchanger, *testStream, *testStream) {
	t.Helper()
	in, out := newTestStream(input), newTestStream(nil)
	options := core.New[*Options]()
	options.MaxReadBufferSize().Set(1024)
	exchanger := &WebSocketDuplexExchanger{
		_stream:  in,
		_options: options,
		_reader:  newFrameReader(1024),
		_r:       &DecryptReader{_ws: in},
		_writer:  newFrameWriter(),
		_w:       &NormalWriter{s: out, b: &bytes.Buffer{}},
		_rsv1:    rsv1Bit,
		_c:       compression,
	}
	exchanger._state.Store(Open)
	return exchanger, in, out
}

func newWriteExchanger(t *testing.T, compression bool) (*WebSocketDuplexExchanger, *testStream, *testStream) {
	t.Helper()
	in, out := newTestStream(nil), newTestStream(nil)
	options := core.New[*Options]()
	options.MaxReadBufferSize().Set(1024)
	options.MaxWriteBufferSize().Set(1024)
	if compression {
		options.CompressionLevel().Set(1)
	}
	exchanger := &WebSocketDuplexExchanger{
		_stream:  in,
		_options: options,
		_reader:  newFrameReader(1024),
		_r:       &DecryptReader{_ws: in},
		_writer:  newFrameWriter(),
		_w:       &NormalWriter{s: out, b: &bytes.Buffer{}},
		_rsv1:    rsv1Bit,
		_c:       compression,
	}
	exchanger._state.Store(Open)
	return exchanger, in, out
}

func clientFrame(fin bool, rsv1 bool, opcode byte, payload []byte) []byte {
	b0 := opcode
	if fin {
		b0 |= finalBit
	}
	if rsv1 {
		b0 |= rsv1Bit
	}
	frame := []byte{b0}
	switch {
	case len(payload) < 126:
		frame = append(frame, byte(maskBit|len(payload)))
	case len(payload) <= 0xffff:
		frame = append(frame, byte(maskBit|126), 0, 0)
		binary.BigEndian.PutUint16(frame[2:4], uint16(len(payload)))
	default:
		frame = append(frame, byte(maskBit|127), 0, 0, 0, 0, 0, 0, 0, 0)
		binary.BigEndian.PutUint64(frame[2:10], uint64(len(payload)))
	}
	key := [4]byte{0x12, 0x34, 0x56, 0x78}
	frame = append(frame, key[:]...)
	for i, b := range payload {
		frame = append(frame, b^key[i&3])
	}
	return frame
}

func assertCloseCode(t *testing.T, err error, want uint32) {
	t.Helper()
	closeError, ok := err.(IWebSocketCloseError)
	if !ok {
		t.Fatalf("error = %v (%T), want close error", err, err)
	}
	if uint32(closeError.Code()) != want {
		t.Fatalf("close code = %d, want %d (%v)", closeError.Code(), want, err)
	}
}
