package internal

import (
	"bytes"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/go-netcore/core"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/threading"
)

type blockingReadStream struct {
	IO.StreamBase
	closed chan struct{}
	once   sync.Once
}

func newBlockingReadStream() *blockingReadStream {
	return &blockingReadStream{closed: make(chan struct{})}
}

func (t *blockingReadStream) Readable() bool   { return true }
func (t *blockingReadStream) Writeable() bool  { return true }
func (t *blockingReadStream) CanTimeout() bool { return false }

func (t *blockingReadStream) Read([]byte) (int, error) {
	<-t.closed
	return 0, errors.New("stream closed")
}

func (t *blockingReadStream) ReadByte() (byte, error) {
	<-t.closed
	return 0, errors.New("stream closed")
}

func (t *blockingReadStream) Write(p []byte) (int, error) { return len(p), nil }
func (t *blockingReadStream) WriteByte(byte) error        { return nil }
func (t *blockingReadStream) Flush() error                { return nil }
func (t *blockingReadStream) Close() error {
	t.once.Do(func() { close(t.closed) })
	return nil
}
func (t *blockingReadStream) CloseAsync() threading.TaskAny[error] {
	return threading.FromResult(t.Close())
}

func TestReadAsyncAppliesIdleTimeout(t *testing.T) {
	exchanger, input, _ := newReadExchanger(t, nil, false)
	exchanger._options.IdleTimeout().Set(250 * time.Millisecond)
	_ = exchanger.ReadAsync(&bytes.Buffer{}, nil).Result()
	if input.readTimeout != 250*time.Millisecond {
		t.Fatalf("read timeout = %s", input.readTimeout)
	}
}

func TestWriteAsyncAppliesSendMessageTimeout(t *testing.T) {
	exchanger, input, _ := newWriteExchanger(t, false)
	exchanger._options.SendMessageTimeout().Set(375 * time.Millisecond)
	if err := exchanger.WriteAsync(TextMessage, []byte("hello"), nil).Result(); err != nil {
		t.Fatalf("write: %v", err)
	}
	if input.writeTimeout != 375*time.Millisecond {
		t.Fatalf("write timeout = %s", input.writeTimeout)
	}
}

func TestReadAsyncCancellationInterruptsBlockedIO(t *testing.T) {
	stream := newBlockingReadStream()
	options := core.New[*Options]()
	options.IdleTimeout().Set(time.Minute)
	exchanger := &WebSocketDuplexExchanger{
		_stream:  stream,
		_options: options,
		_reader:  newFrameReader(1024),
		_r:       &DecryptReader{_ws: stream},
		_writer:  newFrameWriter(),
		_w:       &NormalWriter{s: newTestStream(nil), b: &bytes.Buffer{}},
	}
	exchanger._state.Store(Open)
	source := threading.NewCancellationTokenSource()
	done := make(chan error, 1)
	go func() {
		result := exchanger.ReadAsync(&bytes.Buffer{}, source.Token()).Result()
		if result == nil {
			done <- errors.New("nil result")
			return
		}
		done <- result.Error()
	}()
	time.Sleep(20 * time.Millisecond)
	source.Cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("canceled blocking read returned no error")
		}
	case <-time.After(time.Second):
		t.Fatal("canceled blocking read did not return")
	}
	select {
	case <-stream.closed:
	default:
		t.Fatal("cancellation did not close the blocked stream")
	}
}

func TestSuccessfulWriteDoesNotRestoreAbortedState(t *testing.T) {
	exchanger, _, _ := newWriteExchanger(t, false)
	exchanger._writer = func(int, []byte, IO.Stream, *WriteContext) error {
		exchanger._state.Store(Aborted)
		return nil
	}
	if err := exchanger.WriteAsync(TextMessage, []byte("hello"), nil).Result(); err != _errAborted {
		t.Fatalf("write error = %v, want %v", err, _errAborted)
	}
	if state := exchanger._state.Load(); state != Aborted {
		t.Fatalf("state = %d, want Aborted", state)
	}
}
