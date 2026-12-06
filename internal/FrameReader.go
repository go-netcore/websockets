// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"io"
	"time"
)

import (
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/IO"
)

// DecryptReader is the server-side reader that removes the client mask.
type DecryptReader struct {
	IO.StreamBase
	_ws        IO.Stream
	_remaining int64
	_mPos      int
	_mKey      [4]byte
}

func (t *DecryptReader) Ctor() {}
func (t *DecryptReader) Ctor_(stream IO.Stream) {
	t._ws = stream
}

func (t *DecryptReader) ReadTimeout() core.Property[time.Duration] {
	return t._ws.ReadTimeout()
}

func (t *DecryptReader) Read(buf []byte) (n int, err error) {
	if t._remaining <= 0 {
		return 0, io.EOF
	}
	if int64(len(buf)) > t._remaining {
		buf = buf[:t._remaining]
	}
	n, err = t._ws.Read(buf)
	for i := 0; i < n; i++ {
		buf[i] ^= t._mKey[t._mPos&3]
		t._mPos = (t._mPos + 1) & 3
	}
	t._remaining -= int64(n)
	if t._remaining > 0 && err == io.EOF {
		err = ErrUnexpectedEOF
	} else if t._remaining == 0 {
		err = io.EOF
	}
	return n, err
}

func (t *DecryptReader) ReadByte() (byte, error) {
	return t._ws.ReadByte()
}

func (t *DecryptReader) WriteByte(b byte) error {
	return t._ws.WriteByte(b)
}

func (t *DecryptReader) Peek(n int) ([]byte, error) {
	data, err := t._ws.Peek(n)
	if err != nil {
		return data, err
	}
	copied := append([]byte(nil), data...)
	if _, err = io.CopyN(io.Discard, t._ws, int64(n)); err != nil {
		return copied, err
	}
	return copied, nil
}

func (t *DecryptReader) Close() error {
	return t._ws.Close()
}

func (t *DecryptReader) Seek(_ int64, count int) (int64, error) {
	t._mPos = 0
	t._mKey = [4]byte{byte(count), byte(count >> 8), byte(count >> 16), byte(count >> 24)}
	return 0, nil
}

func (t *DecryptReader) Len() core.Property[int64] {
	return core.PropertyFactory(func() int64 {
		return t._remaining
	}, func(i int64) {
		t._remaining = i
	})
}
