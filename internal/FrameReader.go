// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"github.com/go-netcore/core"
	"io"
	"time"
	"unsafe"
)
import (
	"github.com/go-netcore/core/IO"
)

//1个字符长度
const char int = int(unsafe.Sizeof(uintptr(0)))

// DecryptReader 服务端用反掩码读取器
type DecryptReader struct {
	IO.StreamBase
	_ws				IO.Stream																							//读写stream
	_remaining		int64
	_mPos			int
	_mKey			[4]byte																								//mask key
}

func (t *DecryptReader) Ctor() {}
func (t *DecryptReader) Ctor_(stream IO.Stream) {
	t._ws = stream
}

func (t *DecryptReader) ReadTimeout() core.Property[time.Duration] {
	return t._ws.ReadTimeout()
}

func (t *DecryptReader) Read(buf []byte) (n int, err error) {
	n, err = t._ws.Read(buf)
	buf = buf[:n]
	switch {
	case len(buf) < 2*char:
		for i := range buf {
			buf[i] ^= t._mKey[t._mPos&3]
			t._mPos++
		}
		t._mPos = t._mPos & 3
	default:
		if m := int(uintptr(unsafe.Pointer(&buf[0]))) % char; m != 0 {
			m = char - m
			for i := range buf[:m] {
				buf[i] ^= t._mKey[t._mPos&3]
				t._mPos++
			}
			buf = buf[m:]
		}
		var k [char]byte
		for i := range k {
			k[i] = t._mKey[(t._mPos+i)&3]
		}
		kw := *(*uintptr)(unsafe.Pointer(&k))

		m := (len(buf) / char) * char
		for i := 0; i < m; i += char {
			*(*uintptr)(unsafe.Pointer(uintptr(unsafe.Pointer(&buf[0])) + uintptr(i))) ^= kw
		}
		for i := m; i < len(buf); i++ {
			buf[i] ^= t._mKey[t._mPos&3]
			t._mPos++
		}
		t._mPos = t._mPos & 3
	}

	t._remaining -= int64(n)
	if t._remaining > 0 && err == io.EOF {
		err = ErrUnexpectedEOF
	}
	if t._remaining == 0 {
		err = io.EOF
	}
	return
}
func (t *DecryptReader) ReadByte() (byte, error) {
	return t._ws.ReadByte()
}
func (t *DecryptReader) WriteByte(b byte) error {
	return t._ws.WriteByte(b)
}
func (t *DecryptReader) Peek(n int) ([]byte, error) {
	defer io.CopyN(io.Discard, t._ws, int64(n))
	return t._ws.Peek(n)
}
func (t *DecryptReader) Close() error {
	return t._ws.Close()
}

func (t *DecryptReader) Seek(_ int64, count int) (int64, error) {
	t._mPos = 0
	t._mKey = [4]byte{ byte(count), byte(count >> 8), byte(count >> 16), byte(count >> 24) }
	return 0, nil
}
func (t *DecryptReader) Len() core.Property[int64] {
	return core.PropertyFactory(func() int64 {
		return t._remaining
	}, func(i int64) {
		t._remaining = i
	})
}


// NormalReader 客户端用无掩码读取器
type NormalReader struct {
	IO.StreamBase
	_ws				IO.Stream
	_remaining		int64
}

func (t *NormalReader) Read(buf []byte) (n int, err error) {
	n, err = t._ws.Read(buf)
	t._remaining -= int64(n)
	if t._remaining > 0 && err == io.EOF {
		err = ErrUnexpectedEOF
	}
	if t._remaining == 0 {
		err = io.EOF
	}
	return
}
func (t *NormalReader) Peek(n int) ([]byte, error) {
	return t._ws.Peek(n)
}

func (t *NormalReader) Close() error {
	return t._ws.Close()
}

func (t *NormalReader) Seek(offset int64, count int) (int64, error) {
	return 0, nil
}

func (t *NormalReader) Len() core.Property[int64] {
	return core.PropertyFactory(func() int64 {
		return t._remaining
	}, func(i int64) {
		t._remaining = i
	})
}

// decompressor 解压缩读取器类
type decompressor struct {
	IO.StreamBase
	rw	IO.Stream
	fr io.ReadCloser
}
func (t *decompressor) ReadTimeout() core.Property[time.Duration] {
	return t.rw.ReadTimeout()
}
func (t *decompressor) Read(p []byte) (int, error) {
	if t.fr == nil {
		return 0, io.ErrClosedPipe
	}
	n, err := t.fr.Read(p)
	if err == io.EOF {
		_, _ = t.Seek(0, 0)
	}
	return n, err
}
func (t *decompressor) WriteByte(b byte) error {
	return t.rw.WriteByte(b)
}
func (t *decompressor) Seek(offset int64, count int) (int64, error) {
	if t.fr == nil {
		return 0, io.ErrClosedPipe
	}
	err := t.fr.Close()
	frp.Put(t.fr)
	t.fr = nil
	return 0, err
}

func (t *decompressor) Close() error {
	return t.rw.Close()
}