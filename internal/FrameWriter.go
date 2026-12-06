// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"bytes"
	"compress/flate"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/threading"
	"io"
	"time"
)

import (
	"github.com/go-netcore/core/IO"
)

// NormalWriter 无掩码写入器类
type NormalWriter struct {
	IO.StreamBase
	s	IO.Stream
	b	*bytes.Buffer
}
func (t *NormalWriter) WriteTimeout() core.Property[time.Duration] {
	return t.s.WriteTimeout()
}

func (t *NormalWriter) Write(p []byte) (int, error) {
	return t.b.Write(p)
}

func (t *NormalWriter) WriteByte(b byte) error {
	return t.s.WriteByte(b)
}

func (t *NormalWriter) WriteAsync(p []byte, _ *threading.CancellationToken) threading.TaskAny[error] {
	_, err := t.s.Write(p)
	return threading.FromResult(err)
}

func (t *NormalWriter) Flush() error {
	return nil
}

func (t *NormalWriter) FlushAsync(_ *threading.CancellationToken) threading.TaskAny[error] {
	return threading.FromResult(t.s.Flush())
}
func (t *NormalWriter) Close() error {
	_, err := t.b.WriteTo(t.s)
	return err
}

func (t *NormalWriter) CloseAsync() threading.TaskAny[error] {
	return threading.FromResult(t.s.Close())
}
func (t *NormalWriter) Len() core.Property[int64] {
	return core.PropertyFactory(func() int64 {
		return int64(t.b.Len())
	}, func(i int64) {})
}

func (t *NormalWriter) Seek(int64, int) (int64, error) {
	t.b.Reset()
	return t.s.Seek(0, 0)
}

// SegmentationWriter 分段写入器
type SegmentationWriter struct {
	w	io.Writer
	n	int
	p	[4]byte
}

func (t *SegmentationWriter) Write(p []byte) (int, error) {
	n := 0
	if t.n < len(t.p) {
		n = copy(t.p[t.n:], p)
		p = p[n:]
		t.n += n
		if len(p) == 0 {
			return n, nil
		}
	}
	m := len(p)
	if m > len(t.p) {
		m = len(t.p)
	}
	if nn, err := t.w.Write(t.p[:m]); err != nil {
		return n + nn, err
	}
	copy(t.p[:], t.p[m:])
	copy(t.p[len(t.p)-m:], p[len(p)-m:])
	nn, err := t.w.Write(p[:len(p)-m])
	return n + nn, err
}

// CompressionWriter 压缩写入器类
type CompressionWriter struct {
	IO.StreamBase
	s		IO.Stream
	w		*flate.Writer
	b		*bytes.Buffer
	p		int64
}


func (t *CompressionWriter) WriteTimeout() core.Property[time.Duration] {
	return t.s.WriteTimeout()
}

func (t *CompressionWriter) Write(p []byte) (int, error) {
	return t.w.Write(p)
}
func (t *CompressionWriter) WriteByte(b byte) error {
	return t.s.WriteByte(b)
}
func (t *CompressionWriter) WriteAsync(p []byte, _ *threading.CancellationToken) threading.TaskAny[error] {
	_, err := t.s.Write(p)
	return threading.FromResult(err)
}
func (t *CompressionWriter) Flush() error {
	return t.w.Flush()
}
func (t *CompressionWriter) FlushAsync(_ *threading.CancellationToken) threading.TaskAny[error] {
	return threading.FromResult(t.s.Flush())
}
func (t *CompressionWriter) Close() error {
	_, err := t.b.WriteTo(t.s)
	return err
}
func (t *CompressionWriter) CloseAsync() threading.TaskAny[error] {
	return threading.FromResult(t.s.Close())
}
func (t *CompressionWriter) Len() core.Property[int64] {
	return core.PropertyFactory(func() int64 {
		return int64(t.b.Len())
	}, func(i int64) {})
}
func (t *CompressionWriter) Seek(int64, int) (int64, error) {
	t.b.Reset()
	t.w.Reset(&SegmentationWriter{ w: t.b })
	return t.s.Seek(0, 0)
}
