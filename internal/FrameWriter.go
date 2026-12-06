// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"bytes"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/threading"
	"time"
)

import (
	"github.com/go-netcore/core/IO"
)

// NormalWriter 无掩码写入器类
type NormalWriter struct {
	IO.StreamBase
	s IO.Stream
	b *bytes.Buffer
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
