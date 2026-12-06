// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

//***************************************************************************
//* websocket帧读取器
//*
//* Create by 18lii 2025-5-28
//*
//* Description:
//* 打包/写入websocket消息
//*
//*                          websocket数据帧参考
//*     0                   1                   2                   3
//*     0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
//*     +-+-+-+-+-------+-+-------------+-------------------------------+
//*     |F|R|R|R| opcode|M| Payload len |    Extended payload length    |
//*     |I|S|S|S|  (4)  |A|     (7)     |             (16/64)           |
//*     |N|V|V|V|       |S|             |   (if payload len==126/127)   |
//*     | |1|2|3|       |K|             |                               |
//*     +-+-+-+-+-------+-+-------------+ - - - - - - - - - - - - - - - +
//*     |     Extended payload length continued, if payload len == 127  |
//*     + - - - - - - - - - - - - - - - +-------------------------------+
//*     |payload len == 127             |Masking-key, if MASK set to 1  |
//*     +-------------------------------+-------------------------------+
//*     |Masking-key(continued)		    |        Payload Data			|
//*     +---------------------------------------------------------------+
//*     |                     Payload Data continued ...                |
//*     +---------------------------------------------------------------+
//*     :  -  -  -  -  -  -  -  -  -  -  -  -  -  -  -  -  -  -  -  -  -:
//*     +---------------------------------------------------------------+
//*     |                     Payload Data continued ...                |
//*     +---------------------------------------------------------------+
//***************************************************************************

import (
	"encoding/binary"
	"github.com/go-netcore/core"
	"io"
	"math/rand"
)

import (
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/collection"
)

type WriteFrameHandler func(f int, p []byte, s IO.Stream, c *WriteContext) error

type WriteContext struct {
	_byte0 byte //帧头字节0，final,rsv1,rsv2,rsv3,opcode
	_byte1 byte //帧头字节1，mask,len
	_fin   bool //是否为结束帧
}

type FrameWriterBuilder struct {
	_c collection.List[core.F11[WriteFrameHandler, WriteFrameHandler]]
}

func (t *FrameWriterBuilder) Ctor() {}

func (t *FrameWriterBuilder) Ctor_(_ int64) {}

func (t *FrameWriterBuilder) Add(handler core.F11[WriteFrameHandler, WriteFrameHandler]) {
	t._c.Add(handler)
}

func (t *FrameWriterBuilder) Build() WriteFrameHandler {
	h := func(f int, p []byte, s IO.Stream, c *WriteContext) error {
		defer s.Seek(0, 0)
		if err := s.Close(); err != nil {
			return err
		}
		return s.FlushAsync(nil).Result()
	}
	t._c.Reverse().ForEach(func(_ int, k core.F11[WriteFrameHandler, WriteFrameHandler]) {
		h = k(h)
	})
	return h
}

// WriteByte0H 计算fin，生成字节高4位
func (t *FrameWriterBuilder) WriteByte0H(next WriteFrameHandler) WriteFrameHandler {
	return func(f int, p []byte, s IO.Stream, c *WriteContext) error {
		if c._fin {
			c._byte0 |= finalBit
		}
		return next(f, p, s, c)
	}
}

// WriteByte0L 计算opcode，生成字节低4位，并将字节0写入字节流
func (t *FrameWriterBuilder) WriteByte0L(next WriteFrameHandler) WriteFrameHandler {
	return func(f int, p []byte, s IO.Stream, c *WriteContext) error {
		c._byte0 |= byte(f)
		switch f {
		case continuationFrame, TextMessage, BinaryMessage:
		case CloseMessage, PingMessage, PongMessage:
			if !c._fin {
				return _errInvalidControlFrame
			}
			if len(p) > maxControlFramePayloadSize {
				return _errInvalidControlFrame
			}
		default:
			return _errFrameType
		}
		if err := s.WriteByte(c._byte0); err != nil {
			return err
		}
		return next(f, p, s, c)
	}
}

// WriteBuffer 将负载数据写入缓存
func (t *FrameWriterBuilder) WriteBuffer(next WriteFrameHandler) WriteFrameHandler {
	return func(f int, p []byte, s IO.Stream, c *WriteContext) error {
		n, err := s.Write(p)
		if err != nil {
			return err
		}
		if n != len(p) {
			return io.ErrShortWrite
		}
		if err := s.Flush(); err != nil {
			return err
		}
		return next(f, p, s, c)
	}
}

// WriteByte1X 写入字节1，计算消息长度并写入字节流
func (t *FrameWriterBuilder) WriteByte1X(next WriteFrameHandler) WriteFrameHandler {
	return func(f int, p []byte, s IO.Stream, c *WriteContext) error {
		c._byte1 = 0
		size, extended := s.Len().Get(), make([]byte, 8)
		switch {
		case size > 0xffff:
			c._byte1 |= 0x7f
			binary.BigEndian.PutUint64(extended, uint64(size))
			extended = extended[:8]
		case size > 0x7d:
			c._byte1 |= 0x7e
			binary.BigEndian.PutUint16(extended, uint16(size))
			extended = extended[:2]
		default:
			c._byte1 |= byte(size)
			extended = extended[:0]
		}
		if err := s.WriteByte(c._byte1); err != nil {
			return err
		}
		if len(extended) > 0 {
			if err := s.WriteAsync(extended, nil).Result(); err != nil {
				return err
			}
		}
		if err := s.Flush(); err != nil {
			return err
		}
		return next(f, p, s, c)
	}
}

// WriteMaskKeyByte 为客户端时使用
func (t *FrameWriterBuilder) WriteMaskKeyByte(next WriteFrameHandler) WriteFrameHandler {
	return func(f int, p []byte, s IO.Stream, c *WriteContext) error {
		n := rand.Uint32()
		key := [4]byte{byte(n), byte(n >> 8), byte(n >> 16), byte(n >> 24)}
		if _, err := s.Write(key[:]); err != nil {
			return err
		}
		return next(f, p, s, c)
	}
}
