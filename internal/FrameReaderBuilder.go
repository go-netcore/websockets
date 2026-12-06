// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

//***************************************************************************
//* websocket帧读取器
//*
//* Create by 18lii 2025-5-15
//*
//* Description:
//* 解析/读取websocket消息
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
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"github.com/go-netcore/core"
	"io"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"
)

import (
	"github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/collection"
)

const end   = "\x00\x00\xff\xff\x01\x00\x00\xff\xff"															//0-3字节为RFC规定，4-8字节用于避免不可控的EOF
var (
	frp = sync.Pool{ New: func() any { return flate.NewReader(nil) } }
	_errNormalClose		= &CloseError{ code: Normal, text: "normal closure"}
)
type ReadContext struct {
	_byte0			byte																								//帧头第0字节
	_byte1			byte
	_len			[]byte																								//len = 127时的消息长度
	_remaining		int64
	_fin			bool
	_ecr			bool																								//是否允许压缩数据
	_decompress		bool
}

type ReadFrameHandler func(b *bytes.Buffer, s IO.Stream, c *ReadContext) (int, int64, bool, error)

type FrameReaderBuilder struct {
	_take			int64
	_limit			int64
	_c				collection.List[core.F11[ReadFrameHandler, ReadFrameHandler]]
}

func (t *FrameReaderBuilder) Ctor() {}

func (t *FrameReaderBuilder) Ctor_(size int64) {
	t._limit = size
}

func (t *FrameReaderBuilder) Add(handler core.F11[ReadFrameHandler, ReadFrameHandler]) {
	t._c.Add(handler)
}

func (t *FrameReaderBuilder) Build() ReadFrameHandler {
	r := func(b *bytes.Buffer, s IO.Stream, c *ReadContext) (frameType int, n int64, fin bool, err error) {
		frameType = int(c._byte0&0xf)
		fin = c._fin
		if c._decompress {
			r := frp.Get().(io.ReadCloser)
			r.(flate.Resetter).Reset(io.MultiReader(s, strings.NewReader(end)), nil)
			s = &decompressor{ rw: s, fr: r }
		}
		switch {
		case frameType == continuationFrame, frameType == TextMessage, frameType == BinaryMessage:						//消息帧
			n, err = b.ReadFrom(s)
		case frameType == PingMessage, frameType == PongMessage:														//心跳帧
			if c._remaining > maxControlFramePayloadSize {
				err = ErrControlFrame
			}
			n, err = b.ReadFrom(s)
		case frameType == CloseMessage:																					//关闭帧
			closeCode := Empty
			if b.Len() >= 2 {
				closeCode = binary.BigEndian.Uint32(b.Bytes())
				if !websockets.ValidCloseCodes[WebSocketCloseStatus(closeCode)] {
					err = ErrBadCloseCode
				} else {
					closeText := string(b.Bytes()[2:])
					if !utf8.ValidString(closeText) {
						err = ErrInvalidClosePayload
					} else {
						err = &CloseError{code: closeCode, text: closeText}
					}
				}
			} else {
				err = _errNormalClose
			}
		default:
			err = _errFrameType
		}
		if c._fin {
			t._take = 0
		}
		c._remaining = s.Len().Get()
		return
	}
	t._c.Reverse().ForEach(func(_ int, k core.F11[ReadFrameHandler, ReadFrameHandler]) {
		r = k(r)
	})
	return r
}

// ConsumeReader 跳过上一次接收的消息帧残留的部分
func (t *FrameReaderBuilder) ConsumeReader(next ReadFrameHandler) ReadFrameHandler {
	return func(b *bytes.Buffer, s IO.Stream, c *ReadContext) (frameType int, n int64, fin bool, err error) {
		if c._remaining > 0 {
			if _, err = io.CopyN(io.Discard, s, c._remaining); err != nil {
				return noFrame, 0, true, err
			}
			c._remaining = 0
		}
		return next(b, s, c)
	}
}
// AnalyseByte0H 分析第1字节高4位FIN,RSV1,RSV2,RSV3
func (t *FrameReaderBuilder) AnalyseByte0H(next ReadFrameHandler) ReadFrameHandler {
	return func(b *bytes.Buffer, s IO.Stream, c *ReadContext) (frameType int, n int64, fin bool, err error) {
		c._byte0, err = s.ReadByte()
		c._decompress = c._byte0&rsv1Bit != 0
		if c._decompress && !c._ecr {
			return noFrame, 0, true, errors.New("RSV1 set, but websocket not support compression")
		}
		if c._byte0&rsv2Bit != 0 {
			return noFrame, 0, true, errors.New("RSV2 set")
		}
		if c._byte0&rsv3Bit != 0 {
			return noFrame, 0, true, errors.New("RSV3 set")
		}
		if err != nil { return noFrame, 0, true, err }
		return next(b, s, c)
	}
}
// AnalyseByte0L 分析第1字节低4位OPCODE，验证frame type
func (t *FrameReaderBuilder) AnalyseByte0L(next ReadFrameHandler) ReadFrameHandler {
	return func(b *bytes.Buffer, s IO.Stream, c *ReadContext) (frameType int, n int64, fin bool, err error) {
		frameType = int(c._byte0 & 0xf)
		final := c._byte0&finalBit != 0
		switch frameType {
		case CloseMessage, PingMessage, PongMessage:
			if !final {
				return noFrame, 0, true, errors.New("FIN not set on control")
			}
		case TextMessage, BinaryMessage:
			if c._fin {
				return noFrame, 0, true, errors.New("data before FIN")
			}
		case continuationFrame:
			if c._fin {
				return noFrame, 0, true, errors.New("continuation after FIN")
			}
		default:
			return noFrame, 0, true, errors.New("bad opcode "+strconv.Itoa(frameType))
		}
		c._fin = final
		return next(b, s, c)
	}
}
// AnalyseByte10 分析第1字节第0位MASK标志
func (t *FrameReaderBuilder) AnalyseByte10(next ReadFrameHandler) ReadFrameHandler {
	return func(b *bytes.Buffer, s IO.Stream, c *ReadContext) (frameType int, n int64, fin bool, err error) {
		c._byte1, err = s.ReadByte()
		if c._byte1&maskBit == 0 {
			return noFrame, 0, true, errors.New("bad mask")
		}
		if err != nil {
			return noFrame, 0, true, err
		}
		return next(b, s, c)
	}
}
// AnalyseByte1X 分析分析第1字节1~7位LEN并设置读取长度
func (t *FrameReaderBuilder) AnalyseByte1X(next ReadFrameHandler) ReadFrameHandler {
	return func(b *bytes.Buffer, s IO.Stream, c *ReadContext) (frameType int, n int64, fin bool, err error) {
		c._remaining = int64(c._byte1 & 0x7f)
		if c._remaining < 0 {
			return noFrame, 0, true, ErrReadLimit
		}
		var size []byte
		switch c._remaining {
		case 126:
			size, err = s.Peek(2)
			c._remaining = int64(binary.BigEndian.Uint16(size))
		case 127:
			size, err = s.Peek(8)
			c._remaining = int64(binary.BigEndian.Uint64(size))
		}
		if err != nil { return noFrame, 0, true, err }
		if c._remaining < 0 || (t._limit > 0 && c._remaining > t._limit) {
			return noFrame, 0, true, errors.New("websocket read limit exceeded")
		}
		return next(b, s, c)
	}
}
// AnalyseMasker 分析分析第2或第4或第10字节之后的4个字节MaskKey
func (t *FrameReaderBuilder) AnalyseMasker(next ReadFrameHandler) ReadFrameHandler {
	return func(b *bytes.Buffer, s IO.Stream, c *ReadContext) (frameType int, n int64, fin bool, err error) {
		var key []byte
		key, err = s.Peek(4)
		if err != nil {
			return noFrame, 0, true, err
		}
		s.Seek(0, int(binary.LittleEndian.Uint32(key)))
		s.Len().Set(c._remaining)
		return next(b, s, c)
	}
}



