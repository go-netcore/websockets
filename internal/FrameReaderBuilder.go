// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

//***************************************************************************
//* websocket frame reader
//*
//* Parses one RFC 6455 frame at a time. Message-level fragmentation,
//* compression and UTF-8 validation are handled by WebSocketDuplexExchanger.
//***************************************************************************

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"strconv"
	"unicode/utf8"
)

import (
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/collection"
)

type ReadContext struct {
	_byte0      byte
	_byte1      byte
	_remaining  int64
	_fin        bool
	_ecr        bool
	_rsv1       bool
	_decompress bool
}

type ReadFrameHandler func(b *bytes.Buffer, s IO.Stream, c *ReadContext) (int, int64, bool, error)

type FrameReaderBuilder struct {
	_limit int64
	_c     collection.List[core.F11[ReadFrameHandler, ReadFrameHandler]]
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
		frameType = int(c._byte0 & 0xf)
		fin = c._fin
		switch frameType {
		case continuationFrame, TextMessage, BinaryMessage:
			n, err = b.ReadFrom(s)
		case PingMessage, PongMessage:
			if c._remaining > maxControlFramePayloadSize {
				err = newProtocolError("control frame payload exceeds 125 bytes")
				break
			}
			n, err = b.ReadFrom(s)
		case CloseMessage:
			payload := &bytes.Buffer{}
			n, err = payload.ReadFrom(s)
			if err != nil {
				break
			}
			err = parseClosePayload(payload.Bytes())
		default:
			err = newProtocolError("bad opcode " + strconv.Itoa(frameType))
		}
		if c._fin {
			c._remaining = 0
		}
		return
	}
	t._c.Reverse().ForEach(func(_ int, k core.F11[ReadFrameHandler, ReadFrameHandler]) {
		r = k(r)
	})
	return r
}

// ConsumeReader skips payload left over from a previous receive call.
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

// AnalyseByte0H validates FIN, RSV1, RSV2 and RSV3.
func (t *FrameReaderBuilder) AnalyseByte0H(next ReadFrameHandler) ReadFrameHandler {
	return func(b *bytes.Buffer, s IO.Stream, c *ReadContext) (frameType int, n int64, fin bool, err error) {
		c._byte0, err = s.ReadByte()
		if err != nil {
			return noFrame, 0, true, err
		}
		c._rsv1 = c._byte0&rsv1Bit != 0
		if c._byte0&rsv2Bit != 0 {
			return noFrame, 0, true, newProtocolError("RSV2 set")
		}
		if c._byte0&rsv3Bit != 0 {
			return noFrame, 0, true, newProtocolError("RSV3 set")
		}
		return next(b, s, c)
	}
}

// AnalyseByte0L validates opcode, FIN and RSV1 placement.
func (t *FrameReaderBuilder) AnalyseByte0L(next ReadFrameHandler) ReadFrameHandler {
	return func(b *bytes.Buffer, s IO.Stream, c *ReadContext) (frameType int, n int64, fin bool, err error) {
		frameType = int(c._byte0 & 0xf)
		final := c._byte0&finalBit != 0
		switch frameType {
		case CloseMessage, PingMessage, PongMessage:
			if !final {
				return noFrame, 0, true, newProtocolError("FIN not set on control frame")
			}
			if c._rsv1 {
				return noFrame, 0, true, newProtocolError("RSV1 set on control frame")
			}
		case TextMessage, BinaryMessage:
			if c._rsv1 {
				if !c._ecr {
					return noFrame, 0, true, newProtocolError("RSV1 set, but websocket compression is not negotiated")
				}
				c._decompress = true
			}
		case continuationFrame:
			if c._rsv1 {
				return noFrame, 0, true, newProtocolError("RSV1 set on continuation frame")
			}
		default:
			return noFrame, 0, true, newProtocolError("bad opcode " + strconv.Itoa(frameType))
		}
		c._fin = final
		return next(b, s, c)
	}
}

// AnalyseByte10 validates the MASK bit. Client-to-server frames must be masked.
func (t *FrameReaderBuilder) AnalyseByte10(next ReadFrameHandler) ReadFrameHandler {
	return func(b *bytes.Buffer, s IO.Stream, c *ReadContext) (frameType int, n int64, fin bool, err error) {
		c._byte1, err = s.ReadByte()
		if err != nil {
			return noFrame, 0, true, err
		}
		if c._byte1&maskBit == 0 {
			return noFrame, 0, true, newProtocolError("client frame is not masked")
		}
		return next(b, s, c)
	}
}

// AnalyseByte1X parses the 7-bit and extended payload lengths.
func (t *FrameReaderBuilder) AnalyseByte1X(next ReadFrameHandler) ReadFrameHandler {
	return func(b *bytes.Buffer, s IO.Stream, c *ReadContext) (frameType int, n int64, fin bool, err error) {
		c._remaining = int64(c._byte1 & 0x7f)
		var size []byte
		switch c._remaining {
		case 126:
			size, err = s.Peek(2)
			if err == nil {
				c._remaining = int64(binary.BigEndian.Uint16(size))
			}
		case 127:
			size, err = s.Peek(8)
			if err == nil {
				if size[0]&0x80 != 0 {
					return noFrame, 0, true, newProtocolError("invalid 64-bit payload length")
				}
				c._remaining = int64(binary.BigEndian.Uint64(size))
			}
		}
		if err != nil {
			return noFrame, 0, true, err
		}
		frameType = int(c._byte0 & 0xf)
		if frameType >= CloseMessage && c._remaining > maxControlFramePayloadSize {
			return noFrame, 0, true, ErrControlFrame
		}
		if c._remaining < 0 || (t._limit > 0 && c._remaining > t._limit) {
			return noFrame, 0, true, ErrMessageTooLarge
		}
		return next(b, s, c)
	}
}

// AnalyseMasker reads and validates the 4-byte client masking key.
func (t *FrameReaderBuilder) AnalyseMasker(next ReadFrameHandler) ReadFrameHandler {
	return func(b *bytes.Buffer, s IO.Stream, c *ReadContext) (frameType int, n int64, fin bool, err error) {
		key, err := s.Peek(4)
		if err != nil {
			return noFrame, 0, true, err
		}
		if len(key) != 4 {
			return noFrame, 0, true, errors.New("websocket masking key is truncated")
		}
		if _, err = s.Seek(0, int(binary.LittleEndian.Uint32(key))); err != nil {
			return noFrame, 0, true, err
		}
		s.Len().Set(c._remaining)
		return next(b, s, c)
	}
}

func parseClosePayload(payload []byte) error {
	if len(payload) == 0 {
		return &CloseError{code: Normal, text: "normal closure"}
	}
	if len(payload) == 1 {
		return newProtocolError("invalid close frame payload length")
	}
	closeCode := binary.BigEndian.Uint16(payload[:2])
	if !ValidCloseCodes[WebSocketCloseStatus(closeCode)] {
		return &CloseError{code: ProtocolError, text: "bad close code"}
	}
	text := payload[2:]
	if !utf8.Valid(text) {
		return &CloseError{code: InvalidPayloadData, text: "invalid utf8 payload in close frame"}
	}
	return &CloseError{code: uint32(closeCode), text: string(text)}
}
