package pulseproto

import (
	"encoding/binary"
	"errors"
)

const HeaderSize = 4 + 2 + 2 + 8

const (
	Version1 uint16 = 1
)

var (
	ErrNeedMore      = errors.New("need more bytes")
	ErrInvalidLength = errors.New("invalid length")
)

type Type uint16

type Event struct {
	Version uint16
	Type    Type
	TimeNS  int64
	Payload []byte
}

// AppendFrame appends the encoded frame for e to dst and returns the result.
// Length is the payload length in bytes.
func AppendFrame(dst []byte, e Event) []byte {
	currentLen := len(dst)
	payloadLen := len(e.Payload)

	totalLen := currentLen + HeaderSize + payloadLen

	if cap(dst) < totalLen {
		newDst := make([]byte, totalLen)
		copy(newDst, dst)
		dst = newDst
	} else {
		dst = dst[:totalLen]
	}

	binary.BigEndian.PutUint32(dst[currentLen:currentLen+4], uint32(payloadLen))
	binary.BigEndian.PutUint16(dst[currentLen+4:currentLen+6], e.Version)
	binary.BigEndian.PutUint16(dst[currentLen+6:currentLen+8], uint16(e.Type))
	binary.BigEndian.PutUint64(dst[currentLen+8:currentLen+16], uint64(e.TimeNS))

	copy(dst[currentLen+16:], e.Payload)

	return dst
}

type Frame struct {
	Version uint16
	Type    Type
	TimeNS  int64
	Payload []byte
}

// DecodeFrame decodes a single frame from src.
// Returns the frame, bytes consumed, and an error.
func DecodeFrame(src []byte, maxPayload uint32) (Frame, int, error) {
	if len(src) < HeaderSize {
		return Frame{}, 0, ErrNeedMore
	}

	payloadLen := binary.BigEndian.Uint32(src[0:4])
	if maxPayload > 0 && payloadLen > maxPayload {
		return Frame{}, 0, ErrInvalidLength
	}

	frameLen := HeaderSize + int(payloadLen)
	if payloadLen > 0 && frameLen < HeaderSize {
		return Frame{}, 0, ErrInvalidLength
	}

	if len(src) < frameLen {
		return Frame{}, 0, ErrNeedMore
	}

	frame := Frame{
		Version: binary.BigEndian.Uint16(src[4:6]),
		Type:    Type(binary.BigEndian.Uint16(src[6:8])),
		TimeNS:  int64(binary.BigEndian.Uint64(src[8:16])),
		Payload: src[16:frameLen],
	}

	return frame, frameLen, nil
}
