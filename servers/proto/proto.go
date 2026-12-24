package proto

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
)

const maxFrameSize = 10 * 1024 * 1024 // 10MB 上限，按需调整

// Encode 将消息编码为 [4字节小端长度][消息体]
func Encode(message string) ([]byte, error) {
	body := []byte(message)
	if len(body) > maxFrameSize {
		return nil, fmt.Errorf("message too large: %d", len(body))
	}

	var pkg bytes.Buffer
	pkg.Grow(4 + len(body))

	if err := binary.Write(&pkg, binary.LittleEndian, int32(len(body))); err != nil {
		return nil, err
	}
	if _, err := pkg.Write(body); err != nil {
		return nil, err
	}
	return pkg.Bytes(), nil
}

// Decode 从带缓冲的流中完整读取一条消息（阻塞直到凑够一帧或出错）
func Decode(reader *bufio.Reader) (string, error) {
	var header [4]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil {
		return "", err
	}

	length := int32(binary.LittleEndian.Uint32(header[:]))
	if length < 0 || length > maxFrameSize {
		return "", fmt.Errorf("invalid frame length: %d", length)
	}
	if length == 0 {
		return "", nil
	}

	body := make([]byte, length)
	if _, err := io.ReadFull(reader, body); err != nil {
		return "", err
	}
	return string(body), nil
}
