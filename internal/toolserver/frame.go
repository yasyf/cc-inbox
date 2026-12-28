package toolserver

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
)

var (
	errFrameTooLarge = errors.New("frame exceeds maximum size")
	errFrameEncode   = errors.New("marshal frame")
)

func readLine(r *bufio.Reader, maxBytes int) ([]byte, error) {
	var buf []byte
	exceeded := false
	for {
		chunk, err := r.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			if !exceeded {
				if len(buf)+len(chunk) > maxBytes+1 {
					exceeded = true
					buf = nil
				} else {
					buf = append(buf, chunk...)
				}
			}
			continue
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				if exceeded {
					return nil, errFrameTooLarge
				}
				if len(buf) == 0 && len(chunk) == 0 {
					return nil, io.EOF
				}
				buf = append(buf, chunk...)
				if len(buf) > maxBytes {
					return nil, errFrameTooLarge
				}
				return stripOptionalCR(buf), nil
			}
			return nil, err
		}
		if exceeded {
			return nil, errFrameTooLarge
		}
		line := chunk
		if len(buf) > 0 {
			line = append(buf, chunk...)
		} else {
			line = append([]byte(nil), chunk...)
		}
		if len(line) > 0 && line[len(line)-1] == '\n' {
			line = line[:len(line)-1]
		}
		line = stripOptionalCR(line)
		if len(line) > maxBytes {
			return nil, errFrameTooLarge
		}
		return line, nil
	}
}

func stripOptionalCR(line []byte) []byte {
	if len(line) > 0 && line[len(line)-1] == '\r' {
		return line[:len(line)-1]
	}
	return line
}

type wireTextBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type wireImageBlock struct {
	Type     string `json:"type"`
	Data     string `json:"data"`
	MIMEType string `json:"mime_type"`
}

type wireToolsProgress struct {
	V        int      `json:"v"`
	Type     string   `json:"type"`
	ID       string   `json:"id"`
	Seq      int      `json:"seq"`
	Message  string   `json:"message,omitempty"`
	Progress *float64 `json:"progress,omitempty"`
	Total    *float64 `json:"total,omitempty"`
	Content  []any    `json:"content,omitempty"`
	Details  any      `json:"details,omitempty"`
}

type wireToolsResult struct {
	V                 int        `json:"v"`
	Type              string     `json:"type"`
	ID                string     `json:"id"`
	IsError           bool       `json:"is_error"`
	Content           []any      `json:"content"`
	StructuredContent any        `json:"structured_content,omitempty"`
	Details           any        `json:"details,omitempty"`
	Error             *ToolError `json:"error,omitempty"`
	Terminate         bool       `json:"terminate,omitempty"`
	ElapsedMS         float64    `json:"elapsed_ms"`
}

func minContentBytes(blocks []ContentBlock, limit int) int {
	total := 0
	for _, b := range blocks {
		if b.Type == "image" {
			total += len(`{"type":"image","data":"","mime_type":""}`) + len(b.Data) + len(b.MIMEType)
		} else {
			total += len(`{"type":"text","text":""}`) + len(b.Text)
		}
		if limit > 0 && total > limit {
			return total
		}
	}
	return total
}

func wireContentBlocks(blocks []ContentBlock) []any {
	if blocks == nil {
		return nil
	}
	out := make([]any, len(blocks))
	for i, b := range blocks {
		if b.Type == "image" {
			out[i] = wireImageBlock{Type: "image", Data: b.Data, MIMEType: b.MIMEType}
		} else {
			out[i] = wireTextBlock{Type: "text", Text: b.Text}
		}
	}
	return out
}

func prepareFrame(msg any, maxBytes int) (any, error) {
	switch m := msg.(type) {
	case ToolsResultMessage:
		if maxBytes > 0 {
			minBytes := minContentBytes(m.Content, maxBytes)
			if m.Error != nil && minBytes <= maxBytes {
				minBytes += len(m.Error.Code) + len(m.Error.Message) + len(m.Error.Hint)
			}
			if minBytes > maxBytes {
				return nil, fmt.Errorf("%w: %d > %d", errFrameTooLarge, minBytes, maxBytes)
			}
		}
		return wireToolsResult{
			V:                 m.V,
			Type:              m.Type,
			ID:                m.ID,
			IsError:           m.IsError,
			Content:           wireContentBlocks(m.Content),
			StructuredContent: m.StructuredContent,
			Details:           m.Details,
			Error:             m.Error,
			Terminate:         m.Terminate,
			ElapsedMS:         m.ElapsedMS,
		}, nil
	case ToolsProgressMessage:
		if maxBytes > 0 {
			minBytes := len(m.Message) + minContentBytes(m.Content, maxBytes)
			if minBytes > maxBytes {
				return nil, fmt.Errorf("%w: %d > %d", errFrameTooLarge, minBytes, maxBytes)
			}
		}
		return wireToolsProgress{
			V:        m.V,
			Type:     m.Type,
			ID:       m.ID,
			Seq:      m.Seq,
			Message:  m.Message,
			Progress: m.Progress,
			Total:    m.Total,
			Content:  wireContentBlocks(m.Content),
			Details:  m.Details,
		}, nil
	default:
		return msg, nil
	}
}

func writeFrame(conn net.Conn, mu *sync.Mutex, msg any, maxBytes int, timeout time.Duration) error {
	wireMsg, err := prepareFrame(msg, maxBytes)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(wireMsg)
	if err != nil {
		return fmt.Errorf("%w: %w", errFrameEncode, err)
	}
	payload = append(payload, '\n')
	if maxBytes > 0 && len(payload) > maxBytes {
		return fmt.Errorf("%w: %d > %d", errFrameTooLarge, len(payload), maxBytes)
	}
	mu.Lock()
	defer mu.Unlock()
	if timeout > 0 {
		if err := conn.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
			return fmt.Errorf("set write deadline: %w", err)
		}
	}
	if _, err := conn.Write(payload); err != nil {
		return fmt.Errorf("write frame: %w", err)
	}
	return nil
}
