package edge_tts

import (
	"errors"
	"fmt"
)

// Errors for the Edge TTS project.

// UnknownResponse error for unknown server responses
var UnknownResponse = errors.New("unknown response received from the server")

// UnexpectedResponse error for unexpected server responses
//
// This hasn't happened yet, but it's possible that the server will change its response format in the future.
var UnexpectedResponse = errors.New("unexpected response received from the server")

// NoAudioReceived error when no audio is received from the server
var NoAudioReceived = errors.New("no audio received from the server")

// WebSocketError error for WebSocket errors
var WebSocketError = errors.New("WebSocket error occurred")

// HandshakeError 表示 WebSocket 握手被服务器拒绝（非 101 响应）。
// StatusCode 为 HTTP 状态码，常见 403（时钟偏差/令牌失效）、429（限流）、5xx。
type HandshakeError struct {
	StatusCode int
	Err        error
}

func (e *HandshakeError) Error() string {
	return fmt.Sprintf("websocket handshake failed: http status %d: %v", e.StatusCode, e.Err)
}

func (e *HandshakeError) Unwrap() error {
	return e.Err
}
