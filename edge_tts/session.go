package edge_tts

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log"
	"sync"

	"github.com/gorilla/websocket"
)

// Session 是一条可复用的 WebSocket 连接：同一条连接上可顺序发起多次合成（turn），
// 省去每次合成都重新做 TCP/TLS/WebSocket 握手的开销。
//
// Session 非并发安全：同一时刻只能有一个 Synthesize 调用在途（调用方负责独占）。
// 任意一次 Synthesize 失败（除本地参数校验外）或 context 到期都会关闭连接并标记 Closed。
type Session struct {
	base *Communicate // 保存 proxy / receiveTimeout 以及默认合成参数

	mu     sync.Mutex
	conn   *websocket.Conn
	closed bool
}

// NewSession 建立一条可复用的连接。options 中的 SetProxy / SetReceiveTimeout 用于建连，
// 其余参数（SetVoice 等）作为每次 Synthesize 未覆盖时的默认值。
func NewSession(ctx context.Context, options ...CommunicateOption) (*Session, error) {
	base := &Communicate{
		voice:          "en-US-EmmaMultilingualNeural",
		rate:           "+0%",
		volume:         "+0%",
		pitch:          "+0Hz",
		receiveTimeout: 10,
		outputFormat:   OutputFormatMP3,
	}
	for _, opt := range options {
		if err := opt(base); err != nil {
			return nil, err
		}
	}
	conn, err := base.newWebSocketConn(ctx)
	if err != nil {
		return nil, err
	}
	return &Session{base: base, conn: conn}, nil
}

// Synthesize 在已有连接上执行一次合成，把音频帧按到达顺序写入 w。
// 返回的 error 与 StreamContextTo 类似：可能为 HandshakeError（仅建连阶段）、
// NoAudioReceived、ctx.Err() 或上游/写入错误。除 NoAudioReceived 与本地参数错误外，
// 出错后会话即失效（Closed() 为 true），调用方应丢弃。
func (s *Session) Synthesize(ctx context.Context, text string, w io.Writer, options ...CommunicateOption) error {
	s.mu.Lock()
	conn := s.conn
	closed := s.closed
	s.mu.Unlock()
	if closed || conn == nil {
		return errors.New("edge_tts: session is closed")
	}

	c := &Communicate{
		text:           text,
		voice:          s.base.voice,
		rate:           s.base.rate,
		volume:         s.base.volume,
		pitch:          s.base.pitch,
		proxy:          s.base.proxy,
		receiveTimeout: s.base.receiveTimeout,
		outputFormat:   s.base.outputFormat,
	}
	for _, opt := range options {
		if err := opt(c); err != nil {
			return err // 参数错误不影响连接
		}
	}

	// ctx 结束时关闭连接（该连接继续使用已不可靠），并标记会话失效
	stop := context.AfterFunc(ctx, func() {
		_ = conn.Close()
		s.markClosed()
	})
	defer stop()

	if err := conn.WriteMessage(websocket.TextMessage, []byte(c.getCommandRequestContent())); err != nil {
		s.markClosed()
		return contextOrError(ctx, err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, []byte(c.getSSMLRequestContent())); err != nil {
		s.markClosed()
		return contextOrError(ctx, err)
	}

	var finished = make(chan struct{})
	var failed = make(chan error, 1)
	var received int64
	fail := func(err error) {
		select {
		case failed <- err:
		case <-finished:
		}
	}
	go func() {
		for {
			receivedType, receivedData, receivedErr := conn.ReadMessage()
			if receivedErr != nil {
				fail(receivedErr)
				return
			}
			switch receivedType {
			case websocket.TextMessage:
				textHeader, _, textErr := getHeadersAndData(receivedData)
				if textErr != nil {
					fail(textErr)
					return
				}
				if string(textHeader["Path"]) == "turn.end" {
					close(finished)
					return
				}
			case websocket.BinaryMessage:
				if len(receivedData) < 2 {
					fail(errors.New("we received a binary message, but it is missing the header length"))
					return
				}
				headerLength := binary.BigEndian.Uint16(receivedData[:2])
				if len(receivedData) < int(headerLength+2) {
					fail(errors.New("we received a binary message, but it is missing the audio data"))
					return
				}
				audio := receivedData[2+headerLength:]
				if len(audio) == 0 {
					continue
				}
				if _, writeErr := w.Write(audio); writeErr != nil {
					fail(writeErr)
					return
				}
				received += int64(len(audio))
			default:
				log.Println("recv:", receivedData)
			}
		}
	}()

	done := func() error {
		if received == 0 {
			return NoAudioReceived
		}
		return nil
	}

	select {
	case <-finished:
		return done()
	case errMessage := <-failed:
		s.markClosed()
		return contextOrError(ctx, errMessage)
	case <-ctx.Done():
		s.markClosed()
		select {
		case <-finished:
			return done()
		default:
			return ctx.Err()
		}
	}
}

// Closed 报告会话是否已失效。
func (s *Session) Closed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// Close 关闭连接并标记会话失效，可重复调用。
func (s *Session) Close() error {
	s.mu.Lock()
	if s.closed || s.conn == nil {
		s.closed = true
		s.mu.Unlock()
		return nil
	}
	conn := s.conn
	s.closed = true
	s.mu.Unlock()
	return conn.Close()
}

func (s *Session) markClosed() {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
}
