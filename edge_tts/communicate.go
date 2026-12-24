package edge_tts

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

// Communicate is a struct representing communication with the service.
type Communicate struct {
	text           string
	voice          string
	rate           string
	volume         string
	pitch          string
	proxy          string
	receiveTimeout int
	outputFormat   string
}

type CommunicateOption func(*Communicate) error

// getHeadersAndData returns the headers and data from the given data.
func getHeadersAndData(data interface{}) (map[string][]byte, []byte, error) {
	var dataBytes []byte
	switch v := data.(type) {
	case string:
		dataBytes = []byte(v)
	case []byte:
		dataBytes = v
	default:
		return nil, nil, errors.New("data must be string or []byte")
	}

	headers := make(map[string][]byte)
	headerEnd := bytes.Index(dataBytes, []byte("\r\n\r\n"))
	if headerEnd == -1 {
		return nil, nil, errors.New("invalid data format: no header end")
	}

	headerLines := bytes.Split(dataBytes[:headerEnd], []byte("\r\n"))
	for _, line := range headerLines {
		parts := bytes.SplitN(line, []byte(":"), 2)
		if len(parts) != 2 {
			return nil, nil, errors.New("invalid header format")
		}
		key := string(bytes.TrimSpace(parts[0]))
		value := bytes.TrimSpace(parts[1])
		headers[key] = value
	}

	return headers, dataBytes[headerEnd+4:], nil
}

// removeIncompatibleCharacters removes incompatible characters from the string.
func removeIncompatibleCharacters(input interface{}) (string, error) {
	var str string
	switch v := input.(type) {
	case string:
		str = v
	case []byte:
		str = string(v)
	default:
		return "", errors.New("input must be string or []byte")
	}

	var cleanedStr bytes.Buffer
	for _, char := range str {
		code := int(char)
		if (0 <= code && code <= 8) || (11 <= code && code <= 12) || (14 <= code && code <= 31) {
			cleanedStr.WriteRune(' ')
		} else {
			cleanedStr.WriteRune(char)
		}
	}

	return cleanedStr.String(), nil
}

// connectID generates a UUID without dashes.
func connectID() string {
	u := uuid.New()
	return strings.ReplaceAll(u.String(), "-", "")
}

// splitTextByByteLength splits a string into a list of strings of a given byte length
// while attempting to keep words together.
func splitTextByByteLength(text []byte, byteLength int) [][]byte {
	var result [][]byte

	if byteLength <= 0 {
		panic("byteLength must be greater than 0")
	}

	for len(text) > byteLength {
		// Find the last space in the string within the byte length
		splitAt := byteLength
		for i := byteLength; i > 0; i-- {
			if utf8.RuneStart(text[i]) {
				splitAt = i
				break
			}
		}

		// Verify all & are terminated with a ;
		for bytes.Contains(text[:splitAt], []byte("&")) {
			ampersandIndex := bytes.LastIndex(text[:splitAt], []byte("&"))
			if bytes.Index(text[ampersandIndex:splitAt], []byte(";")) != -1 {
				break
			}

			splitAt = ampersandIndex - 1
			if splitAt < 0 {
				panic("Maximum byte length is too small or invalid text")
			}
			if splitAt == 0 {
				break
			}
		}

		// Append the string to the list
		newText := bytes.TrimSpace(text[:splitAt])
		if len(newText) > 0 {
			result = append(result, newText)
		}

		text = text[splitAt:]
	}

	newText := bytes.TrimSpace(text)
	if len(newText) > 0 {
		result = append(result, newText)
	}

	return result
}

// mkSSML creates an SSML string from the given parameters.
func mkSSML(text string, voice string, rate string, volume string, pitch string) string {
	ssml := fmt.Sprintf(
		"<speak version='1.0' xmlns='http://www.w3.org/2001/10/synthesis' xml:lang='en-US'>"+
			"<voice name='%s'><prosody pitch='%s' rate='%s' volume='%s'>%s</prosody></voice></speak>", voice, pitch, rate, volume, text)
	return ssml
}

// dateToString returns a JavaScript-style date string.
func dateToString() string {
	utcTime := time.Now().UTC()
	timeString := utcTime.Format("Mon Jan 02 2006 15:04:05 GMT+0000 (Coordinated Universal Time)")
	return timeString
}

// ssmlHeadersPlusData returns the headers and data to be used in the request.
func ssmlHeadersPlusData(requestID string, timestamp string, ssml string) string {
	headersAndData := fmt.Sprintf(
		"X-RequestId:%s\r\n"+
			"Content-Type:application/ssml+xml\r\n"+
			"X-Timestamp:%sZ\r\n"+
			"Path:ssml\r\n\r\n"+
			"%s",
		requestID, timestamp, ssml)
	return headersAndData
}

// calcMaxMesgSize calculates the maximum message size for the given voice, rate, and volume.
func calcMaxMesgSize(voice string, rate string, volume string, pitch string) int {
	websocketMaxSize := 1 << 16
	// Calculate overhead per message
	overheadPerMessage := len(ssmlHeadersPlusData(connectID(), dateToString(), mkSSML("", voice, rate, volume, pitch))) + 50 // margin of error
	return websocketMaxSize - overheadPerMessage
}

// ValidateStringParam validates the given string parameter based on type and pattern.
func ValidateStringParam(paramName, paramValue, pattern string) (string, error) {
	if len(paramValue) == 0 {
		return "", errors.New(fmt.Sprintf("%s不能为空", paramName))
	}
	match, err := regexp.MatchString(pattern, paramValue)
	if err != nil {
		return "", err
	}
	if !match {
		return "", errors.New(fmt.Sprintf("%s不符合模式%s", paramName, pattern))
	}
	return paramValue, nil
}

// NewCommunicate initializes the Communicate struct.
func NewCommunicate(text string, options ...CommunicateOption) (*Communicate, error) {
	c := &Communicate{
		text:           text,
		voice:          "en-US-EmmaMultilingualNeural",
		rate:           "+0%",
		volume:         "+0%",
		pitch:          "+0Hz",
		proxy:          "",
		receiveTimeout: 10,
		outputFormat:   OutputFormatMP3,
	}

	for _, option := range options {
		err := option(c)
		if err != nil {
			return nil, err
		}
	}

	return c, nil
}

// SetVoice sets the voice for communication.
func SetVoice(voice string) CommunicateOption {
	return func(c *Communicate) error {
		//var err error
		//c.voice, err = ValidateStringParam("voice", voice, `^Microsoft Server Speech Text to Speech Voice \(.+,.+\)$`)
		//return err
		c.voice = voice
		return nil
	}
}

// SetRate sets the rate for communication.
func SetRate(rate string) CommunicateOption {
	return func(c *Communicate) error {
		var err error
		c.rate, err = ValidateStringParam("rate", rate, `^[+-]\d+%$`)
		return err
	}
}

// SetVolume sets the volume for communication.
func SetVolume(volume string) CommunicateOption {
	return func(c *Communicate) error {
		var err error
		c.volume, err = ValidateStringParam("volume", volume, `^[+-]\d+%$`)
		return err
	}
}

// SetPitch sets the pitch for communication.
func SetPitch(pitch string) CommunicateOption {
	return func(c *Communicate) error {
		var err error
		c.pitch, err = ValidateStringParam("pitch", pitch, `^[+-]\d+(Hz|%)$`)
		return err
	}
}

// SetProxy sets the proxy for communication.
func SetProxy(proxy string) CommunicateOption {
	return func(c *Communicate) error {
		c.proxy = proxy
		return nil
	}
}

// SetReceiveTimeout sets the receive timeout for communication.
func SetReceiveTimeout(receiveTimeout int) CommunicateOption {
	return func(c *Communicate) error {
		c.receiveTimeout = receiveTimeout
		return nil
	}
}

func (c *Communicate) newWebSocketConn(ctx context.Context) (*websocket.Conn, error) {
	dialer := &websocket.Dialer{
		Proxy:             http.ProxyFromEnvironment,
		HandshakeTimeout:  45 * time.Second,
		EnableCompression: true,
	}

	if len(c.proxy) > 0 {
		proxyURL, err := url.Parse(c.proxy)
		if err != nil {
			return nil, err
		}
		dialer.Proxy = http.ProxyURL(proxyURL)
	}

	header := http.Header{}
	for k, v := range WSS_HEADERS {
		header.Set(k, v)
	}
	// 携带随机 muid Cookie
	muid := make([]byte, 16)
	if _, err := rand.Read(muid); err == nil {
		header.Set("Cookie", fmt.Sprintf("muid=%s;", strings.ToUpper(hex.EncodeToString(muid))))
	}

	dialCtx, dialContextCancel := context.WithTimeout(ctx, time.Duration(c.receiveTimeout)*time.Second)
	defer func() {
		dialContextCancel()
	}()

	reqUrl := fmt.Sprintf("%s&Sec-MS-GEC=%s&Sec-MS-GEC-Version=%s&ConnectionId=%s", WSS_URL, GenerateSecMSGec(), SEC_MS_GEC_VERSION, connectID())
	conn, resp, err := dialer.DialContext(dialCtx, reqUrl, header)
	if err != nil {
		if resp != nil {
			// 握手失败时响应仍带 Date 头，可用于校正本机时钟偏差（Sec-MS-GEC 校验依赖时钟）
			_ = HandleClientResponseError(resp)
			if resp.Body != nil {
				_ = resp.Body.Close()
			}
			return nil, &HandshakeError{StatusCode: resp.StatusCode, Err: err}
		}
		return nil, err
	}

	return conn, nil
}

func (c *Communicate) Stream() ([]byte, error) {
	return c.StreamContext(context.Background())
}

// StreamContext 与 Stream 相同，但遵守 ctx 的取消与截止时间；ctx 到期时关闭连接并返回 ctx.Err()。
func (c *Communicate) StreamContext(ctx context.Context) ([]byte, error) {
	var buf bytes.Buffer
	if err := c.StreamContextTo(ctx, &buf); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// StreamContextTo 与 StreamContext 相同，但把音频数据按到达顺序写入 w，而不是整体返回。
// w 的写入错误会中止合成并原样返回；ctx 到期时关闭连接并返回 ctx.Err()。
func (c *Communicate) StreamContextTo(ctx context.Context, w io.Writer) error {
	conn, err := c.newWebSocketConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	// ctx 结束时主动关闭连接，让阻塞中的 ReadMessage / WriteMessage 立即返回
	stop := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stop()

	var finished = make(chan struct{})
	// 带缓冲，避免 reader goroutine 在接收方已返回（如写失败、ctx 到期）时永久阻塞
	var failed = make(chan error, 1)
	var received int64
	fail := func(err error) {
		select {
		case failed <- err:
		case <-ctx.Done():
		}
	}
	go func() {
		for {
			receivedType, receivedData, receivedErr := conn.ReadMessage()
			if receivedErr != nil { //已经断开链接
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

	err = conn.WriteMessage(websocket.TextMessage, []byte(c.getCommandRequestContent()))
	if err != nil {
		return contextOrError(ctx, err)
	}

	err = conn.WriteMessage(websocket.TextMessage, []byte(c.getSSMLRequestContent()))
	if err != nil {
		return contextOrError(ctx, err)
	}

	done := func() error {
		if received == 0 {
			// 部分已下线语音会静默返回空音频，显式报错而非静默成功
			return NoAudioReceived
		}
		return nil
	}

	select {
	case <-finished:
		return done()
	case errMessage := <-failed:
		return contextOrError(ctx, errMessage)
	case <-ctx.Done():
		// ctx 到期与合成完成可能同时发生，优先交付已完成的结果
		select {
		case <-finished:
			return done()
		default:
			return ctx.Err()
		}
	}
}

func contextOrError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return err
}

func (c *Communicate) getCommandRequestContent() string {
	var builder strings.Builder

	// 拼接X-Timestamp部分
	fmt.Fprintf(&builder, "X-Timestamp:%s\r\n", dateToString())

	// 拼接Content-Type部分
	builder.WriteString("Content-Type:application/json; charset=utf-8\r\n")

	// 拼接Path部分
	builder.WriteString("Path:speech.config\r\n\r\n")

	// 拼接JSON部分
	edgeFormat := edgeOutputFormats[c.outputFormat]
	builder.WriteString(`{"context":{"synthesis":{"audio":{"metadataoptions":{`)
	builder.WriteString(`"sentenceBoundaryEnabled":"false","wordBoundaryEnabled":"true"},`)
	fmt.Fprintf(&builder, `"outputFormat":"%s"`, edgeFormat)
	builder.WriteString("}}}}\r\n")

	return builder.String()
}

func (c *Communicate) getSSMLRequestContent() string {
	return ssmlHeadersPlusData(
		connectID(),
		dateToString(),
		mkSSML(c.text, c.voice, c.rate, c.volume, c.pitch),
	)
}
