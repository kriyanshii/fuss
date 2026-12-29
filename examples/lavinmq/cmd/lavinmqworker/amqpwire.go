package main

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"time"
)

const (
	frameMethod    = 1
	frameHeader    = 2
	frameBody      = 3
	frameHeartbeat = 8
	frameEnd       = 0xCE

	classConnection = 10
	classChannel    = 20
	classQueue      = 50
	classBasic      = 60
	classConfirm    = 85

	methodStart      = 10
	methodStartOk    = 11
	methodTune       = 30
	methodTuneOk     = 31
	methodOpen       = 40
	methodOpenOk     = 41
	methodClose      = 50
	methodCloseOk    = 51
	methodBlocked    = 60
	methodOpenChan   = 10
	methodOpenChanOk = 11
	methodCloseChan  = 40

	methodDeclare   = 10
	methodDeclareOk = 11
	methodPublish   = 40
	methodGet       = 70
	methodGetOk     = 71
	methodGetEmpty  = 72
	methodAck       = 80
	methodNack      = 120
	methodSelect    = 10
	methodSelectOk  = 11

	defaultFrameMax = 131072
	maxBodyBytes    = 8 << 20
)

var (
	errAMQPClosed  = errors.New("amqp connection closed")
	errAMQPTimeout = errors.New("amqp deadline exceeded")
	errAMQPNack    = errors.New("amqp basic.nack")
)

type amqpConn struct {
	conn     net.Conn
	r        *bufio.Reader
	frameMax uint32
	nextTag  uint64
}

type amqpFrame struct {
	typ     byte
	channel uint16
	payload []byte
}

type amqpDelivery struct {
	Tag   uint64
	Body  []byte
	Empty bool
}

func dialAMQP(addr, user, pass, vhost string, timeout time.Duration) (*amqpConn, error) {
	d := net.Dialer{Timeout: timeout}
	c, err := d.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	ac := &amqpConn{conn: c, r: bufio.NewReaderSize(c, 64*1024), frameMax: defaultFrameMax, nextTag: 1}
	if err := ac.handshake(user, pass, vhost, timeout); err != nil {
		_ = c.Close()
		return nil, err
	}
	return ac, nil
}

func (c *amqpConn) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	err := c.conn.Close()
	c.conn = nil
	return err
}

func (c *amqpConn) setDeadline(timeout time.Duration) error {
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	return c.conn.SetDeadline(time.Now().Add(timeout))
}

func (c *amqpConn) handshake(user, pass, vhost string, timeout time.Duration) error {
	if err := c.setDeadline(timeout); err != nil {
		return err
	}
	if _, err := c.conn.Write([]byte{'A', 'M', 'Q', 'P', 0, 0, 9, 1}); err != nil {
		return err
	}
	fr, err := c.readMethod()
	if err != nil {
		return err
	}
	class, method, args, err := parseMethod(fr)
	if err != nil {
		return err
	}
	if class != classConnection || method != methodStart {
		return fmt.Errorf("want connection.start, got %d.%d", class, method)
	}
	if len(args) < 2 {
		return errors.New("short connection.start")
	}
	if err := c.writeMethod(0, classConnection, methodStartOk, startOkArgs(user, pass)); err != nil {
		return err
	}
	fr, err = c.readMethod()
	if err != nil {
		return err
	}
	class, method, args, err = parseMethod(fr)
	if err != nil {
		return err
	}
	if class != classConnection || method != methodTune {
		return fmt.Errorf("want connection.tune, got %d.%d", class, method)
	}
	channelMax := uint16(0)
	heartbeat := uint16(0)
	if len(args) >= 8 {
		channelMax = binary.BigEndian.Uint16(args[0:2])
		if max := binary.BigEndian.Uint32(args[2:6]); max > 0 {
			c.frameMax = max
		}
		heartbeat = binary.BigEndian.Uint16(args[6:8])
	}
	if err := c.writeMethod(0, classConnection, methodTuneOk, tuneOkArgs(channelMax, c.frameMax, heartbeat)); err != nil {
		return err
	}
	if err := c.writeMethod(0, classConnection, methodOpen, openArgs(vhost)); err != nil {
		return err
	}
	fr, err = c.readMethod()
	if err != nil {
		return err
	}
	class, method, _, err = parseMethod(fr)
	if err != nil {
		return err
	}
	if class != classConnection || method != methodOpenOk {
		return fmt.Errorf("want connection.open-ok, got %d.%d", class, method)
	}
	if err := c.writeMethod(1, classChannel, methodOpenChan, []byte{0}); err != nil {
		return err
	}
	fr, err = c.readMethod()
	if err != nil {
		return err
	}
	class, method, _, err = parseMethod(fr)
	if err != nil {
		return err
	}
	if class != classChannel || method != methodOpenChanOk {
		return fmt.Errorf("want channel.open-ok, got %d.%d", class, method)
	}
	if err := c.writeMethod(1, classConfirm, methodSelect, []byte{0}); err != nil {
		return err
	}
	fr, err = c.readMethod()
	if err != nil {
		return err
	}
	class, method, _, err = parseMethod(fr)
	if err != nil {
		return err
	}
	if class != classConfirm || method != methodSelectOk {
		return fmt.Errorf("want confirm.select-ok, got %d.%d", class, method)
	}
	return nil
}

func (c *amqpConn) declareQueue(name string, timeout time.Duration) error {
	if err := c.setDeadline(timeout); err != nil {
		return err
	}
	args := declareArgs(name)
	if err := c.writeMethod(1, classQueue, methodDeclare, args); err != nil {
		return err
	}
	fr, err := c.readMethod()
	if err != nil {
		return err
	}
	class, method, _, err := parseMethod(fr)
	if err != nil {
		return err
	}
	if class != classQueue || method != methodDeclareOk {
		return fmt.Errorf("want queue.declare-ok, got %d.%d", class, method)
	}
	return nil
}

func (c *amqpConn) publishConfirm(queue string, body []byte, timeout time.Duration) error {
	if err := c.setDeadline(timeout); err != nil {
		return err
	}
	tag := c.nextTag
	c.nextTag++
	if err := c.writeMethod(1, classBasic, methodPublish, publishArgs(queue)); err != nil {
		return err
	}
	if err := c.writeHeader(1, uint64(len(body))); err != nil {
		return err
	}
	if err := c.writeBody(1, body); err != nil {
		return err
	}
	for {
		fr, err := c.readMethod()
		if err != nil {
			return err
		}
		class, method, args, err := parseMethod(fr)
		if err != nil {
			return err
		}
		if class == classChannel && method == methodCloseChan {
			_ = c.writeMethod(1, classChannel, methodCloseOk, nil)
			return errAMQPClosed
		}
		if class == classConnection && method == methodBlocked {
			return fmt.Errorf("amqp connection.blocked")
		}
		if class != classBasic {
			return fmt.Errorf("unexpected method %d.%d while waiting for publisher confirm", class, method)
		}
		switch method {
		case methodAck:
			if confirmMatches(args, tag) {
				return nil
			}
		case methodNack:
			if confirmMatches(args, tag) {
				return errAMQPNack
			}
		default:
			return fmt.Errorf("unexpected basic.%d while waiting for publisher confirm", method)
		}
	}
}

func (c *amqpConn) get(queue string, timeout time.Duration) (amqpDelivery, error) {
	if err := c.setDeadline(timeout); err != nil {
		return amqpDelivery{}, err
	}
	if err := c.writeMethod(1, classBasic, methodGet, getArgs(queue, false)); err != nil {
		return amqpDelivery{}, err
	}
	fr, err := c.readMethod()
	if err != nil {
		return amqpDelivery{}, err
	}
	class, method, args, err := parseMethod(fr)
	if err != nil {
		return amqpDelivery{}, err
	}
	if class != classBasic {
		return amqpDelivery{}, fmt.Errorf("want basic.get reply, got %d.%d", class, method)
	}
	if method == methodGetEmpty {
		return amqpDelivery{Empty: true}, nil
	}
	if method != methodGetOk {
		return amqpDelivery{}, fmt.Errorf("want basic.get-ok, got %d.%d", class, method)
	}
	if len(args) < 8 {
		return amqpDelivery{}, errors.New("short basic.get-ok")
	}
	tag := binary.BigEndian.Uint64(args[:8])
	body, err := c.readContent()
	if err != nil {
		return amqpDelivery{}, err
	}
	return amqpDelivery{Tag: tag, Body: body}, nil
}

func (c *amqpConn) nackRequeue(tag uint64, timeout time.Duration) error {
	if err := c.setDeadline(timeout); err != nil {
		return err
	}
	args := make([]byte, 9)
	binary.BigEndian.PutUint64(args[:8], tag)
	args[8] = 0x02 // requeue
	return c.writeMethod(1, classBasic, methodNack, args)
}

func confirmMatches(args []byte, tag uint64) bool {
	if len(args) < 8 {
		return false
	}
	got := binary.BigEndian.Uint64(args[:8])
	multiple := len(args) > 8 && args[8]&1 == 1
	if multiple && got == 0 {
		return true
	}
	return got == tag || (multiple && got >= tag)
}

func (c *amqpConn) readContent() ([]byte, error) {
	fr, err := c.readContentFrame()
	if err != nil {
		return nil, err
	}
	if fr.typ != frameHeader || len(fr.payload) < 12 {
		return nil, errors.New("want content header")
	}
	size := binary.BigEndian.Uint64(fr.payload[4:12])
	if size > maxBodyBytes {
		return nil, fmt.Errorf("body too large: %d", size)
	}
	var body []byte
	for uint64(len(body)) < size {
		fr, err = c.readContentFrame()
		if err != nil {
			return nil, err
		}
		if fr.typ != frameBody {
			return nil, errors.New("want content body")
		}
		body = append(body, fr.payload...)
	}
	if uint64(len(body)) != size {
		return nil, errors.New("content size mismatch")
	}
	return body, nil
}

func (c *amqpConn) readMethod() (amqpFrame, error) {
	for {
		fr, err := c.readFrame()
		if err != nil {
			return amqpFrame{}, err
		}
		if fr.typ == frameHeartbeat {
			_ = c.writeHeartbeat()
			continue
		}
		if fr.typ != frameMethod {
			return amqpFrame{}, fmt.Errorf("want method frame, got type %d", fr.typ)
		}
		class, method, _, err := parseMethod(fr)
		if err != nil {
			return amqpFrame{}, err
		}
		if class == classConnection && method == methodClose {
			_ = c.writeMethod(0, classConnection, methodCloseOk, nil)
			return amqpFrame{}, errAMQPClosed
		}
		return fr, nil
	}
}

func (c *amqpConn) readContentFrame() (amqpFrame, error) {
	for {
		fr, err := c.readFrame()
		if err != nil {
			return amqpFrame{}, err
		}
		if fr.typ == frameHeartbeat {
			_ = c.writeHeartbeat()
			continue
		}
		if fr.typ == frameMethod {
			class, method, _, err := parseMethod(fr)
			if err != nil {
				return amqpFrame{}, err
			}
			if class == classConnection && method == methodClose {
				_ = c.writeMethod(0, classConnection, methodCloseOk, nil)
				return amqpFrame{}, errAMQPClosed
			}
			if class == classChannel && method == methodCloseChan {
				_ = c.writeMethod(fr.channel, classChannel, methodCloseOk, nil)
				return amqpFrame{}, errAMQPClosed
			}
			return amqpFrame{}, fmt.Errorf("unexpected method %d.%d during content", class, method)
		}
		return fr, nil
	}
}

func (c *amqpConn) readFrame() (amqpFrame, error) {
	var hdr [7]byte
	if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
		return amqpFrame{}, mapIOErr(err)
	}
	size := binary.BigEndian.Uint32(hdr[3:7])
	if size > c.frameMax && c.frameMax > 0 {
		return amqpFrame{}, fmt.Errorf("frame too large: %d", size)
	}
	payload := make([]byte, size)
	if _, err := io.ReadFull(c.r, payload); err != nil {
		return amqpFrame{}, mapIOErr(err)
	}
	end, err := c.r.ReadByte()
	if err != nil {
		return amqpFrame{}, mapIOErr(err)
	}
	if end != frameEnd {
		return amqpFrame{}, errors.New("bad frame end")
	}
	return amqpFrame{typ: hdr[0], channel: binary.BigEndian.Uint16(hdr[1:3]), payload: payload}, nil
}

func (c *amqpConn) writeMethod(channel, class, method uint16, args []byte) error {
	payload := make([]byte, 4+len(args))
	binary.BigEndian.PutUint16(payload[0:2], class)
	binary.BigEndian.PutUint16(payload[2:4], method)
	copy(payload[4:], args)
	return c.writeFrame(frameMethod, channel, payload)
}

func (c *amqpConn) writeHeader(channel uint16, bodySize uint64) error {
	payload := make([]byte, 14)
	binary.BigEndian.PutUint16(payload[0:2], classBasic)
	binary.BigEndian.PutUint16(payload[2:4], 0)
	binary.BigEndian.PutUint64(payload[4:12], bodySize)
	binary.BigEndian.PutUint16(payload[12:14], 0x1000) // delivery-mode present
	payload = append(payload, 2)                       // persistent
	return c.writeFrame(frameHeader, channel, payload)
}

func (c *amqpConn) writeBody(channel uint16, body []byte) error {
	max := int(c.frameMax)
	if max <= 8 {
		max = defaultFrameMax
	}
	chunk := max - 8
	if chunk < 1 {
		chunk = 1
	}
	for len(body) > 0 {
		n := len(body)
		if n > chunk {
			n = chunk
		}
		if err := c.writeFrame(frameBody, channel, body[:n]); err != nil {
			return err
		}
		body = body[n:]
	}
	if len(body) == 0 {
		return nil
	}
	return nil
}

func (c *amqpConn) writeHeartbeat() error {
	return c.writeFrame(frameHeartbeat, 0, nil)
}

func (c *amqpConn) writeFrame(typ byte, channel uint16, payload []byte) error {
	buf := make([]byte, 8+len(payload))
	buf[0] = typ
	binary.BigEndian.PutUint16(buf[1:3], channel)
	binary.BigEndian.PutUint32(buf[3:7], uint32(len(payload)))
	copy(buf[7:], payload)
	buf[7+len(payload)] = frameEnd
	_, err := c.conn.Write(buf)
	return mapIOErr(err)
}

func parseMethod(fr amqpFrame) (uint16, uint16, []byte, error) {
	if fr.typ != frameMethod || len(fr.payload) < 4 {
		return 0, 0, nil, errors.New("short method frame")
	}
	return binary.BigEndian.Uint16(fr.payload[0:2]), binary.BigEndian.Uint16(fr.payload[2:4]), fr.payload[4:], nil
}

func startOkArgs(user, pass string) []byte {
	var b []byte
	b = appendTable(b, nil)
	b = appendShortstr(b, "PLAIN")
	resp := append([]byte{0}, []byte(user)...)
	resp = append(resp, 0)
	resp = append(resp, pass...)
	b = appendLongstr(b, resp)
	b = appendShortstr(b, "en_US")
	return b
}

func tuneOkArgs(channelMax uint16, frameMax uint32, heartbeat uint16) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint16(b[0:2], channelMax)
	binary.BigEndian.PutUint32(b[2:6], frameMax)
	binary.BigEndian.PutUint16(b[6:8], heartbeat)
	return b
}

func openArgs(vhost string) []byte {
	var b []byte
	b = appendShortstr(b, vhost)
	b = appendShortstr(b, "")
	b = append(b, 0)
	return b
}

func declareArgs(queue string) []byte {
	var b []byte
	b = append(b, 0, 0) // reserved-1
	b = appendShortstr(b, queue)
	b = append(b, 0x02) // durable
	b = appendTable(b, nil)
	return b
}

func publishArgs(queue string) []byte {
	var b []byte
	b = append(b, 0, 0)
	b = appendShortstr(b, "")
	b = appendShortstr(b, queue)
	b = append(b, 0)
	return b
}

func getArgs(queue string, noAck bool) []byte {
	var b []byte
	b = append(b, 0, 0)
	b = appendShortstr(b, queue)
	if noAck {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	return b
}

func appendShortstr(b []byte, s string) []byte {
	if len(s) > 255 {
		s = s[:255]
	}
	b = append(b, byte(len(s)))
	return append(b, s...)
}

func appendLongstr(b []byte, s []byte) []byte {
	var n [4]byte
	binary.BigEndian.PutUint32(n[:], uint32(len(s)))
	b = append(b, n[:]...)
	return append(b, s...)
}

func appendTable(b []byte, _ map[string]string) []byte {
	return append(b, 0, 0, 0, 0)
}

func mapIOErr(err error) error {
	if err == nil {
		return nil
	}
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		return errAMQPTimeout
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) {
		return errAMQPClosed
	}
	return err
}
