package main

import (
	"bufio"
	"encoding/binary"
	"io"
	"net"
	"sync"
)

type mockAMQP struct {
	ln              net.Listener
	mu              sync.Mutex
	messages        [][]byte
	unacked         map[uint64][]byte
	nextTag         uint64
	nack            bool
	drop            bool
	confirmMultiple bool
	confirmTagZero  bool
	closeOnPublish  bool
	heartbeatOnGet  bool
	user            string
	pass            string
}

func startMockAMQP() (*mockAMQP, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	s := &mockAMQP{
		ln:      ln,
		unacked: map[uint64][]byte{},
		nextTag: 1,
		user:    defaultUser,
		pass:    defaultPassword,
	}
	go s.serve()
	return s, nil
}

func (s *mockAMQP) Addr() string { return s.ln.Addr().String() }

func (s *mockAMQP) Close() { _ = s.ln.Close() }

func (s *mockAMQP) setNack(v bool) {
	s.mu.Lock()
	s.nack = v
	s.mu.Unlock()
}

func (s *mockAMQP) setDrop(v bool) {
	s.mu.Lock()
	s.drop = v
	s.mu.Unlock()
}

func (s *mockAMQP) setConfirmMultiple(v bool) {
	s.mu.Lock()
	s.confirmMultiple = v
	s.mu.Unlock()
}

func (s *mockAMQP) setConfirmTagZero(v bool) {
	s.mu.Lock()
	s.confirmTagZero = v
	s.mu.Unlock()
}

func (s *mockAMQP) setCloseOnPublish(v bool) {
	s.mu.Lock()
	s.closeOnPublish = v
	s.mu.Unlock()
}

func (s *mockAMQP) setHeartbeatOnGet(v bool) {
	s.mu.Lock()
	s.heartbeatOnGet = v
	s.mu.Unlock()
}

func (s *mockAMQP) appendMessage(body []byte) {
	s.mu.Lock()
	s.messages = append(s.messages, append([]byte{}, body...))
	s.mu.Unlock()
}

func (s *mockAMQP) serve() {
	for {
		c, err := s.ln.Accept()
		if err != nil {
			return
		}
		go s.handle(c)
	}
}

func (s *mockAMQP) handle(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	hdr := make([]byte, 8)
	if _, err := io.ReadFull(r, hdr); err != nil {
		return
	}
	_ = writeMethod(c, 0, classConnection, methodStart, startPayload())
	if _, err := readClientFrame(r); err != nil { // start-ok
		return
	}
	_ = writeMethod(c, 0, classConnection, methodTune, tunePayload())
	tuneOk, err := readClientFrame(r)
	if err != nil { // tune-ok
		return
	}
	if len(tuneOk.payload) >= 12 {
		channelMax := binary.BigEndian.Uint16(tuneOk.payload[4:6])
		if channelMax == 0 || channelMax > 2048 {
			return
		}
	}
	if _, err := readClientFrame(r); err != nil { // open
		return
	}
	_ = writeMethod(c, 0, classConnection, methodOpenOk, []byte{0})
	if _, err := readClientFrame(r); err != nil { // channel open
		return
	}
	_ = writeMethod(c, 1, classChannel, methodOpenChanOk, []byte{0, 0, 0, 0})
	if _, err := readClientFrame(r); err != nil { // confirm select
		return
	}
	_ = writeMethod(c, 1, classConfirm, methodSelectOk, nil)

	var pendingBody []byte
	var expectBody uint64
	var pubTag uint64
	var publishSeq uint64
	for {
		fr, err := readClientFrame(r)
		if err != nil {
			return
		}
		s.mu.Lock()
		drop := s.drop
		nack := s.nack
		closeOnPublish := s.closeOnPublish
		s.mu.Unlock()
		if drop {
			return
		}
		switch fr.typ {
		case frameHeartbeat:
			_ = writeFrame(c, frameHeartbeat, 0, nil)
		case frameMethod:
			class, method, args, err := parseMethod(fr)
			if err != nil {
				return
			}
			switch {
			case class == classQueue && method == methodDeclare:
				_ = writeMethod(c, 1, classQueue, methodDeclareOk, declareOkPayload(defaultQueue))
			case class == classBasic && method == methodPublish:
				if closeOnPublish {
					_ = writeMethod(c, 1, classChannel, methodCloseChan, []byte{0, 0, 0, 0, 0, 0})
					return
				}
				publishSeq++
				pubTag = publishSeq
				pendingBody = nil
				expectBody = 0
			case class == classBasic && method == methodGet:
				s.replyGet(c)
			case class == classBasic && method == methodNack:
				if len(args) >= 8 {
					tag := binary.BigEndian.Uint64(args[:8])
					s.requeue(tag)
				}
			case class == classConnection && method == methodClose:
				_ = writeMethod(c, 0, classConnection, methodCloseOk, nil)
				return
			}
		case frameHeader:
			if len(fr.payload) >= 12 {
				expectBody = binary.BigEndian.Uint64(fr.payload[4:12])
			}
			if expectBody == 0 {
				s.finishPublish(c, pubTag, nil, nack)
			}
		case frameBody:
			pendingBody = append(pendingBody, fr.payload...)
			if uint64(len(pendingBody)) >= expectBody {
				s.finishPublish(c, pubTag, pendingBody, nack)
				pendingBody = nil
				expectBody = 0
			}
		}
	}
}

func (s *mockAMQP) allocTag() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	tag := s.nextTag
	s.nextTag++
	return tag
}

func (s *mockAMQP) finishPublish(c net.Conn, tag uint64, body []byte, nack bool) {
	if nack {
		args := make([]byte, 9)
		binary.BigEndian.PutUint64(args[:8], tag)
		_ = writeMethod(c, 1, classBasic, methodNack, args)
		return
	}
	s.mu.Lock()
	s.messages = append(s.messages, append([]byte{}, body...))
	multiple := s.confirmMultiple
	tagZero := s.confirmTagZero
	s.mu.Unlock()
	args := make([]byte, 9)
	if tagZero {
		binary.BigEndian.PutUint64(args[:8], 0)
		args[8] = 1
	} else {
		binary.BigEndian.PutUint64(args[:8], tag)
		if multiple {
			args[8] = 1
		}
	}
	_ = writeMethod(c, 1, classBasic, methodAck, args)
}

func (s *mockAMQP) replyGet(c net.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.messages) == 0 {
		_ = writeMethod(c, 1, classBasic, methodGetEmpty, []byte{0})
		return
	}
	body := s.messages[0]
	s.messages = s.messages[1:]
	tag := s.nextTag
	s.nextTag++
	s.unacked[tag] = body
	heartbeat := s.heartbeatOnGet
	args := make([]byte, 8+1+1+1+len(defaultQueue)+4)
	binary.BigEndian.PutUint64(args[0:8], tag)
	args[8] = 0
	args[9] = 0 // exchange
	args[10] = byte(len(defaultQueue))
	copy(args[11:], defaultQueue)
	binary.BigEndian.PutUint32(args[11+len(defaultQueue):], uint32(len(s.messages)))
	_ = writeMethod(c, 1, classBasic, methodGetOk, args)
	if heartbeat {
		_ = writeFrame(c, frameHeartbeat, 0, nil)
	}
	_ = writeHeaderFrame(c, 1, uint64(len(body)))
	if heartbeat {
		_ = writeFrame(c, frameHeartbeat, 0, nil)
	}
	_ = writeFrame(c, frameBody, 1, body)
}

func (s *mockAMQP) requeue(tag uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	body, ok := s.unacked[tag]
	if !ok {
		return
	}
	delete(s.unacked, tag)
	s.messages = append([][]byte{body}, s.messages...)
}

func startPayload() []byte {
	var b []byte
	b = append(b, 0, 9)
	b = appendTable(b, nil)
	b = appendLongstr(b, []byte("PLAIN"))
	b = appendLongstr(b, []byte("en_US"))
	return b
}

func tunePayload() []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint16(b[0:2], 2048)
	binary.BigEndian.PutUint32(b[2:6], defaultFrameMax)
	binary.BigEndian.PutUint16(b[6:8], 0)
	return b
}

func declareOkPayload(queue string) []byte {
	var b []byte
	b = appendShortstr(b, queue)
	b = append(b, 0, 0, 0, 0, 0, 0, 0, 0)
	return b
}

func readClientFrame(r *bufio.Reader) (amqpFrame, error) {
	var hdr [7]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return amqpFrame{}, err
	}
	size := binary.BigEndian.Uint32(hdr[3:7])
	payload := make([]byte, size)
	if _, err := io.ReadFull(r, payload); err != nil {
		return amqpFrame{}, err
	}
	end, err := r.ReadByte()
	if err != nil {
		return amqpFrame{}, err
	}
	if end != frameEnd {
		return amqpFrame{}, io.ErrUnexpectedEOF
	}
	return amqpFrame{typ: hdr[0], channel: binary.BigEndian.Uint16(hdr[1:3]), payload: payload}, nil
}

func writeMethod(c net.Conn, channel, class, method uint16, args []byte) error {
	payload := make([]byte, 4+len(args))
	binary.BigEndian.PutUint16(payload[0:2], class)
	binary.BigEndian.PutUint16(payload[2:4], method)
	copy(payload[4:], args)
	return writeFrame(c, frameMethod, channel, payload)
}

func writeHeaderFrame(c net.Conn, channel uint16, bodySize uint64) error {
	payload := make([]byte, 14)
	binary.BigEndian.PutUint16(payload[0:2], classBasic)
	binary.BigEndian.PutUint64(payload[4:12], bodySize)
	binary.BigEndian.PutUint16(payload[12:14], 0x1000)
	payload = append(payload, 2)
	return writeFrame(c, frameHeader, channel, payload)
}

func writeFrame(c net.Conn, typ byte, channel uint16, payload []byte) error {
	buf := make([]byte, 8+len(payload))
	buf[0] = typ
	binary.BigEndian.PutUint16(buf[1:3], channel)
	binary.BigEndian.PutUint32(buf[3:7], uint32(len(payload)))
	copy(buf[7:], payload)
	buf[7+len(payload)] = frameEnd
	_, err := c.Write(buf)
	return err
}
