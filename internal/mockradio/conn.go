package mockradio

import (
	"context"
	"encoding/binary"
	"net"
	"sync"
	"time"

	"github.com/mhutchinson/meshcore-proxy/internal/framing"
)

type clientConn struct {
	server *Server
	conn   net.Conn

	ctx    context.Context
	cancel context.CancelFunc

	writeMu sync.Mutex

	streamMu     sync.Mutex
	streamCancel context.CancelFunc
	iterStarted  bool

	mu              sync.Mutex
	protocolVersion byte
}

func newClientConn(s *Server, conn net.Conn, ctx context.Context, cancel context.CancelFunc) *clientConn {
	return &clientConn{
		server:          s,
		conn:            conn,
		ctx:             ctx,
		cancel:          cancel,
		protocolVersion: s.defaultProtocolVersion,
	}
}

func (c *clientConn) writeFrame(prefix byte, payload []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	select {
	case <-c.ctx.Done():
		return c.ctx.Err()
	default:
	}

	return framing.WriteFrame(c.conn, prefix, payload)
}

func (c *clientConn) stop() {
	c.cancel()
	_ = c.conn.Close()

	c.streamMu.Lock()
	if c.streamCancel != nil {
		c.streamCancel()
		c.streamCancel = nil
	}
	c.iterStarted = false
	c.streamMu.Unlock()
}

func (c *clientConn) serve() {
	defer func() {
		c.stop()
		c.server.onClientDisconnected(c)
	}()

	for {
		cmd, err := framing.ReadClientFrame(c.conn)
		if err != nil {
			return
		}
		if len(cmd) == 0 {
			continue
		}
		c.handleCommand(cmd)
	}
}

func (c *clientConn) handleCommand(cmd []byte) {
	opcode := cmd[0]

	switch opcode {
	case framing.CMD_APP_START:
		c.streamMu.Lock()
		if c.iterStarted {
			if c.streamCancel != nil {
				c.streamCancel()
				c.streamCancel = nil
			}
			c.iterStarted = false
			c.server.abortedStreams.Add(1)
		}
		c.streamMu.Unlock()

		c.server.recordCommand(opcode)
		c.server.applyResponseDelay()
		_ = c.writeFrame(framing.PrefixRadioToClient, c.server.getSelfInfo())

	case framing.CMD_DEVICE_QUERY:
		c.mu.Lock()
		if len(cmd) >= 2 {
			c.protocolVersion = cmd[1]
		}
		c.mu.Unlock()

		c.server.recordCommand(opcode)
		c.server.applyResponseDelay()
		_ = c.writeFrame(framing.PrefixRadioToClient, c.server.getDeviceInfo())

	case framing.CMD_GET_CONTACTS:
		c.server.recordCommand(opcode)

		c.streamMu.Lock()
		if c.streamCancel != nil {
			c.streamCancel()
		}
		streamCtx, streamCancel := context.WithCancel(c.ctx)
		c.streamCancel = streamCancel
		c.iterStarted = true
		c.streamMu.Unlock()

		c.server.applyResponseDelay()
		go c.streamContacts(streamCtx)

	case framing.CMD_SYNC_NEXT_MESSAGE:
		c.server.recordCommand(opcode)
		c.server.applyResponseDelay()

		staged, ok := c.server.queue.pop()
		if !ok {
			_ = c.writeFrame(framing.PrefixRadioToClient, []byte{framing.RESP_CODE_NO_MORE_MESSAGES})
			return
		}

		if staged.rawPayload != nil {
			_ = c.writeFrame(framing.PrefixRadioToClient, staged.rawPayload)
			return
		}

		c.mu.Lock()
		v := c.protocolVersion
		c.mu.Unlock()

		var respCode byte
		if v >= 3 {
			if staged.isChannel {
				respCode = framing.RESP_CODE_CHANNEL_MSG_RECV_V3
			} else {
				respCode = framing.RESP_CODE_CONTACT_MSG_RECV_V3
			}
		} else {
			if staged.isChannel {
				respCode = framing.RESP_CODE_CHANNEL_MSG_RECV
			} else {
				respCode = framing.RESP_CODE_CONTACT_MSG_RECV
			}
		}

		resp := make([]byte, 1+len(staged.body))
		resp[0] = respCode
		copy(resp[1:], staged.body)
		_ = c.writeFrame(framing.PrefixRadioToClient, resp)

	case framing.CMD_SEND_TXT_MSG:
		c.server.recordSentMessage(cmd)
		c.server.recordCommand(opcode)
		c.server.applyResponseDelay()
		resp := make([]byte, 10)
		resp[0] = framing.RESP_CODE_SENT
		resp[1] = 0 // is_flood
		binary.LittleEndian.PutUint32(resp[2:6], c.server.nextAckTag(cmd))
		binary.LittleEndian.PutUint32(resp[6:10], 5000)
		_ = c.writeFrame(framing.PrefixRadioToClient, resp)

	case framing.CMD_SEND_CHANNEL_TXT_MSG:
		c.server.recordSentMessage(cmd)
		c.server.recordCommand(opcode)
		c.server.applyResponseDelay()
		_ = c.writeFrame(framing.PrefixRadioToClient, []byte{framing.RESP_CODE_OK})

	case framing.CMD_SET_ADVERT_NAME:
		c.server.recordCommand(opcode)
		c.server.applyResponseDelay()
		if len(cmd) >= 2 {
			c.server.setAdvertName(string(cmd[1:]))
		}
		_ = c.writeFrame(framing.PrefixRadioToClient, []byte{framing.RESP_CODE_OK})

	case framing.CMD_SEND_TELEMETRY_REQ:
		c.server.recordCommand(opcode)
		c.server.applyResponseDelay()
		if len(cmd) == 4 {
			_ = c.writeFrame(framing.PrefixRadioToClient, []byte{
				framing.PUSH_CODE_TELEMETRY_RESPONSE, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x01, 0x02, 0x03, 0x04,
			})
			return
		}
		_ = c.writeFrame(framing.PrefixRadioToClient, []byte{framing.RESP_CODE_SENT})

	case framing.CMD_GET_CHANNEL:
		c.server.recordCommand(opcode)
		c.server.applyResponseDelay()
		if len(cmd) < 2 {
			_ = c.writeFrame(framing.PrefixRadioToClient, []byte{framing.RESP_CODE_ERR, framing.ERR_CODE_ILLEGAL_ARG})
			return
		}
		resp, ok := c.server.getChannelInfo(cmd[1])
		if !ok {
			_ = c.writeFrame(framing.PrefixRadioToClient, []byte{framing.RESP_CODE_ERR, framing.ERR_CODE_NOT_FOUND})
			return
		}
		_ = c.writeFrame(framing.PrefixRadioToClient, resp)

	case framing.CMD_SET_CHANNEL:
		c.server.recordCommand(opcode)
		c.server.applyResponseDelay()
		if len(cmd) >= 50 {
			if !c.server.setChannelInfo(cmd[1], cmd[2:34], cmd[34:50]) {
				_ = c.writeFrame(framing.PrefixRadioToClient, []byte{framing.RESP_CODE_ERR, framing.ERR_CODE_NOT_FOUND})
				return
			}
		}
		_ = c.writeFrame(framing.PrefixRadioToClient, []byte{framing.RESP_CODE_OK})

	case framing.CMD_GET_ADVERT_PATH:
		c.server.recordCommand(opcode)
		c.server.applyResponseDelay()
		if len(cmd) < 9 {
			_ = c.writeFrame(framing.PrefixRadioToClient, []byte{framing.RESP_CODE_ERR, framing.ERR_CODE_ILLEGAL_ARG})
			return
		}
		entry, ok := c.server.lookupAdvertPath(cmd[2:9])
		if !ok {
			_ = c.writeFrame(framing.PrefixRadioToClient, []byte{framing.RESP_CODE_ERR, framing.ERR_CODE_NOT_FOUND})
			return
		}
		resp := make([]byte, 6+len(entry.path))
		resp[0] = framing.RESP_CODE_ADVERT_PATH
		binary.LittleEndian.PutUint32(resp[1:5], entry.recvTimestamp)
		resp[5] = entry.pathLen
		copy(resp[6:], entry.path)
		_ = c.writeFrame(framing.PrefixRadioToClient, resp)

	default:
		if handler := c.server.getCommandHandler(opcode); handler != nil {
			c.server.recordCommand(opcode)
			c.server.applyResponseDelay()
			resp := handler(cmd)
			if len(resp) > 0 {
				_ = c.writeFrame(framing.PrefixRadioToClient, resp)
			}
			return
		}

		c.server.recordCommand(opcode)
		c.server.applyResponseDelay()
		_ = c.writeFrame(framing.PrefixRadioToClient, []byte{framing.RESP_CODE_OK})
	}
}

func (c *clientConn) streamContacts(ctx context.Context) {
	defer func() {
		c.streamMu.Lock()
		if c.iterStarted {
			c.iterStarted = false
			c.streamCancel = nil
		}
		c.streamMu.Unlock()
	}()

	// 1. Emit RESP_CODE_CONTACTS_START (2)
	select {
	case <-ctx.Done():
		return
	default:
	}
	if err := c.writeFrame(framing.PrefixRadioToClient, []byte{framing.RESP_CODE_CONTACTS_START}); err != nil {
		return
	}

	contacts := c.server.getContacts()
	delay := c.server.getContactStreamDelay()

	// 2. Emit intermediate contacts (3)
	for _, contact := range contacts {
		if delay > 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(delay):
			}
		} else {
			select {
			case <-ctx.Done():
				return
			default:
			}
		}

		var payload []byte
		if len(contact) > 0 && contact[0] == framing.RESP_CODE_CONTACT {
			payload = contact
		} else {
			payload = append([]byte{framing.RESP_CODE_CONTACT}, contact...)
		}

		if err := c.writeFrame(framing.PrefixRadioToClient, payload); err != nil {
			return
		}
	}

	// 3. Emit RESP_CODE_END_OF_CONTACTS (4)
	if delay > 0 {
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	} else {
		select {
		case <-ctx.Done():
			return
		default:
		}
	}

	_ = c.writeFrame(framing.PrefixRadioToClient, []byte{framing.RESP_CODE_END_OF_CONTACTS})
}
