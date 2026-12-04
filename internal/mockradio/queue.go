package mockradio

import (
	"bytes"
	"sync"
)

// MaxSRAMQueueCapacity is the maximum number of offline messages stored in volatile SRAM (matching OFFLINE_QUEUE_SIZE = 256).
const MaxSRAMQueueCapacity = 256

type stagedMessage struct {
	rawPayload []byte // if non-nil, emitted directly
	isChannel  bool
	body       []byte
}

type sramQueue struct {
	mu       sync.Mutex
	messages []stagedMessage
}

func newSRAMQueue() *sramQueue {
	return &sramQueue{
		messages: make([]stagedMessage, 0, MaxSRAMQueueCapacity),
	}
}

func (q *sramQueue) push(msg stagedMessage) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.messages) >= MaxSRAMQueueCapacity {
		// Evict oldest staged message
		q.messages = q.messages[1:]
	}
	if msg.rawPayload != nil {
		msg.rawPayload = bytes.Clone(msg.rawPayload)
	}
	if msg.body != nil {
		msg.body = bytes.Clone(msg.body)
	}
	q.messages = append(q.messages, msg)
}

func (q *sramQueue) pop() (stagedMessage, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.messages) == 0 {
		return stagedMessage{}, false
	}
	msg := q.messages[0]
	q.messages = q.messages[1:]
	return msg, true
}

func (q *sramQueue) depth() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.messages)
}

func (q *sramQueue) clear() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.messages = q.messages[:0]
}
