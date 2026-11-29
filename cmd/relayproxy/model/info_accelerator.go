package model

import "time"

// EventAcceleratorInfo is the state of the event accelerator. It holds no queue address and no error text.
type EventAcceleratorInfo struct {
	LastMessage        *time.Time        `json:"lastMessage,omitempty"`
	Messages           map[string]uint64 `json:"messages"`
	Polls              map[string]uint64 `json:"polls"`
	State              string            `json:"state"`
	ReceiveErrors      uint64            `json:"receiveErrors"`
	MinIntervalSeconds float64           `json:"minIntervalSeconds"`
}
