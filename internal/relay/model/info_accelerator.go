package model

import (
	"time"
)

// EventAcceleratorInfo is the state of the event accelerator. It holds no queue address and no error text.
type EventAcceleratorInfo struct {
	LastMessage        *time.Time        `json:"lastMessage,omitempty"`
	LastDeleteError    *time.Time        `json:"lastDeleteError,omitempty"`
	Messages           map[string]uint64 `json:"messages"`
	Polls              map[string]uint64 `json:"polls"`
	State              string            `json:"state"`
	ReceiveErrors      uint64            `json:"receiveErrors"`
	DeleteErrors       uint64            `json:"deleteErrors"`
	MinIntervalSeconds float64           `json:"minIntervalSeconds"`
}
