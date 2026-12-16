package jsonrpc2

import (
	"errors"
	"math"
	"math/rand"
	"time"
)

// Invoker transports an encoded request and waits for a response.
type Invoker interface {
	Call(channel string, data []byte, to time.Duration) ([]byte, error)
}

// Client defines a general JSON-RPC method caller.
type Client struct {
	invoker Invoker
}

func (i *Client) getId() int {
	return rand.Intn(math.MaxUint32)
}

// Invoke calls method on channel and checks the response ID on success.
func (i *Client) Invoke(channel, method string, timeout time.Duration, params ...any) (*RPCResponse, error) {
	req := NewRequest(i.getId(), method, params...)

	reqBuf, err := req.Marshal()
	if err != nil {
		return nil, err
	}

	rspBuf, err := i.invoker.Call(channel, reqBuf, timeout)
	if err != nil {
		return nil, err
	}

	rsp, err := ParseResponse(rspBuf)
	if err != nil {
		return nil, err
	}

	if rsp.Error != nil {
		return nil, rsp.Error
	}

	// validate message id
	if rsp.ID != req.ID {
		return nil, errors.New(ErrCodeString[ErrServerInvalidMessageId])
	}

	return rsp, nil
}

// NewClient creates an RPC method invoker
// using the given invoker.
func NewClient(invoker Invoker) *Client {
	if invoker == nil {
		jsonrpcLog.Fatal("RPC invoker missing")
	}

	return &Client{
		invoker: invoker,
	}
}
