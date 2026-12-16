// Package jsonrpc2 encodes and routes JSON-RPC 2.0 calls over named channels.
package jsonrpc2

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"strconv"

	"github.com/sirupsen/logrus"
)

var jsonrpcLog = logrus.WithField("component", "jsonrpc")

// Version identifies the supported JSON-RPC wire format.
const Version = "2.0"

// RPCRequest pairs a method and optional parameters with a request ID.
type RPCRequest struct {
	ID      int    `json:"id"`
	Method  string `json:"method"`
	Version string `json:"jsonrpc"`
	Params  any    `json:"params,omitempty"`
}

// Marshal encodes the message as JSON.
func (r *RPCRequest) Marshal() ([]byte, error) {
	return json.Marshal(r)
}

// GetObject returns params part of a request and convert
// it to the type instance passed-in.
func (r *RPCRequest) GetObject(toType any) error {
	msg, err := json.Marshal(r.Params)
	if err != nil {
		return NewError(ErrServerInvalidParameters)
	}

	err = json.Unmarshal(msg, toType)
	if err != nil {
		return NewError(ErrServerInvalidParameters)
	}

	return nil
}

// String formats the message for diagnostics.
func (r *RPCRequest) String() string {
	if r == nil {
		return "nil"
	}

	buf := fmt.Sprintf("Version: %v, ID: %v, Method: %v", r.Version, r.ID, r.Method)

	if r.Params != nil {
		buf = fmt.Sprintf("%s, Params: %v", buf, r.Params)
	}

	return buf
}

// NewRequest creates a new RPCRequest with the given message id.
func NewRequest(id int, method string, params ...any) *RPCRequest {
	request := &RPCRequest{
		ID:      id,
		Method:  method,
		Params:  parseParams(params...),
		Version: Version,
	}

	return request
}

// Decode one JSON value without rounding integers in untyped fields.
func decodeMessage(data []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if len(bytes.Trim(data[dec.InputOffset():], " \t\r\n")) != 0 {
		return fmt.Errorf("unexpected data after JSON value")
	}
	return nil
}

// ParseRequest preserves numeric parameters as json.Number for typed decoding.
func ParseRequest(data []byte) (*RPCRequest, *RPCError) {
	request := &RPCRequest{}
	if err := decodeMessage(data, request); err != nil {
		jsonrpcLog.WithError(err).Warn("request decode failed")
		return nil, NewError(ErrServerInvalidParameters)
	}

	if request.ID == 0 || request.Method == "" {
		return nil, NewError(ErrServerInvalidParameters)
	}

	return request, nil
}

// RPCResponse carries the result or error for a request.
type RPCResponse struct {
	ID      int       `json:"id"`
	Version string    `json:"jsonrpc"`
	Result  any       `json:"result,omitempty"`
	Error   *RPCError `json:"error,omitempty"`
}

// String formats the message for diagnostics.
func (r *RPCResponse) String() string {
	if r == nil {
		return "nil"
	}

	buf := fmt.Sprintf("Version: %v, ID: %v", r.Version, r.ID)

	if r.Result != nil {
		buf = fmt.Sprintf("%s, Result: %v", buf, r.Result)
	}

	if r.Error != nil {
		buf = fmt.Sprintf("%s, Error: %v", buf, r.Error)
	}

	return buf
}

// GetInt converts the rpc response to an int64 and returns it.
//
// If result was not an integer an error is returned.
func (r *RPCResponse) GetInt() (int64, error) {
	val, ok := r.Result.(json.Number)
	if !ok {
		return 0, fmt.Errorf("could not parse int64 from %s", r.Result)
	}

	i, err := val.Int64()
	if err != nil {
		return 0, err
	}

	return i, nil
}

// GetFloat converts the rpc response to float64 and returns it.
//
// If result was not a float64 an error is returned.
func (r *RPCResponse) GetFloat() (float64, error) {
	val, ok := r.Result.(json.Number)
	if !ok {
		return 0, fmt.Errorf("could not parse float64 from %s", r.Result)
	}

	f, err := val.Float64()
	if err != nil {
		return 0, err
	}

	return f, nil
}

// GetBool converts the rpc response to a bool and returns it.
//
// If result was not a bool an error is returned.
func (r *RPCResponse) GetBool() (bool, error) {
	val, ok := r.Result.(bool)
	if !ok {
		return false, fmt.Errorf("could not parse bool from %s", r.Result)
	}

	return val, nil
}

// GetString converts the rpc response to a string and returns it.
//
// If result was not a string an error is returned.
func (r *RPCResponse) GetString() (string, error) {
	val, ok := r.Result.(string)
	if !ok {
		return "", fmt.Errorf("could not parse string from %s", r.Result)
	}

	return val, nil
}

// GetObject converts the rpc response to an arbitrary type.
//
// The function works as you would expect it from json.Unmarshal()
func (r *RPCResponse) GetObject(toType any) error {
	js, err := json.Marshal(r.Result)
	if err != nil {
		return NewError(ErrServerInvalidParameters)
	}

	err = json.Unmarshal(js, toType)
	if err != nil {
		return NewError(ErrServerInvalidParameters)
	}

	return nil
}

// Marshal encodes the message as JSON.
func (r *RPCResponse) Marshal() ([]byte, error) {
	b, err := json.Marshal(r)
	if err != nil {
		jsonrpcLog.WithError(err).Debug("response encoding failed")
		return nil, err
	}

	return b, nil
}

// NewResponse creates a response for the given request
// and payload, if any.
func NewResponse(request *RPCRequest, data any) *RPCResponse {
	response := &RPCResponse{
		ID:      request.ID,
		Result:  data,
		Version: Version,
	}

	return response
}

// NewErrorResponseWithCodeOnly uses the default message for code.
func NewErrorResponseWithCodeOnly(code int) *RPCResponse {
	return NewErrorResponse(code, ErrCodeString[code])
}

// NewErrorResponseWithErr wraps err in a JSON-RPC response.
func NewErrorResponseWithErr(err *RPCError) *RPCResponse {
	return &RPCResponse{
		Error:   err,
		Version: Version,
	}
}

// NewErrorResponse creates an error response
// with the provided code and error message.
func NewErrorResponse(code int, msg string) *RPCResponse {
	if msg == "" {
		msg2, ok := ErrCodeString[code]
		if !ok {
			msg = "unknown error"
		} else {
			msg = msg2
		}
	}

	return NewErrorResponseWithErr(NewErrorWithMsg(code, msg))
}

// ParseResponse preserves numeric results as json.Number for typed decoding.
func ParseResponse(data []byte) (*RPCResponse, error) {
	response := &RPCResponse{}
	if err := decodeMessage(data, response); err != nil {
		jsonrpcLog.WithError(err).Debug("response decode failed")
		return nil, NewError(ErrServerInvalidParameters)
	}

	return response, nil
}

// RPCError carries a numeric code and message.
type RPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// Error formats the error code and message.
func (e *RPCError) Error() string {
	return strconv.Itoa(e.Code) + ":" + e.Message
}

// NewError creates an error with the default message for code.
func NewError(code int) *RPCError {
	return NewErrorWithMsg(code, ErrCodeString[code])
}

// NewErrorWithMsg creates an error with the supplied code and message.
func NewErrorWithMsg(code int, msg string) *RPCError {
	return &RPCError{
		Code:    code,
		Message: msg,
	}
}

// JSON-RPC accepts an object or an array. Wrap a single scalar in an array.
func parseParams(params ...any) any {
	if len(params) == 0 {
		return nil
	}
	if len(params) != 1 || params[0] == nil {
		return params
	}
	t := reflect.TypeOf(params[0])
	for t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	switch t.Kind() {
	case reflect.Struct, reflect.Array, reflect.Slice, reflect.Interface, reflect.Map:
		return params[0]
	default:
		return params
	}
}

// RPC error codes use the positive values expected by existing callers.
const (
	ErrParseNotWellFormed            = 32700
	ErrParseUnsupportedEncoding      = 32701
	ErrParseInvalidCharacterEncoding = 32702
	ErrServerInvalid                 = 32600 // server side(callee side) error
	ErrServerMethodNotFound          = 32601
	ErrServerInvalidParameters       = 32602
	ErrServerInternal                = 32603
	ErrServerInvalidMessageId        = 32604
	ErrApplicationError              = 32500 // application side(caller side) error
	ErrSystemError                   = 32400
	ErrTransportError                = 32300
)

// ErrCodeString maps RPC error codes to default messages.
var ErrCodeString = map[int]string{
	ErrParseNotWellFormed:            "parse error: message malformed",
	ErrParseUnsupportedEncoding:      "parse error: unsupported encoding",
	ErrParseInvalidCharacterEncoding: "parse error: invalid character for encoding",
	ErrServerInvalid:                 "server error: invalid rpc, not conforming to the spec",
	ErrServerMethodNotFound:          "server error: requested method not found",
	ErrServerInvalidParameters:       "server error: invalid method parameters",
	ErrServerInternal:                "server error: internal rpc error",
	ErrServerInvalidMessageId:        "server error: invalid message id",
	ErrApplicationError:              "application error",
	ErrSystemError:                   "system error",
	ErrTransportError:                "transport error",
}
