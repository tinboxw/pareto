package ipc

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
)

// RPCError exposes a stable classification without leaking payloads or internal errors.
type RPCError struct {
	Code   string
	Reason string
	Stage  string
}

// Failure categories distinguish delivery failure from an uncertain outcome.
const (
	DeliveryFailed = "delivery_failed"
	OutcomeUnknown = "outcome_unknown"
	errorHeader    = "Pareto-Rpc-Error"
	deadlineHeader = "Pareto-Rpc-Deadline-Ms"
)

// Error formats the stage, classification and reason.
func (e *RPCError) Error() string { return e.Stage + ": " + e.Code + " (" + e.Reason + ")" }

// Valid reports whether the error belongs to the wire vocabulary.
func (e *RPCError) Valid() bool {
	if e.Stage != "nats" && e.Stage != "mqtt" && e.Stage != "handler" {
		return false
	}
	switch e.Code {
	case DeliveryFailed:
		return e.Reason == "no_responders" || e.Reason == "disconnected" || e.Reason == "rejected"
	case OutcomeUnknown:
		return e.Reason == "timeout" || e.Reason == "interrupted" || e.Reason == "invalid_reply" || e.Reason == "handler_failed"
	}
	return false
}

// Respond sends either a successful payload or an error header with no body.
func Respond(m *nats.Msg, data []byte, err error) error {
	if err == nil {
		return m.Respond(data)
	}
	var failure *RPCError
	if !errors.As(err, &failure) || failure == nil || !failure.Valid() {
		failure = &RPCError{OutcomeUnknown, "handler_failed", "handler"}
	}
	r := nats.NewMsg(m.Reply)
	r.Header.Set(errorHeader, strings.Join([]string{failure.Code, failure.Reason, failure.Stage}, "/"))
	return m.RespondMsg(r)
}

// Count all values, including differently cased keys, without copying header slices.
func headerValue(m *nats.Msg, name string) (value string, count int) {
	for key, values := range m.Header {
		if len(values) > 0 && strings.EqualFold(key, name) {
			value = values[0]
			count += len(values)
		}
	}
	return
}

// RequestDeadline validates the absolute deadline. Native NATS requests may omit it.
func RequestDeadline(m *nats.Msg) (time.Time, error) {
	value, count := headerValue(m, deadlineHeader)
	if count == 0 {
		return time.Time{}, nil
	}
	ms, err := strconv.ParseInt(value, 10, 64)
	if count != 1 || err != nil || ms <= time.Now().UnixMilli() {
		return time.Time{}, &RPCError{DeliveryFailed, "rejected", "nats"}
	}
	return time.UnixMilli(ms), nil
}

// ReplyData rejects unknown or ambiguous error headers before payload decoding.
func ReplyData(m *nats.Msg) ([]byte, error) {
	value, count := headerValue(m, errorHeader)
	if count == 0 {
		return m.Data, nil
	}
	if count == 1 && len(m.Data) == 0 {
		code, tail, _ := strings.Cut(value, "/")
		reason, stage, _ := strings.Cut(tail, "/")
		failure := &RPCError{code, reason, stage}
		if failure.Valid() {
			return nil, failure
		}
	}
	return nil, &RPCError{OutcomeUnknown, "invalid_reply", "nats"}
}

// RequestNATS sends once and preserves the original wait error for errors.Is.
func RequestNATS(ctx context.Context, nc *nats.Conn, subject string, data []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if nc == nil || !nc.IsConnected() {
		return nil, &RPCError{DeliveryFailed, "disconnected", "nats"}
	}
	req := nats.NewMsg(subject)
	req.Data = data
	if end, ok := ctx.Deadline(); ok {
		req.Header.Set(deadlineHeader, strconv.FormatInt(end.UnixMilli(), 10))
	}
	msg, err := nc.RequestMsgWithContext(ctx, req)
	if err == nil {
		return ReplyData(msg)
	}
	e := &RPCError{OutcomeUnknown, "interrupted", "nats"}
	switch {
	case errors.Is(err, nats.ErrNoResponders):
		e.Code, e.Reason = DeliveryFailed, "no_responders"
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, nats.ErrTimeout):
		e.Reason = "timeout"
	}
	return nil, errors.Join(e, err)
}
