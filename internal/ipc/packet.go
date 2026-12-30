package ipc

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"strings"

	"github.com/lvxinrong/squid-relay/internal/contract"
)

// A packet is the JSON body inside a length-prefixed frame. The contract
// request or response is kept intact under request/response. Origin is
// transport metadata selected from a trusted local ingress; it is never read
// from the nested contract body.
type packet struct {
	Origin   contract.Caller `json:"origin,omitempty"`
	Request  jsontext.Value  `json:"request,omitzero"`
	Response jsontext.Value  `json:"response,omitzero"`
}

func isObject(raw []byte) bool {
	return len(raw) > 0 && jsontext.Value(raw).Kind() == '{'
}

func encodeRequestPacket(caller contract.Caller, body []byte) ([]byte, error) {
	if !validCaller(caller) || !isObject(body) {
		return nil, ErrProtocol
	}
	return json.Marshal(packet{Origin: caller, Request: jsontext.Value(body)})
}

func encodeResponsePacket(body []byte) ([]byte, error) {
	if !isObject(body) {
		return nil, ErrProtocol
	}
	return json.Marshal(packet{Response: jsontext.Value(body)})
}

func decodePacket(raw []byte) (packet, error) {
	if !isObject(raw) {
		return packet{}, ErrProtocol
	}
	var p packet
	if err := json.Unmarshal(raw, &p, json.RejectUnknownMembers(true)); err != nil {
		return packet{}, ErrProtocol
	}
	hasRequest := len(p.Request) > 0
	hasResponse := len(p.Response) > 0
	if hasRequest == hasResponse {
		return packet{}, ErrProtocol
	}
	if hasRequest {
		if !validCaller(p.Origin) || !isObject(p.Request) {
			return packet{}, ErrProtocol
		}
		return p, nil
	}
	if p.Origin != 0 || !isObject(p.Response) {
		return packet{}, ErrProtocol
	}
	return p, nil
}

func validCaller(caller contract.Caller) bool {
	return caller >= contract.Core && caller <= contract.Manager
}

// messageID extracts the correlation key without accepting a caller or
// permission assertion from the body. The nested body is still validated in
// full by contract.DecodeRequest or contract.DecodeResponse before use.
func messageID(raw []byte) (contract.RequestID, error) {
	if !isObject(raw) {
		return "", ErrProtocol
	}
	var head struct {
		ID contract.RequestID `json:"request_id"`
	}
	if err := json.Unmarshal(raw, &head); err != nil || strings.TrimSpace(string(head.ID)) == "" {
		return "", ErrProtocol
	}
	return head.ID, nil
}

func faultCode(err error) contract.Code {
	var fault *contract.Fault
	if errors.As(err, &fault) {
		return contract.Failure(fault.Code).Code
	}
	return contract.Internal
}
