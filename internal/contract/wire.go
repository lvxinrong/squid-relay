package contract

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"strings"
)

// Request and Response represent one JSON body, independent of the UDS frame.
// Receivers select a payload type only after checking the trusted caller.
type Request struct {
	ID      RequestID      `json:"request_id"`
	Method  Method         `json:"method"`
	Payload jsontext.Value `json:"payload"`
}

type Response struct {
	ID     RequestID      `json:"request_id"`
	Result jsontext.Value `json:"result,omitzero"`
	Error  *Fault         `json:"error,omitempty"`
}

func object(raw []byte) bool {
	return jsontext.Value(raw).Kind() == '{'
}

// DecodeObject accepts one object. Avoid propagating parser errors containing
// field names or values from untrusted input to other processes or the log.
func DecodeObject[T any](raw []byte) (T, error) {
	var v, zero T
	if !object(raw) || json.Unmarshal(raw, &v, json.RejectUnknownMembers(true)) != nil {
		return zero, Failure(InvalidRequest)
	}
	return v, nil
}

func EncodeRequest(id RequestID, method Method, payload any) ([]byte, error) {
	raw, err := json.Marshal(payload)
	if err != nil || !object(raw) || strings.TrimSpace(string(id)) == "" || method == "" {
		return nil, Failure(InvalidRequest)
	}
	return json.Marshal(Request{ID: id, Method: method, Payload: raw})
}

func DecodeRequest(caller Caller, raw []byte) (Request, error) {
	r, err := DecodeObject[Request](raw)
	if err != nil || strings.TrimSpace(string(r.ID)) == "" || r.Method == "" || !object(r.Payload) {
		return Request{}, Failure(InvalidRequest)
	}
	if !caller.Allows(r.Method) {
		return Request{}, Failure(Forbidden)
	}
	if err := checkCommand(caller, r); err != nil {
		return Request{}, err
	}
	return r, nil
}

func EncodeResult(id RequestID, result any) ([]byte, error) {
	raw, err := json.Marshal(result)
	if err != nil || !object(raw) || strings.TrimSpace(string(id)) == "" {
		return nil, Failure(InvalidRequest)
	}
	return json.Marshal(Response{ID: id, Result: raw})
}

func EncodeFailure(id RequestID, code Code) ([]byte, error) {
	if strings.TrimSpace(string(id)) == "" {
		return nil, Failure(InvalidRequest)
	}
	return json.Marshal(Response{ID: id, Error: Failure(code)})
}

// DecodeResponse rejects unrelated replies and ambiguous success/error bodies.
// A bad response does not indicate whether the requested operation ran.
func DecodeResponse(expected RequestID, raw []byte) (Response, error) {
	r, err := DecodeObject[Response](raw)
	if err != nil || strings.TrimSpace(string(expected)) == "" || r.ID != expected {
		return Response{}, Failure(InvalidRequest)
	}
	if r.Error != nil {
		if r.Error.Code == "" || r.Error.Message == "" || r.Result != nil {
			return Response{}, Failure(InvalidRequest)
		}
	} else if !object(r.Result) {
		return Response{}, Failure(InvalidRequest)
	}
	return r, nil
}
