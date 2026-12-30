package kimi

import (
	c "github.com/lvxinrong/squid-relay/internal/contract"
)

const (
	TerminalType   = "kimi-code"
	dispatchPrefix = "[SQUID-RELAY:DISPATCH:V1:"
	resumePrefix   = "[SQUID-RELAY:RESUME:V1:"
	bindPrefix     = "[SQUID-RELAY:BIND:V1:"
)

func validToken(s string) bool {
	if len(s) == 0 || len(s) > 128 {
		return false
	}
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' {
			continue
		}
		if i > 0 && (ch == '-' || ch == '_' || ch == '.') {
			continue
		}
		return false
	}
	return true
}

// SignalFor is the only model-bound text for a delivery. Material, binding
// details and resume history stay behind the plugin and Adapter interfaces.
func SignalFor(d c.Delivery, resume bool) (string, error) {
	if d.BindingID == "" || !validToken(string(d.DispatchID)) {
		return "", c.Failure(c.InvalidRequest)
	}
	prefix := dispatchPrefix
	if resume {
		prefix = resumePrefix
	}
	return prefix + string(d.DispatchID) + "]", nil
}

func BindSignal(code string) (string, error) {
	if !validToken(code) {
		return "", c.Failure(c.InvalidRequest)
	}
	return bindPrefix + code + "]", nil
}

func signalCandidates(d c.Delivery) ([]string, error) {
	normal, err := SignalFor(d, false)
	if err != nil {
		return nil, err
	}
	resume, err := SignalFor(d, true)
	if err != nil {
		return nil, err
	}
	return []string{normal, resume}, nil
}
