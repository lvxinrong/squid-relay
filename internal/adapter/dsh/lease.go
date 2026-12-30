package dsh

import (
	"encoding/json"
	"os"
)

const leaseSuffix = ".lease.json"

type leaseInfo struct {
	Schema     int    `json:"schema"`
	Protocol   int    `json:"protocol"`
	HostID     string `json:"host_id"`
	InstanceID string `json:"instance_id"`
	PID        int    `json:"pid"`
	Status     string `json:"status"`
	StartedAt  int64  `json:"started_at"`
	StoppedAt  int64  `json:"stopped_at"`
	Version    string `json:"version"`
}

type offlineEvidence struct {
	explicit    bool
	fingerprint string
	instanceID  string
}

func readLeaseFile(socketPath string) (leaseInfo, bool) {
	raw, err := os.ReadFile(socketPath + leaseSuffix)
	if err != nil {
		return leaseInfo{}, false
	}
	var lease leaseInfo
	if err := json.Unmarshal(raw, &lease); err != nil {
		return leaseInfo{}, false
	}
	if lease.Schema != 1 || lease.InstanceID == "" || lease.PID <= 0 {
		return leaseInfo{}, false
	}
	return lease, true
}

// detectOffline classifies explicit host unavailability only from the plugin
// durable lease: a clean stopped status, or a recorded host PID that is gone.
// A missing socket alone, a live PID with a refused socket, or a corrupt lease
// remain non-explicit transport failures.
func detectOffline(socketPath string) offlineEvidence {
	lease, ok := readLeaseFile(socketPath)
	if !ok {
		return offlineEvidence{}
	}
	switch lease.Status {
	case "stopped":
		return offlineEvidence{
			explicit:    true,
			fingerprint: lease.InstanceID + ":stopped",
			instanceID:  lease.InstanceID,
		}
	case "running":
		if processAlive(lease.PID) {
			return offlineEvidence{}
		}
		return offlineEvidence{
			explicit:    true,
			fingerprint: lease.InstanceID + ":dead",
			instanceID:  lease.InstanceID,
		}
	}
	return offlineEvidence{}
}
