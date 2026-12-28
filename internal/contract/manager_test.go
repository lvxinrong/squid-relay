package contract

import "testing"

func TestManagerCatalog(t *testing.T) {
	board := BoardRef{"B"}
	task := TaskRef{"T"}
	draft := Draft{Body: "测试"}
	worker := WorkerRef{"W"}
	round := RoundRef{"R"}
	d := DispatchRef{"D"}
	rev := Revision{"T", "R", "V"}
	none := struct{}{}
	examples := map[Method]any{
		"workspace.get":      none,
		"workspace.overview": none,
		"board.create":       BoardSpec{Name: "设计"},
		"board.update":       UpdateBoard{board, BoardSpec{Name: "美术"}},
		"board.get":          board,
		"board.list":         none,
		"worker.register":    Registration{board, "kimi", "test"},
		"worker.get":         worker,
		"worker.inspect":     worker,
		"worker.list":        none,
		"worker.unregister":  worker,
		"task.create":        draft,
		"task.update":        UpdateTask{task, draft},
		"task.get":           task,
		"task.list":          none,
		"task.assign":        Assignment{task, board},
		"task.cancel":        task,
		"round.get":          round,
		"round.list":         task,
		"round.review":       Review{rev, 1, Rework, "修订"},
		"round.redo":         RoundAction{round, "执行报错"},
		"round.abort":        RoundAction{round, "终止"},
		"dispatch.send":      rev,
		"dispatch.get":       d,
		"dispatch.list":      round,
		"dispatch.revoke":    d,
		"dispatch.resume":    d,
		"dispatch.recover":   d,
	}
	if len(examples) != len(managerCommands) {
		t.Fatal("manager command catalog changed")
	}
	for m, payload := range examples {
		t.Run(string(m), func(t *testing.T) {
			body, err := EncodeRequest("Q", m, payload)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = DecodeRequest(Manager, body); err != nil {
				t.Fatal(err)
			}
			for _, c := range []Caller{Plugin, Adapter, Core} {
				_, err = DecodeRequest(c, body)
				requireFault(t, err, Forbidden)
			}
		})
	}
}

func TestNoPrivilegeOrIdentityOverride(t *testing.T) {
	for _, s := range []string{
		`{"request_id":"Q1","method":"worker.unregister","payload":{"worker_id":"W1","force":true}}`,
		`{"request_id":"Q1","method":"workspace.get","payload":{"workspace_id":"other"}}`,
		`{"request_id":"Q1","method":"dispatch.resume","payload":{"dispatch_id":"D1","body":"inject"}}`,
		`{"request_id":"Q1","method":"dispatch.resume","payload":{"dispatch_id":"D1","dispatch_id":"D2"}}`,
		`{"request_id":"Q1","request_id":"Q2","method":"workspace.get","payload":{}}`,
		`{"request_id":"Q1","method":"round.abort","payload":{"round_id":"R1"}}`,
	} {
		_, err := DecodeRequest(Manager, []byte(s))
		requireFault(t, err, InvalidRequest)
	}
}
