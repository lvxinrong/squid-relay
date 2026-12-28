package contract

// Code is stable across processes. Do not infer a retry policy from a message.
type Code string

const (
	InvalidRequest Code = "INVALID_REQUEST"
	Forbidden      Code = "FORBIDDEN"
	Conflict       Code = "CONFLICT"
	WorkerBusy     Code = "WORKER_BUSY"
	Unavailable    Code = "UNAVAILABLE"
	OutcomeUnknown Code = "OUTCOME_UNKNOWN"
	Internal       Code = "INTERNAL"
)

// Fault is the only error representation on the wire. Keep wrapped errors
// inside the originating process. These messages never interpolate input.
type Fault struct {
	Code    Code   `json:"code"`
	Message string `json:"message"`
}

func (f *Fault) Error() string { return string(f.Code) }

func Failure(code Code) *Fault {
	var msg string
	switch code {
	case InvalidRequest:
		msg = "请求格式或参数无效"
	case Forbidden:
		msg = "不允许此操作"
	case Conflict:
		msg = "请求内容或状态版本冲突"
	case WorkerBusy:
		msg = "目标会话正在执行其他任务"
	case Unavailable:
		msg = "通信端不可用"
	case OutcomeUnknown:
		msg = "结果未明，请按原编号核实"
	default:
		code, msg = Internal, "内部错误"
	}
	return &Fault{Code: code, Message: msg}
}
