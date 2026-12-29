package supervisor

import (
	"errors"
	"fmt"
	"time"
)

// Mode selects who owns the kimi web process lifecycle.
type Mode string

const (
	// ModeManaged means the Gateway spawns and reaps the kimi web child process.
	ModeManaged Mode = "managed"
	// ModeExternal attaches to an already running kimi web process without owning it.
	ModeExternal Mode = "external"
	// ModeAdopt adopts a healthy pre-existing endpoint when present, otherwise
	// falls back to spawning a managed child.
	ModeAdopt Mode = "adopt"
)

// State is the lifecycle state exposed to management APIs.
type State string

const (
	StateStopped    State = "stopped"
	StateStarting   State = "starting"
	StateRunning    State = "running"
	StateStopping   State = "stopping"
	StateRestarting State = "restarting"
	StateExternal   State = "external"
	StateFused      State = "fused"
)

// Status is an immutable snapshot of the supervisor state.
type Status struct {
	State              State     `json:"state"`
	Mode               Mode      `json:"mode"`
	PID                int       `json:"pid"`
	Port               int       `json:"port"`
	StartedAt          time.Time `json:"started_at"`
	LastExitReason     string    `json:"last_exit_reason"`
	RestartCountWindow int       `json:"restart_count_window"`
	Fused              bool      `json:"fused"`
	ServerTokenLoaded  bool      `json:"server_token_loaded"`
	Ready              bool      `json:"ready"`
	LastError          string    `json:"last_error"`
}

var (
	// ErrOperationInProgress is returned when another Start/Stop/Restart/ResetCircuit
	// is already running on the same Supervisor.
	ErrOperationInProgress = errors.New("supervisor: operation already in progress")
	// ErrProcessBusy is the sentinel matched by BusyError for busy-session protection.
	ErrProcessBusy = errors.New("supervisor: process has busy sessions")
	// ErrStartupTimeout is returned when the startup probe exceeds StartupTimeout.
	ErrStartupTimeout = errors.New("supervisor: startup probe timed out")
	// ErrExternalManaged is returned when a lifecycle control is attempted on a
	// process the supervisor does not own.
	ErrExternalManaged = errors.New("supervisor: process is not managed by gateway")
	// ErrInvalidConfig is the sentinel wrapped by configuration validation errors.
	ErrInvalidConfig = errors.New("supervisor: invalid config")
)

// BusyError carries the number of busy sessions reported by BusyChecker.
type BusyError struct {
	BusyCount int
}

func (e *BusyError) Error() string {
	return fmt.Sprintf("supervisor: %d busy session(s); pass force to interrupt", e.BusyCount)
}

func (e *BusyError) Unwrap() error { return ErrProcessBusy }

// ExitInfo describes why a monitored child process exited.
type ExitInfo struct {
	PID      int
	ExitCode int
	Signal   string
	Reason   string
	Expected bool
}
