package relay

// Failure-boundary points of one command in the relay (monorepo docs/architecture/EDGE_RELIABILITY_SPEC.md section
// 12.1). A build with the tag edgefault lets a test drop the connection or kill the process right after them
// (FaultHook, edge_fault.go); any other build compiles the checks away (edge_nofault.go).

// EdgeFaultPoint names a boundary.
type EdgeFaultPoint int

const (
	// EdgeFaultDispatch is boundary 2: the router received the dispatch (SendEdgeCommand, before the frame is sent).
	EdgeFaultDispatch EdgeFaultPoint = 2
	// EdgeFaultAck is boundary 8: the router got the device's ack (before anyone is told).
	EdgeFaultAck EdgeFaultPoint = 8
)

// EdgeFaultAction is what a fault hook asks for at a boundary.
type EdgeFaultAction int

const (
	EdgeFaultNone EdgeFaultAction = iota
	// EdgeFaultDrop drops the device's connection at once, without a close frame.
	EdgeFaultDrop
	// EdgeFaultKill ends the router process at once (exit status 137, as a SIGKILL would).
	EdgeFaultKill
)
