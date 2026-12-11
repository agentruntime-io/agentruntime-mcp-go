//go:build edgefault

package relay

import (
	"log"
	"os"
)

// FaultHook, in a build with the tag edgefault only, is asked at each failure boundary (EdgeFaultPoint) of a
// command, with the endpoint and the command id, and may drop the connection or kill the process there (section
// 12.1). Set it before the relay serves connections; nil asks for nothing.
var FaultHook func(point EdgeFaultPoint, endpointID, commandID string) EdgeFaultAction

// edgeFaultExit ends the process for EdgeFaultKill; tests of the hook itself replace it.
var edgeFaultExit = func() { os.Exit(137) }

func edgeFault(point EdgeFaultPoint, ec *edgeConn, commandID string) {
	h := FaultHook
	if h == nil {
		return
	}
	switch h(point, ec.ep.EndpointID, commandID) {
	case EdgeFaultDrop:
		log.Printf("relay: edgefault: dropping endpoint %s at boundary %d (command %s)", ec.ep.EndpointID, point, commandID)
		ec.base.Close()
	case EdgeFaultKill:
		log.Printf("relay: edgefault: killing the process at boundary %d (endpoint %s, command %s)", point, ec.ep.EndpointID, commandID)
		edgeFaultExit()
	}
}
