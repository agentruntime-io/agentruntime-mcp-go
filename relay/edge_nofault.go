//go:build !edgefault

package relay

// edgeFault does nothing without the edgefault build tag.
func edgeFault(EdgeFaultPoint, *edgeConn, string) {}
