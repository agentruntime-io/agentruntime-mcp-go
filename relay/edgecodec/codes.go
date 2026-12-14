package edgecodec

// Numeric codes of the compact codec (spec 3.3). The same tables live in edge-arduino
// test/vectors/compact_codes.json for the C++ and Python ports; CodesJSON prints them.

// Opcodes (spec 3.4).
const (
	OpHello         byte = 0x01
	OpWelcome       byte = 0x02
	OpPing          byte = 0x03
	OpPong          byte = 0x04
	OpClose         byte = 0x05
	OpError         byte = 0x06
	OpSleep         byte = 0x07
	OpHealth        byte = 0x08
	OpAuth          byte = 0x09
	OpCommand       byte = 0x10
	OpAck           byte = 0x11
	OpStage         byte = 0x12
	OpOutcome       byte = 0x13
	OpRecheck       byte = 0x14
	OpJournalAck    byte = 0x15
	OpEvent         byte = 0x20
	OpEventAck      byte = 0x21
	OpEventsDropped byte = 0x22
	OpState         byte = 0x23
	OpDesired       byte = 0x24
	OpRekey         byte = 0x30
	OpRekeyAck      byte = 0x31
	OpOTA           byte = 0x38
	OpOTACancel     byte = 0x39
	OpOTAStatus     byte = 0x3A
	OpMCPRequest    byte = 0x40
	OpMCPResponse   byte = 0x41
)

// CodecVersion is the hello's codec_version.
const CodecVersion = 1

var opNames = map[byte]string{
	OpHello: "hello", OpWelcome: "welcome", OpPing: "ping", OpPong: "pong", OpClose: "close", OpError: "error",
	OpSleep: "sleep", OpHealth: "health", OpAuth: "auth", OpCommand: "command", OpAck: "ack", OpStage: "stage",
	OpOutcome: "outcome", OpRecheck: "recheck", OpJournalAck: "journal_ack", OpEvent: "event", OpEventAck: "event_ack",
	OpEventsDropped: "events_dropped", OpState: "state", OpDesired: "desired", OpRekey: "rekey", OpRekeyAck: "rekey_ack",
	OpOTA: "ota", OpOTACancel: "ota_cancel", OpOTAStatus: "ota_status", OpMCPRequest: "mcp_request",
	OpMCPResponse: "mcp_response",
}

var opByName = func() map[string]byte {
	m := map[string]byte{}
	for op, n := range opNames {
		m[n] = op
	}
	return m
}()

// mapFrames carry a CBOR map with the v2 field names (spec 3.4).
var mapFrames = map[byte]bool{OpRekey: true, OpRekeyAck: true, OpOTA: true, OpOTACancel: true, OpOTAStatus: true,
	OpMCPRequest: true, OpMCPResponse: true}

// ErrorCodes maps error codes to names (spec 3.3). Code 0 and unknown codes read as "failed".
var ErrorCodes = map[byte]string{
	1: "invalid_frame", 2: "unsupported_version", 3: "frame_too_large", 4: "invalid_capabilities", 5: "unknown_resource",
	6: "unknown_command", 7: "unknown_event", 8: "invalid_event", 9: "invalid_payload", 10: "invalid_state",
	11: "payload_too_large", 12: "rate_limited", 13: "slow_down", 14: "unavailable", 15: "not_ready", 16: "duplicate",
	17: "stale_session", 18: "expired", 19: "stale_command", 20: "superseded", 21: "journal_full", 22: "journal_busy",
	23: "storage_failed", 24: "invalid_stage", 25: "invalid_outcome", 26: "invalid_event_id", 27: "stale_generation",
	28: "invalid_args", 29: "busy", 30: "not_accepted", 31: "failed", 32: "journal_required", 33: "unsupported_transport",
	34: "unknown_type", 35: "invalid_hello", 36: "invalid_sleep", 37: "invalid_health", 38: "invalid_ack",
	39: "invalid_order", 40: "invalid_ota_status", 41: "unknown_rekey", 42: "unknown_profile", 43: "profile_mismatch",
	44: "profile_not_allowed", 45: "incompatible_profile", 46: "auth_required", 47: "heartbeat_out_of_range",
	48: "hello_timeout", 49: "json_too_deep", 50: "invalid_state_history",
}

// errorAliases maps v2 names that the compact codec folds into one code.
var errorAliases = map[string]string{"invalid_json": "invalid_frame", "unsupported_frame": "unknown_type"}

var errorByName = func() map[string]byte {
	m := map[string]byte{}
	for c, n := range ErrorCodes {
		m[n] = c
	}
	return m
}()

// ErrorCode is the numeric code of an error name (31 "failed" for a name without one).
func ErrorCode(name string) byte {
	if a, ok := errorAliases[name]; ok {
		name = a
	}
	if c, ok := errorByName[name]; ok {
		return c
	}
	return 31
}

// ErrorName is the name of an error code.
func ErrorName(code byte) string {
	if n, ok := ErrorCodes[code]; ok {
		return n
	}
	return "failed"
}

// CloseReasons maps close reason codes to names.
var CloseReasons = map[byte]string{1: "revoked", 2: "rotated", 3: "replaced", 4: "server_shutdown", 5: "reconfigured",
	6: "rekey", 7: "protocol_error", 8: "heartbeat_timeout"}

func closeCode(name string) byte {
	for c, n := range CloseReasons {
		if n == name {
			return c
		}
	}
	return 7
}

// Small enums.
var (
	stageNames    = map[byte]string{1: "received", 2: "executing"}
	outcomeNames  = map[byte]string{0: "done", 1: "failed", 2: "executing", 3: "not_executed", 4: "forgotten"}
	trackingNames = map[byte]string{0: "volatile", 1: "journal"}
	dropReasons   = map[byte]string{0: "overflow", 1: "expired", 2: "sleep"}
	unavailNames  = map[byte]string{1: "journal_required", 2: "incompatible_profile"}
	degradedBits  = []string{"budget_low", "budget_exhausted", "journal_full", "storage_failed", "outbox_full"}
)

func codeOf(m map[byte]string, name string) (byte, bool) {
	for c, n := range m {
		if n == name {
			return c, true
		}
	}
	return 0, false
}

// CodesJSON is the code tables as edge-arduino's test/vectors/compact_codes.json holds them.
func CodesJSON() map[string]any {
	str := func(m map[byte]string) map[string]string {
		out := map[string]string{}
		for c, n := range m {
			out[itoa(int(c))] = n
		}
		return out
	}
	ops := map[string]string{}
	for op, n := range opNames {
		ops[n] = hexByte(op)
	}
	return map[string]any{
		"codec_version": CodecVersion, "opcodes": ops, "errors": str(ErrorCodes), "close_reasons": str(CloseReasons),
		"stages": str(stageNames), "outcome_status": str(outcomeNames), "tracking": str(trackingNames),
		"drop_reasons": str(dropReasons), "unavailable": str(unavailNames), "degraded_bits": degradedBits,
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}

func hexByte(b byte) string {
	const h = "0123456789abcdef"
	return "0x" + string([]byte{h[b>>4], h[b&15]})
}
