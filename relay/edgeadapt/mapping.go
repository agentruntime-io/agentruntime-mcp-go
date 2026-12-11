package edgeadapt

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
)

// Limits of a mapping (spec 14.3) and of the capability document it generates (contract section 3).
const (
	MaxMappingBytes     = 32 * 1024
	MaxCapabilityBytes  = 128 * 1024
	MaxSchemaBytes      = 16 * 1024
	MaxSchemaDepth      = 32
	MaxResources        = 32
	MaxCommandsPerRes   = 32
	MaxEventsPerRes     = 32
	MaxNameChars        = 200
	MaxDescriptionChars = 1000
	MaxRulesPerResource = 32
	MaxOnConnect        = 8
	DefaultTimeout      = 10 * time.Second
	MaxTimeoutS         = 300
	DefaultDedupeWindow = 2 * time.Second
	MaxDedupeWindowS    = 60
	// MaxTopicBytes keeps topics well inside MQTT's limit and Tasmota's FullTopic (100 characters).
	MaxTopicBytes = 256
)

// Delivery presets an adapted command may use (spec 14.5).
const (
	DeliveryOnlineOnly   = "online_only"
	DeliveryDesiredState = "desired_state"
)

// Confirmation kinds (spec 14.3).
const (
	ConfirmReply = "reply"
	ConfirmState = "state"
	ConfirmNone  = "none"
)

// TopicPrefix is the topic space of adapted endpoints: everything under edge/ext/{endpoint_id}/ (spec 14.2).
const TopicPrefix = "edge/ext/"

// Base is the {base} of an endpoint: edge/ext/{endpoint_id}.
func Base(endpointID string) string { return TopicPrefix + endpointID }

var (
	namePattern  = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)
	schema202012 = map[string]bool{
		"https://json-schema.org/draft/2020-12/schema":  true,
		"https://json-schema.org/draft/2020-12/schema#": true,
		"http://json-schema.org/draft/2020-12/schema":   true,
		"http://json-schema.org/draft/2020-12/schema#":  true,
	}
	classes = map[string]bool{"read_only": true, "undoable": true, "final": true}
)

// FieldError is one problem of a mapping, as control answers it in 422 invalid_adapter details.errors.
type FieldError struct {
	Path    string `json:"path"`
	Message string `json:"message"`
}

// ValidationError holds every problem found in a mapping.
type ValidationError struct {
	Errors []FieldError
}

func (e *ValidationError) Error() string {
	if len(e.Errors) == 0 {
		return "invalid adapter mapping"
	}
	msg := fmt.Sprintf("invalid adapter mapping: %s: %s", e.Errors[0].Path, e.Errors[0].Message)
	if len(e.Errors) > 1 {
		msg += fmt.Sprintf(" (and %d more)", len(e.Errors)-1)
	}
	return msg
}

// ---------------------------------------------------------------------------------------------------------------
// The stored form (spec 14.3). Unknown fields are refused.

type rawMapping struct {
	V               int                    `json:"v"`
	Template        string                 `json:"template,omitempty"`
	TemplateVersion int                    `json:"template_version,omitempty"`
	Vars            map[string]any         `json:"vars,omitempty"`
	Online          *rawOnline             `json:"online,omitempty"`
	OnConnect       []rawPublish           `json:"on_connect,omitempty"`
	Resources       map[string]rawResource `json:"resources"`
}

type rawOnline struct {
	Topic   string `json:"topic"`
	Online  string `json:"online"`
	Offline string `json:"offline"`
}

type rawResource struct {
	Name        string                `json:"name,omitempty"`
	StateSchema json.RawMessage       `json:"state_schema,omitempty"`
	State       []rawStateRule        `json:"state,omitempty"`
	Events      map[string]rawEvent   `json:"events,omitempty"`
	Commands    map[string]rawCommand `json:"commands,omitempty"`
	Desired     *rawDesired           `json:"desired,omitempty"`
}

type rawStateRule struct {
	Topic string              `json:"topic"`
	Match map[string]any      `json:"match,omitempty"`
	Root  string              `json:"root,omitempty"`
	Set   map[string]rawField `json:"set"`
	Merge bool                `json:"merge,omitempty"`
}

type rawField struct {
	Path string         `json:"path"`
	Type string         `json:"type,omitempty"`
	Map  map[string]any `json:"map,omitempty"`
	Unit string         `json:"unit,omitempty"`
}

type rawEvent struct {
	Description   string              `json:"description,omitempty"`
	Topic         string              `json:"topic"`
	Match         map[string]any      `json:"match,omitempty"`
	Root          string              `json:"root,omitempty"`
	Each          string              `json:"each,omitempty"`
	Payload       map[string]rawField `json:"payload,omitempty"`
	TS            *rawField           `json:"ts,omitempty"`
	PayloadSchema json.RawMessage     `json:"payload_schema,omitempty"`
	DedupeWindowS *float64            `json:"dedupe_window_s,omitempty"`
}

type rawCommand struct {
	Description    string          `json:"description,omitempty"`
	Class          string          `json:"class"`
	Delivery       string          `json:"delivery,omitempty"`
	MaxQueueS      *int            `json:"max_queue_s,omitempty"`
	Tracking       string          `json:"tracking,omitempty"`
	Retry          string          `json:"retry,omitempty"`
	MaxTriggerAgeS *int            `json:"max_trigger_age_s,omitempty"`
	InputSchema    json.RawMessage `json:"input_schema,omitempty"`
	Publish        *rawPublish     `json:"publish"`
	ConfirmBy      json.RawMessage `json:"confirm_by,omitempty"`
	TimeoutS       *int            `json:"timeout_s,omitempty"`
}

type rawDesired struct {
	Publish *rawPublish `json:"publish"`
}

type rawPublish struct {
	Topic string `json:"topic"`
	JSON  any    `json:"json,omitempty"`
	Text  any    `json:"text,omitempty"`
	QoS   *int   `json:"qos,omitempty"`
}

type rawReply struct {
	Topic string         `json:"topic"`
	Match map[string]any `json:"match"`
	OK    string         `json:"ok,omitempty"`
	Error string         `json:"error,omitempty"`
}

type rawStateConfirm struct {
	Field  string `json:"field"`
	Equals any    `json:"equals"`
}

// ---------------------------------------------------------------------------------------------------------------
// The compiled form.

// Mapping is a validated mapping bound to one endpoint: topics are resolved against its {base}.
type Mapping struct {
	EndpointID      string
	Base            string
	Template        string
	TemplateVersion int
	// Hash identifies the mapping's content (the hello's device.adapter.hash): sha256 of its canonical JSON, first
	// 16 hex characters.
	Hash string

	online    *onlineSpec
	onConnect []*publishSpec
	resources []*resourceSpec
	byKey     map[string]*resourceSpec
	caps      json.RawMessage
}

type onlineSpec struct {
	topic           string
	online, offline string
}

type publishSpec struct {
	topic   string
	json    any // rendered at compile time; may still hold command placeholders
	hasJSON bool
	text    any // string, or a {"$map"} object
	qos     byte
}

type fieldSpec struct {
	path *Path
	typ  string
	enum map[string]any
	unit string
}

type matchSpec struct {
	path *Path
	lit  any // may hold command placeholders (reply confirmation)
}

type stateRule struct {
	res    *resourceSpec
	topic  string
	match  []matchSpec
	root   *Path
	fields []string
	set    map[string]fieldSpec
	merge  bool
}

type eventSpec struct {
	res     *resourceSpec
	name    string
	topic   string
	match   []matchSpec
	root    *Path
	each    *Path
	fields  []string
	payload map[string]fieldSpec
	ts      *fieldSpec
	schema  *jsonschema.Resolved
	dedupe  time.Duration
}

type confirmSpec struct {
	kind string
	// reply
	topic string
	match []matchSpec
	ok    *Path
	err   *Path
	// state
	field  string
	equals any
}

type commandSpec struct {
	res      *resourceSpec
	name     string
	class    string
	delivery string
	publish  *publishSpec
	confirm  confirmSpec
	timeout  time.Duration
}

type resourceSpec struct {
	key         string
	name        string
	stateSchema *jsonschema.Resolved
	stateFields map[string]bool
	states      []*stateRule
	events      map[string]*eventSpec
	eventNames  []string
	commands    map[string]*commandSpec
	desired     *publishSpec
}

// Capabilities is the capability document the mapping declares ({"resources": [...]}), as the synthesized hello
// carries it.
func (m *Mapping) Capabilities() json.RawMessage { return append(json.RawMessage(nil), m.caps...) }

// Lib is the hello's device.lib: adapter/<template>@<version>, or adapter/custom@0 for a hand-written mapping.
func (m *Mapping) Lib() string {
	if m.Template == "" {
		return "adapter/custom@0"
	}
	return fmt.Sprintf("adapter/%s@%d", m.Template, m.TemplateVersion)
}

// Hello is the synthesized hello frame (spec 14.1): the capability document and a device block
// {"lib", "features": [], "adapter": {template, version, hash}}, with no boot, journal or storage.
func (m *Mapping) Hello() []byte {
	type adapterBlock struct {
		Template string `json:"template"`
		Version  int    `json:"version"`
		Hash     string `json:"hash"`
	}
	type device struct {
		Lib      string       `json:"lib"`
		Features []string     `json:"features"`
		Adapter  adapterBlock `json:"adapter"`
	}
	t := m.Template
	if t == "" {
		t = "custom"
	}
	return mustJSON(struct {
		V            int             `json:"v"`
		Type         string          `json:"type"`
		FW           string          `json:"fw"`
		Capabilities json.RawMessage `json:"capabilities"`
		Device       device          `json:"device"`
	}{ProtocolVersion, "hello", m.Lib(), m.caps, device{Lib: m.Lib(), Features: []string{},
		Adapter: adapterBlock{Template: t, Version: m.TemplateVersion, Hash: m.Hash}}})
}

// Validate checks a mapping as control does on save (spec 14.3) and lists every problem; nil when it is valid.
// It does not depend on the endpoint: topics are checked against a stand-in {base}.
func Validate(raw []byte) []FieldError {
	_, err := Compile(raw, "ep_validate")
	if err == nil {
		return nil
	}
	if ve, ok := err.(*ValidationError); ok {
		return ve.Errors
	}
	return []FieldError{{Path: "", Message: err.Error()}}
}

// Compile validates a mapping and binds it to an endpoint. The error is a *ValidationError listing every problem.
func Compile(raw []byte, endpointID string) (*Mapping, error) {
	c := &compiler{}
	m := c.compile(raw, endpointID)
	if len(c.errs) > 0 {
		return nil, &ValidationError{Errors: c.errs}
	}
	return m, nil
}

type compiler struct {
	errs []FieldError
	sc   *scope
	base string
}

func (c *compiler) addf(path, format string, a ...any) {
	if len(c.errs) < 100 {
		c.errs = append(c.errs, FieldError{Path: path, Message: fmt.Sprintf(format, a...)})
	}
}

func (c *compiler) compile(raw []byte, endpointID string) *Mapping {
	if len(raw) > MaxMappingBytes {
		c.addf("", "the mapping is %d bytes; at most %d", len(raw), MaxMappingBytes)
		return nil
	}
	if endpointID == "" || strings.ContainsAny(endpointID, "/+#") {
		c.addf("", "the endpoint id cannot be used in a topic")
		return nil
	}
	var rm rawMapping
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	dec.UseNumber()
	if err := dec.Decode(&rm); err != nil {
		c.addf("", "the mapping does not match the mapping format: %v", err)
		return nil
	}
	if dec.More() {
		c.addf("", "trailing data after the mapping")
		return nil
	}
	if rm.V != 1 {
		c.addf("v", "must be 1")
	}
	if rm.Template != "" && !namePattern.MatchString(rm.Template) {
		c.addf("template", "must match %s", namePattern)
	}
	if rm.Template != "" && rm.TemplateVersion < 1 {
		c.addf("template_version", "must be 1 or more with a template")
	}
	if rm.Template == "" && rm.TemplateVersion != 0 {
		c.addf("template_version", "needs template")
	}
	for k := range rm.Vars {
		if !namePattern.MatchString(k) {
			c.addf("vars."+k, "var names must match %s", namePattern)
		}
		switch k {
		case "base", "endpoint_id", "seq", "id", "args", "vars", "item":
			c.addf("vars."+k, "%q is a reserved placeholder name", k)
		}
	}
	c.base = Base(endpointID)
	c.sc = &scope{base: c.base, endpointID: endpointID, vars: rm.Vars}
	m := &Mapping{EndpointID: endpointID, Base: c.base, Template: rm.Template, TemplateVersion: rm.TemplateVersion,
		byKey: map[string]*resourceSpec{}}

	if rm.Online != nil {
		m.online = &onlineSpec{topic: c.inboundTopic("online.topic", rm.Online.Topic)}
		var err error
		if m.online.online, err = c.sc.renderText(rm.Online.Online); err != nil {
			c.addf("online.online", "%v", err)
		}
		if m.online.offline, err = c.sc.renderText(rm.Online.Offline); err != nil {
			c.addf("online.offline", "%v", err)
		}
		if m.online.online == "" || m.online.offline == "" || m.online.online == m.online.offline {
			c.addf("online", "online and offline must be two different payloads")
		}
	}
	if len(rm.OnConnect) > MaxOnConnect {
		c.addf("on_connect", "at most %d publishes", MaxOnConnect)
	}
	for i, p := range rm.OnConnect {
		if ps := c.publish(fmt.Sprintf("on_connect[%d]", i), &p, nil, false); ps != nil {
			m.onConnect = append(m.onConnect, ps)
		}
	}

	if len(rm.Resources) == 0 {
		c.addf("resources", "at least one resource")
	}
	if len(rm.Resources) > MaxResources {
		c.addf("resources", "at most %d resources", MaxResources)
	}
	for _, rawKey := range sortedKeys(rm.Resources) {
		rr := rm.Resources[rawKey]
		key, err := c.sc.renderText(rawKey)
		path := "resources." + rawKey
		if err != nil {
			c.addf(path, "%v", err)
			continue
		}
		if !namePattern.MatchString(key) {
			c.addf(path, "resource key %q must match %s", key, namePattern)
			continue
		}
		if m.byKey[key] != nil {
			c.addf(path, "resource key %q is used twice", key)
			continue
		}
		res := c.resource(path, key, &rr)
		m.byKey[key] = res
		m.resources = append(m.resources, res)
	}
	sort.Slice(m.resources, func(i, j int) bool { return m.resources[i].key < m.resources[j].key })

	canon, err := json.Marshal(rm) // maps marshal with sorted keys: a stable form of the stored mapping
	if err == nil {
		sum := sha256.Sum256(canon)
		m.Hash = hex.EncodeToString(sum[:8])
	}
	if len(c.errs) == 0 {
		m.caps = c.capabilities(m, &rm)
	}
	return m
}

func (c *compiler) resource(path, key string, rr *rawResource) *resourceSpec {
	res := &resourceSpec{key: key, events: map[string]*eventSpec{}, commands: map[string]*commandSpec{}}
	var err error
	if res.name, err = c.sc.renderText(rr.Name); err != nil {
		c.addf(path+".name", "%v", err)
	}
	if len([]rune(res.name)) > MaxNameChars {
		c.addf(path+".name", "at most %d characters", MaxNameChars)
	}
	if len(rr.StateSchema) > 0 {
		res.stateSchema = c.schema(path+".state_schema", rr.StateSchema)
		res.stateFields = schemaProperties(rr.StateSchema)
		if res.stateFields == nil {
			c.addf(path+".state_schema", "must declare properties (every set field is one of them)")
		}
	}
	if len(rr.State) > 0 && len(rr.StateSchema) == 0 {
		c.addf(path+".state", "state rules need a state_schema")
	}
	if len(rr.State) > MaxRulesPerResource {
		c.addf(path+".state", "at most %d rules", MaxRulesPerResource)
	}
	for i := range rr.State {
		if r := c.stateRule(fmt.Sprintf("%s.state[%d]", path, i), res, &rr.State[i]); r != nil {
			res.states = append(res.states, r)
		}
	}
	if len(rr.Events) > MaxEventsPerRes {
		c.addf(path+".events", "at most %d events", MaxEventsPerRes)
	}
	for _, name := range sortedKeys(rr.Events) {
		ev := rr.Events[name]
		ep := path + ".events." + name
		if !namePattern.MatchString(name) {
			c.addf(ep, "event names must match %s", namePattern)
			continue
		}
		if e := c.event(ep, res, name, &ev); e != nil {
			res.events[name] = e
			res.eventNames = append(res.eventNames, name)
		}
	}
	if len(rr.Commands) > MaxCommandsPerRes {
		c.addf(path+".commands", "at most %d commands", MaxCommandsPerRes)
	}
	for _, name := range sortedKeys(rr.Commands) {
		cmd := rr.Commands[name]
		cp := path + ".commands." + name
		if !namePattern.MatchString(name) {
			c.addf(cp, "command names must match %s", namePattern)
			continue
		}
		if cs := c.command(cp, res, name, &cmd); cs != nil {
			res.commands[name] = cs
		}
	}
	if rr.Desired != nil {
		if rr.Desired.Publish == nil {
			c.addf(path+".desired.publish", "required")
		} else if len(rr.StateSchema) == 0 {
			c.addf(path+".desired", "a desired publish needs a state_schema (its {args.*} are the desired state's fields)")
		} else {
			res.desired = c.publish(path+".desired.publish", rr.Desired.Publish, res.stateFields, true)
		}
	}
	if len(res.states) == 0 && len(res.events) == 0 && len(res.commands) == 0 {
		c.addf(path, "a resource needs at least one state rule, event or command")
	}
	return res
}

func (c *compiler) stateRule(path string, res *resourceSpec, r *rawStateRule) *stateRule {
	sr := &stateRule{res: res, merge: r.Merge, set: map[string]fieldSpec{}}
	sr.topic = c.inboundTopic(path+".topic", r.Topic)
	sr.match = c.matches(path+".match", r.Match)
	sr.root = c.optPath(path+".root", r.Root)
	if len(r.Set) == 0 {
		c.addf(path+".set", "at least one field")
	}
	for _, name := range sortedKeys(r.Set) {
		f := r.Set[name]
		fp := path + ".set." + name
		if res.stateFields != nil && !res.stateFields[name] {
			c.addf(fp, "%q is not a property of state_schema", name)
		}
		if fs, ok := c.field(fp, &f, false); ok {
			sr.set[name] = fs
			sr.fields = append(sr.fields, name)
		}
	}
	return sr
}

func (c *compiler) event(path string, res *resourceSpec, name string, e *rawEvent) *eventSpec {
	es := &eventSpec{res: res, name: name, payload: map[string]fieldSpec{}, dedupe: DefaultDedupeWindow}
	if len([]rune(e.Description)) > MaxDescriptionChars {
		c.addf(path+".description", "at most %d characters", MaxDescriptionChars)
	}
	es.topic = c.inboundTopic(path+".topic", e.Topic)
	es.match = c.matches(path+".match", e.Match)
	es.root = c.optPath(path+".root", e.Root)
	es.each = c.optPath(path+".each", e.Each)
	for _, fname := range sortedKeys(e.Payload) {
		f := e.Payload[fname]
		if fs, ok := c.field(path+".payload."+fname, &f, false); ok {
			es.payload[fname] = fs
			es.fields = append(es.fields, fname)
		}
	}
	if e.TS != nil {
		if fs, ok := c.field(path+".ts", e.TS, true); ok {
			es.ts = &fs
		}
	}
	if len(e.PayloadSchema) > 0 {
		es.schema = c.schema(path+".payload_schema", e.PayloadSchema)
	}
	if e.DedupeWindowS != nil {
		w := *e.DedupeWindowS
		if w < 0 || w > MaxDedupeWindowS {
			c.addf(path+".dedupe_window_s", "from 0 to %d", MaxDedupeWindowS)
		}
		es.dedupe = time.Duration(w * float64(time.Second))
	}
	return es
}

func (c *compiler) command(path string, res *resourceSpec, name string, rc *rawCommand) *commandSpec {
	cs := &commandSpec{res: res, name: name, class: rc.Class, delivery: rc.Delivery, timeout: DefaultTimeout}
	if len([]rune(rc.Description)) > MaxDescriptionChars {
		c.addf(path+".description", "at most %d characters", MaxDescriptionChars)
	}
	if !classes[rc.Class] {
		c.addf(path+".class", "must be read_only, undoable or final")
	}
	// Delivery is restricted on adapted devices (spec 14.5): no device journal and no device-side dedupe.
	switch rc.Delivery {
	case "":
		cs.delivery = DeliveryOnlineOnly
	case DeliveryOnlineOnly, DeliveryDesiredState:
	default:
		c.addf(path+".delivery", "an adapted device takes online_only or desired_state; %q needs a device journal or device dedupe", rc.Delivery)
	}
	if rc.MaxQueueS != nil {
		switch q := *rc.MaxQueueS; {
		case q < 0 || q > 86400:
			c.addf(path+".max_queue_s", "from 0 to 86400")
		case q != 0 && cs.delivery == DeliveryOnlineOnly:
			c.addf(path+".max_queue_s", "must be 0 or absent with online_only")
		}
	}
	switch rc.Tracking {
	case "", "volatile":
	case "journal":
		c.addf(path+".tracking", "journal tracking needs a device journal; adapted devices have none")
	default:
		c.addf(path+".tracking", "unknown tracking %q", rc.Tracking)
	}
	switch rc.Retry {
	case "", "never":
	case "idempotent":
		if cs.delivery != DeliveryDesiredState {
			c.addf(path+".retry", "only desired_state retries (idempotent); online_only never does")
		}
	default:
		c.addf(path+".retry", "an adapted device takes retry never (or idempotent with desired_state)")
	}
	if rc.MaxTriggerAgeS != nil && (*rc.MaxTriggerAgeS < 1 || *rc.MaxTriggerAgeS > 86400) {
		c.addf(path+".max_trigger_age_s", "from 1 to 86400")
	}
	if rc.TimeoutS != nil {
		if *rc.TimeoutS < 1 || *rc.TimeoutS > MaxTimeoutS {
			c.addf(path+".timeout_s", "from 1 to %d", MaxTimeoutS)
		}
		cs.timeout = time.Duration(*rc.TimeoutS) * time.Second
	}
	argKeys := map[string]bool{} // no input_schema: the command takes no arguments
	if len(rc.InputSchema) > 0 {
		c.schema(path+".input_schema", rc.InputSchema)
		argKeys = schemaProperties(rc.InputSchema) // nil: properties not declared, any name allowed
	}
	if rc.Publish == nil {
		c.addf(path+".publish", "required")
	} else {
		cs.publish = c.publish(path+".publish", rc.Publish, argKeys, true)
	}
	cs.confirm = c.confirm(path+".confirm_by", rc.ConfirmBy, res, argKeys)
	return cs
}

func (c *compiler) confirm(path string, raw json.RawMessage, res *resourceSpec, argKeys map[string]bool) confirmSpec {
	t := bytes.TrimSpace(raw)
	if len(t) == 0 || string(t) == `"none"` || string(t) == "null" {
		return confirmSpec{kind: ConfirmNone}
	}
	var form map[string]json.RawMessage
	if json.Unmarshal(t, &form) != nil || len(form) != 1 {
		c.addf(path, `must be "none" or an object with exactly one of reply, state, none`)
		return confirmSpec{kind: ConfirmNone}
	}
	cmdScope := c.commandScope(argKeys)
	for kind, body := range form {
		switch kind {
		case ConfirmNone:
			return confirmSpec{kind: ConfirmNone}
		case ConfirmReply:
			var rr rawReply
			if err := strictDecode(body, &rr); err != nil {
				c.addf(path+".reply", "%v", err)
				return confirmSpec{kind: ConfirmNone}
			}
			cf := confirmSpec{kind: ConfirmReply}
			cf.topic = c.inboundTopic(path+".reply.topic", rr.Topic)
			if len(rr.Match) == 0 {
				c.addf(path+".reply.match", "a reply needs a match (usually on {seq} or {id})")
			}
			cf.match = c.matchesIn(path+".reply.match", rr.Match, cmdScope)
			cf.ok = c.optPath(path+".reply.ok", rr.OK)
			cf.err = c.optPath(path+".reply.error", rr.Error)
			return cf
		case ConfirmState:
			var sc rawStateConfirm
			if err := strictDecode(body, &sc); err != nil {
				c.addf(path+".state", "%v", err)
				return confirmSpec{kind: ConfirmNone}
			}
			if res.stateFields == nil || !res.stateFields[sc.Field] {
				c.addf(path+".state.field", "%q is not a property of the resource's state_schema", sc.Field)
			}
			eq, err := cmdScope.renderValue(normalize(sc.Equals))
			if err != nil {
				c.addf(path+".state.equals", "%v", err)
			}
			return confirmSpec{kind: ConfirmState, field: sc.Field, equals: eq}
		default:
			c.addf(path, "unknown confirmation %q (reply, state, none)", kind)
		}
	}
	return confirmSpec{kind: ConfirmNone}
}

// commandScope is the compile scope with command placeholders allowed but left unresolved.
func (c *compiler) commandScope(argKeys map[string]bool) *scope {
	cs := *c.sc
	cs.command = true
	cs.argsKeys = argKeys
	cs.args = nil
	return &cs
}

// publish compiles a publish. inCommand allows {seq}, {id} and {args.*} (checked against argKeys) in the payload.
func (c *compiler) publish(path string, p *rawPublish, argKeys map[string]bool, inCommand bool) *publishSpec {
	ps := &publishSpec{qos: 1}
	ps.topic = c.outboundTopic(path+".topic", p.Topic)
	if p.QoS != nil {
		if *p.QoS != 0 && *p.QoS != 1 {
			c.addf(path+".qos", "0 or 1")
		}
		ps.qos = byte(*p.QoS)
	}
	sc := c.sc
	if inCommand {
		sc = c.commandScope(argKeys)
	}
	if (p.JSON == nil) == (p.Text == nil) {
		c.addf(path, "exactly one of json and text")
		return nil
	}
	if p.JSON != nil {
		v, err := sc.renderValue(normalize(p.JSON))
		if err != nil {
			c.addf(path+".json", "%v", err)
			return nil
		}
		ps.json, ps.hasJSON = v, true
	} else {
		switch t := normalize(p.Text).(type) {
		case string:
			v, err := sc.renderString(t)
			if err != nil {
				c.addf(path+".text", "%v", err)
				return nil
			}
			ps.text = v
		case map[string]any:
			if _, ok := t["$map"]; !ok {
				c.addf(path+".text", "text is a string or a $map object")
				return nil
			}
			v, err := sc.renderValue(t)
			if err != nil {
				c.addf(path+".text", "%v", err)
				return nil
			}
			ps.text = v
		default:
			c.addf(path+".text", "text is a string or a $map object")
			return nil
		}
	}
	if !inCommand {
		// Outside a command nothing may be left to resolve.
		left := map[string]bool{}
		placeholdersIn(ps.json, left)
		placeholdersIn(ps.text, left)
		for name := range left {
			c.addf(path, "{%s} is only allowed in a command's publish", name)
		}
	}
	return ps
}

func (c *compiler) field(path string, f *rawField, isTS bool) (fieldSpec, bool) {
	fs := fieldSpec{typ: f.Type, unit: f.Unit}
	fs.path = c.path(path+".path", f.Path)
	if !fieldTypes[f.Type] {
		c.addf(path+".type", "boolean, number, integer, string or enum")
	}
	if f.Type == TypeEnum {
		if len(f.Map) == 0 {
			c.addf(path+".map", "enum needs a map (device value -> our value)")
		}
		fs.enum = map[string]any{}
		for k, v := range f.Map {
			rk, err := c.sc.renderText(k)
			if err != nil {
				c.addf(path+".map", "%v", err)
				continue
			}
			rv, err := c.sc.renderValue(normalize(v))
			if err != nil {
				c.addf(path+".map", "%v", err)
				continue
			}
			fs.enum[rk] = rv
		}
	} else if len(f.Map) > 0 {
		c.addf(path+".map", "only enum takes a map")
	}
	if isTS {
		if f.Unit != "s" && f.Unit != "ms" {
			c.addf(path+".unit", "s or ms")
		}
		if f.Type != "" && f.Type != TypeNumber && f.Type != TypeInteger {
			c.addf(path+".type", "a timestamp is a number")
		}
	} else if f.Unit != "" {
		c.addf(path+".unit", "only ts takes a unit")
	}
	return fs, fs.path != nil
}

func (c *compiler) path(path, src string) *Path {
	s, err := c.sc.renderText(src)
	if err != nil {
		c.addf(path, "%v", err)
		return nil
	}
	if s == "" {
		c.addf(path, "required")
		return nil
	}
	p, err := CompilePath(s)
	if err != nil {
		c.addf(path, "%v", err)
		return nil
	}
	return p
}

func (c *compiler) optPath(path, src string) *Path {
	if src == "" {
		return nil
	}
	return c.path(path, src)
}

func (c *compiler) matches(path string, m map[string]any) []matchSpec {
	return c.matchesIn(path, m, c.sc)
}

func (c *compiler) matchesIn(path string, m map[string]any, sc *scope) []matchSpec {
	var out []matchSpec
	for _, k := range sortedKeys(m) {
		p := c.path(path+"."+k, k)
		lit, err := sc.renderValue(normalize(m[k]))
		if err != nil {
			c.addf(path+"."+k, "%v", err)
			continue
		}
		if p != nil {
			out = append(out, matchSpec{path: p, lit: lit})
		}
	}
	return out
}

// inboundTopic resolves a topic a device publishes on: inside {base}/, wildcards + and # allowed (# last).
func (c *compiler) inboundTopic(path, src string) string {
	t := c.topic(path, src)
	if t == "" {
		return ""
	}
	levels := strings.Split(t, "/")
	for i, l := range levels {
		if strings.ContainsAny(l, "+#") && len(l) > 1 {
			c.addf(path, "a wildcard fills a whole topic level")
			return ""
		}
		if l == "#" && i != len(levels)-1 {
			c.addf(path, "# only at the end")
			return ""
		}
	}
	return t
}

// outboundTopic resolves a topic the adapter publishes on: inside {base}/, no wildcards.
func (c *compiler) outboundTopic(path, src string) string {
	t := c.topic(path, src)
	if t != "" && strings.ContainsAny(t, "+#") {
		c.addf(path, "a publish topic has no + or #")
		return ""
	}
	return t
}

func (c *compiler) topic(path, src string) string {
	t, err := c.sc.renderText(src)
	if err != nil {
		c.addf(path, "%v", err)
		return ""
	}
	if left := placeholderRE.FindString(t); left != "" {
		c.addf(path, "%s cannot be used in a topic", left)
		return ""
	}
	if !strings.HasPrefix(t, c.base+"/") || len(t) == len(c.base)+1 {
		c.addf(path, "topics must start with {base}/ (edge/ext/{endpoint_id}/)")
		return ""
	}
	// {base} itself must not be widened by a wildcard level.
	if strings.ContainsAny(c.base, "+#") {
		c.addf(path, "the endpoint id cannot be used in a topic")
		return ""
	}
	if len(t) > MaxTopicBytes {
		c.addf(path, "at most %d bytes", MaxTopicBytes)
		return ""
	}
	if strings.Contains(t, "//") || strings.ContainsRune(t, 0) {
		c.addf(path, "empty topic levels and NUL are not allowed")
		return ""
	}
	return t
}

// schema checks one schema against the capability rules of contract section 3 and compiles it.
func (c *compiler) schema(path string, raw json.RawMessage) *jsonschema.Resolved {
	if len(raw) > MaxSchemaBytes {
		c.addf(path, "at most %d bytes", MaxSchemaBytes)
		return nil
	}
	var tree any
	if json.Unmarshal(raw, &tree) != nil {
		c.addf(path, "must be JSON")
		return nil
	}
	if _, ok := tree.(map[string]any); !ok {
		c.addf(path, "must be a JSON object")
		return nil
	}
	if msg := schemaProblem(tree, 0); msg != "" {
		c.addf(path, "%s", msg)
		return nil
	}
	s, err := compileSchema(raw)
	if err != nil {
		c.addf(path, "does not compile as JSON Schema 2020-12: %v", err)
		return nil
	}
	return s
}

func compileSchema(raw json.RawMessage) (*jsonschema.Resolved, error) {
	var s jsonschema.Schema
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, err
	}
	return s.Resolve(nil)
}

// schemaProblem applies the reference rules: $schema only 2020-12, $ref/$dynamicRef/$recursiveRef local (#...),
// $id not absolute, nesting at most MaxSchemaDepth.
func schemaProblem(v any, depth int) string {
	if depth > MaxSchemaDepth {
		return fmt.Sprintf("nested deeper than %d levels", MaxSchemaDepth)
	}
	switch x := v.(type) {
	case map[string]any:
		for k, e := range x {
			if s, ok := e.(string); ok {
				switch k {
				case "$schema":
					if !schema202012[s] {
						return "$schema may only name draft 2020-12"
					}
				case "$ref", "$dynamicRef", "$recursiveRef":
					if !strings.HasPrefix(s, "#") {
						return k + " must start with # (nothing is ever loaded)"
					}
				case "$id":
					if strings.Contains(s, "://") || strings.HasPrefix(s, "urn:") {
						return "$id may not be an absolute URI"
					}
				}
			}
			if msg := schemaProblem(e, depth+1); msg != "" {
				return msg
			}
		}
	case []any:
		for _, e := range x {
			if msg := schemaProblem(e, depth+1); msg != "" {
				return msg
			}
		}
	}
	return ""
}

// schemaProperties lists the names under a schema's top-level properties; nil when it has none.
func schemaProperties(raw json.RawMessage) map[string]bool {
	var s struct {
		Properties map[string]json.RawMessage `json:"properties"`
	}
	if json.Unmarshal(raw, &s) != nil || s.Properties == nil {
		return nil
	}
	out := make(map[string]bool, len(s.Properties))
	for k := range s.Properties {
		out[k] = true
	}
	return out
}

// capabilities builds the capability document from the compiled mapping (contract section 3 fields only).
func (c *compiler) capabilities(m *Mapping, rm *rawMapping) json.RawMessage {
	type cmdDoc struct {
		Description    string          `json:"description,omitempty"`
		Class          string          `json:"class"`
		Delivery       string          `json:"delivery"`
		MaxQueueS      *int            `json:"max_queue_s,omitempty"`
		Tracking       string          `json:"tracking,omitempty"`
		Retry          string          `json:"retry,omitempty"`
		MaxTriggerAgeS *int            `json:"max_trigger_age_s,omitempty"`
		InputSchema    json.RawMessage `json:"input_schema,omitempty"`
	}
	type evDoc struct {
		Description   string          `json:"description,omitempty"`
		PayloadSchema json.RawMessage `json:"payload_schema,omitempty"`
	}
	type resDoc struct {
		Key          string            `json:"key"`
		ResourceType string            `json:"resource_type"`
		Name         string            `json:"name,omitempty"`
		Commands     map[string]cmdDoc `json:"commands,omitempty"`
		Events       map[string]evDoc  `json:"events,omitempty"`
		StateSchema  json.RawMessage   `json:"state_schema,omitempty"`
	}
	// Map each compiled key back to its raw entry (keys may hold placeholders).
	rawByKey := map[string]rawResource{}
	for rawKey, rr := range rm.Resources {
		if k, err := c.sc.renderText(rawKey); err == nil {
			rawByKey[k] = rr
		}
	}
	doc := struct {
		Resources []resDoc `json:"resources"`
	}{}
	for _, res := range m.resources {
		rr := rawByKey[res.key]
		rd := resDoc{Key: res.key, ResourceType: "device", Name: res.name, StateSchema: compactJSON(rr.StateSchema)}
		if len(rr.Commands) > 0 {
			rd.Commands = map[string]cmdDoc{}
			for name, rc := range rr.Commands {
				rd.Commands[name] = cmdDoc{Description: rc.Description, Class: rc.Class, Delivery: res.commands[name].delivery,
					MaxQueueS: rc.MaxQueueS, Tracking: rc.Tracking, Retry: rc.Retry, MaxTriggerAgeS: rc.MaxTriggerAgeS,
					InputSchema: compactJSON(rc.InputSchema)}
			}
		}
		if len(rr.Events) > 0 {
			rd.Events = map[string]evDoc{}
			for name, ev := range rr.Events {
				rd.Events[name] = evDoc{Description: ev.Description, PayloadSchema: compactJSON(ev.PayloadSchema)}
			}
		}
		doc.Resources = append(doc.Resources, rd)
	}
	b := mustJSON(doc)
	if len(b) > MaxCapabilityBytes {
		c.addf("", "the generated capability document is %d bytes; at most %d", len(b), MaxCapabilityBytes)
	}
	return b
}

func compactJSON(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return nil
	}
	var b bytes.Buffer
	if json.Compact(&b, raw) != nil {
		return raw
	}
	return b.Bytes()
}

// normalize turns json.Number-free decoded values into the json.Number form the renderer and comparisons use.
func normalize(v any) any {
	switch x := v.(type) {
	case float64:
		return json.Number(formatText(x))
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = normalize(e)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[k] = normalize(e)
		}
		return out
	}
	return v
}

func strictDecode(raw json.RawMessage, v any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	dec.UseNumber()
	return dec.Decode(v)
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}
