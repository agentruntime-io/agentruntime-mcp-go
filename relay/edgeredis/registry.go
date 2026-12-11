// Package edgeredis is the Redis connection registry of the relay's Edge device connections (monorepo
// docs/architecture/EDGE_PHASE3_SPEC.md section 6, decision D6): with it the router can run as more than one task.
//
// Keys (prefix "edge:" by default):
//
//	edge:conn:{endpoint_id}   "{task_id} {conn_id} {epoch}" of the task holding the endpoint's socket and the
//	                          session's epoch; written after the welcome; 30 s TTL, refreshed every 10 s while the
//	                          socket lives, deleted on close only by its holder
//	edge:epoch:{endpoint_id}  the highest session epoch claimed for the endpoint (24 h TTL, refreshed by its
//	                          holder): a claim with a lower epoch is refused, and an expired owner key is claimed
//	                          again only by the session whose epoch this is (reliability spec section 8.4)
//	edge:mcp:{resource_id}    "{endpoint_id} {task_id} {conn_id}" serving an mcp_server resource; same TTL and
//	                          refresh
//	edge:conn:mcp:{instance_id}, edge:conn:harness:{worker_id}
//	                          the same, for the classic relay's self-hosted MCP instances and harness workers
//	edge:tasks                sorted set of live tasks (score: last heartbeat, ms); the harness pick asks each
//	edge:rl:{name}:{window}   shared fixed-window counters (WindowIncr, WindowCount)
//
// Channels:
//
//	edge:task:{task_id}                 requests to a task
//	edge:reply:{task_id}:{request_id}   the reply to one request (each task subscribes to its own pattern once)
//	edge:all                            broadcasts (dropping a revoked endpoint's cached verify answers)
//
// A task that is killed stops refreshing; its keys expire within the TTL and the endpoint reads not_connected. Until
// then, a request to it finds no subscriber (PUBLISH answers 0) and is answered not_connected at once.
package edgeredis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/agentruntime-io/agentruntime-mcp-go/relay"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// Defaults.
const (
	DefaultPrefix = "edge:"
	DefaultTTL    = 30 * time.Second
)

// Options configure a Registry. Client is required.
type Options struct {
	Client redis.UniversalClient
	// Prefix starts every key and channel; default "edge:".
	Prefix string
	// TaskID names this task; default "{hostname}-{random}". It must differ between tasks.
	TaskID string
	// TTL of the owner keys; default 30 s. They are refreshed every TTL/3.
	TTL time.Duration
	// Logf logs; default log.Printf.
	Logf func(format string, args ...any)
}

// Registry implements relay.EdgeRegistry on Redis.
type Registry struct {
	rdb    redis.UniversalClient
	prefix string
	task   string
	ttl    time.Duration
	logf   func(string, ...any)

	mu      sync.Mutex
	owned   map[string]*claim // endpoint id -> this task's claim
	waiters map[string]chan relay.EdgeForwardReply
	ps      *redis.PubSub
	handle  relay.EdgeForwardHandler
	started bool
	stop    chan struct{}
	done    sync.WaitGroup
	closed  bool
}

type claim struct {
	conn  string
	epoch int64
	mcp   []string
}

// EpochTTL is how long the endpoint's epoch mark lives without a refresh.
const EpochTTL = 24 * time.Hour

// envelope is what travels on the channels.
type envelope struct {
	ID      string                    `json:"id"`
	From    string                    `json:"from"`
	Request *relay.EdgeForwardRequest `json:"request,omitempty"`
	Reply   *relay.EdgeForwardReply   `json:"reply,omitempty"`
	// TimeoutMs is how long the sender waits; the holder bounds its work by it.
	TimeoutMs int64 `json:"timeout_ms,omitempty"`
}

var _ relay.EdgeRegistry = (*Registry)(nil)

// New builds a Registry. Call relay.Server.SetEdgeRegistry with it to start it.
func New(o Options) (*Registry, error) {
	if o.Client == nil {
		return nil, errors.New("edgeredis: a Redis client is required")
	}
	if o.Prefix == "" {
		o.Prefix = DefaultPrefix
	}
	if o.TTL <= 0 {
		o.TTL = DefaultTTL
	}
	if o.TaskID == "" {
		host, _ := os.Hostname()
		if host == "" {
			host = "task"
		}
		o.TaskID = host + "-" + strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	}
	if strings.ContainsAny(o.TaskID, " *?[]") {
		return nil, fmt.Errorf("edgeredis: task id %q must not contain spaces or glob characters", o.TaskID)
	}
	if o.Logf == nil {
		o.Logf = log.Printf
	}
	return &Registry{rdb: o.Client, prefix: o.Prefix, task: o.TaskID, ttl: o.TTL, logf: o.Logf,
		owned: map[string]*claim{}, waiters: map[string]chan relay.EdgeForwardReply{}, stop: make(chan struct{})}, nil
}

func (r *Registry) connKey(endpointID string) string  { return r.prefix + "conn:" + endpointID }
func (r *Registry) epochKey(endpointID string) string { return r.prefix + "epoch:" + endpointID }
func (r *Registry) mcpKey(resourceID string) string   { return r.prefix + "mcp:" + resourceID }
func (r *Registry) taskChannel(task string) string    { return r.prefix + "task:" + task }
func (r *Registry) replyChannel(task, id string) string {
	return r.prefix + "reply:" + task + ":" + id
}
func (r *Registry) allChannel() string { return r.prefix + "all" }
func (r *Registry) tasksKey() string   { return r.prefix + "tasks" }

// beat records this task in the live-task set (score: now in ms) and drops tasks silent for longer than the TTL.
func (r *Registry) beat(ctx context.Context) error {
	now := time.Now()
	if err := r.rdb.ZAdd(ctx, r.tasksKey(), redis.Z{Score: float64(now.UnixMilli()), Member: r.task}).Err(); err != nil {
		return err
	}
	return r.rdb.ZRemRangeByScore(ctx, r.tasksKey(), "-inf", fmt.Sprint(now.Add(-r.ttl).UnixMilli()-1)).Err()
}

// Tasks lists the live tasks: those that beat within the TTL.
func (r *Registry) Tasks(ctx context.Context) ([]string, error) {
	min := fmt.Sprint(time.Now().Add(-r.ttl).UnixMilli())
	return r.rdb.ZRangeByScore(ctx, r.tasksKey(), &redis.ZRangeBy{Min: min, Max: "+inf"}).Result()
}

// mcpValue is an mcp index entry: the endpoint, then the holder, so a cleanup only ever removes its own entries.
func (r *Registry) mcpValue(endpointID, connID string) string {
	return endpointID + " " + r.task + " " + connID
}

// TaskID names this task.
func (r *Registry) TaskID() string { return r.task }

// Start subscribes to this task's request channel, its reply pattern and the broadcast channel, and starts the
// refresh loop. It returns once the subscriptions are confirmed, so a request published after Claim is never lost.
func (r *Registry) Start(handle relay.EdgeForwardHandler) error {
	r.mu.Lock()
	if r.started || r.closed {
		r.mu.Unlock()
		return errors.New("edgeredis: already started or closed")
	}
	r.started = true
	r.handle = handle
	r.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ps := r.rdb.Subscribe(ctx, r.taskChannel(r.task), r.allChannel())
	if err := ps.PSubscribe(ctx, r.replyChannel(r.task, "*")); err != nil {
		_ = ps.Close()
		return fmt.Errorf("edgeredis: subscribe: %w", err)
	}
	for confirmed := 0; confirmed < 3; {
		msg, err := ps.Receive(ctx)
		if err != nil {
			_ = ps.Close()
			return fmt.Errorf("edgeredis: subscribe: %w", err)
		}
		if _, ok := msg.(*redis.Subscription); ok {
			confirmed++
		}
	}
	if err := r.beat(ctx); err != nil {
		_ = ps.Close()
		return fmt.Errorf("edgeredis: task heartbeat: %w", err)
	}
	r.mu.Lock()
	r.ps = ps
	r.mu.Unlock()
	ch := ps.Channel(redis.WithChannelSize(1024))
	r.done.Add(2)
	go r.receive(ch)
	go r.refreshLoop()
	r.logf("edgeredis: task %s serving forwarded edge calls (prefix %q, ttl %s)", r.task, r.prefix, r.ttl)
	return nil
}

// Close unsubscribes and stops refreshing. Keys this task still holds expire within the TTL.
func (r *Registry) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	ps := r.ps
	close(r.stop)
	waiters := r.waiters
	r.waiters = map[string]chan relay.EdgeForwardReply{}
	r.mu.Unlock()
	var err error
	if ps != nil {
		// Unsubscribe first, so Redis stops counting this task as a receiver at once (a closed socket may linger).
		uctx, ucancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = ps.Unsubscribe(uctx)
		_ = ps.PUnsubscribe(uctx)
		_ = r.rdb.ZRem(uctx, r.tasksKey(), r.task).Err()
		ucancel()
		err = ps.Close()
	}
	r.done.Wait()
	for _, ch := range waiters {
		close(ch)
	}
	return err
}

// ---------------------------------------------------------------------------------------------------------------
// Ownership.

// claimScript sets KEYS[1] (the owner key) to ARGV[1] for ARGV[2] ms and returns {1, previous value}, unless
// KEYS[2] (the epoch mark) is above ARGV[3]: then it returns {0, current value}. It raises the mark to ARGV[3] for
// ARGV[4] ms.
var claimScript = redis.NewScript(`
local mark = tonumber(redis.call('GET', KEYS[2]) or '0')
local epoch = tonumber(ARGV[3])
local prev = redis.call('GET', KEYS[1]) or ''
if epoch < mark then return {0, prev} end
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
redis.call('SET', KEYS[2], ARGV[3], 'PX', ARGV[4])
return {1, prev}`)

// Claim sets the owner key to this task's connection and returns the previous value. With epoch > 0 it refuses
// (relay.ErrEdgeStaleClaim) when the endpoint's epoch mark is higher, and raises the mark otherwise.
func (r *Registry) Claim(ctx context.Context, endpointID, connID string, epoch int64) (relay.EdgeOwner, error) {
	me := relay.EdgeOwner{TaskID: r.task, ConnID: connID, Epoch: epoch}.String()
	var prev string
	if epoch <= 0 {
		v, err := r.rdb.SetArgs(ctx, r.connKey(endpointID), me, redis.SetArgs{TTL: r.ttl, Get: true}).Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			return relay.EdgeOwner{}, err
		}
		prev = v
	} else {
		res, err := claimScript.Run(ctx, r.rdb, []string{r.connKey(endpointID), r.epochKey(endpointID)}, me, r.ttl.Milliseconds(), epoch, EpochTTL.Milliseconds()).Slice()
		if err != nil {
			return relay.EdgeOwner{}, err
		}
		if len(res) != 2 {
			return relay.EdgeOwner{}, fmt.Errorf("edgeredis: claim answered %v", res)
		}
		prev, _ = res[1].(string)
		if ok, _ := res[0].(int64); ok == 0 {
			return relay.ParseEdgeOwner(prev), relay.ErrEdgeStaleClaim
		}
	}
	r.mu.Lock()
	r.owned[endpointID] = &claim{conn: connID, epoch: epoch}
	r.mu.Unlock()
	return relay.ParseEdgeOwner(prev), nil
}

// releaseScript deletes KEYS[1] only while it holds ARGV[1].
var releaseScript = redis.NewScript(`if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end return 0`)

// releaseOwnerScript deletes the owner key KEYS[1] only while it holds ARGV[1] ("{task} {conn}"), with or without an
// epoch after it.
var releaseOwnerScript = redis.NewScript(`
local v = redis.call('GET', KEYS[1])
if v == false then return 0 end
if v == ARGV[1] or string.sub(v, 1, string.len(ARGV[1]) + 1) == ARGV[1] .. ' ' then return redis.call('DEL', KEYS[1]) end
return 0`)

// refreshScript renews KEYS[1] while it holds ARGV[1], and claims it again when it expired meanwhile (the socket is
// still here), but only while the endpoint's epoch mark KEYS[2] is still ARGV[3] (epoch 0: no mark); 0 when another
// task or a newer session holds it now. It renews the mark too.
var refreshScript = redis.NewScript(`
local v = redis.call('GET', KEYS[1])
if v == false then
  if ARGV[3] ~= '0' and redis.call('GET', KEYS[2]) ~= ARGV[3] then return 0 end
  redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
else
  if v ~= ARGV[1] then return 0 end
  redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
if ARGV[3] ~= '0' and redis.call('GET', KEYS[2]) == ARGV[3] then redis.call('PEXPIRE', KEYS[2], ARGV[4]) end
return 1`)

// Release drops the claim while this connection holds it, and the mcp_server index entries it wrote.
func (r *Registry) Release(ctx context.Context, endpointID, connID string) error {
	r.mu.Lock()
	c := r.owned[endpointID]
	if c != nil && c.conn == connID {
		delete(r.owned, endpointID)
	}
	r.mu.Unlock()
	me := relay.EdgeOwner{TaskID: r.task, ConnID: connID}.String()
	n, err := releaseOwnerScript.Run(ctx, r.rdb, []string{r.connKey(endpointID)}, me).Int()
	if err != nil {
		return err
	}
	if n == 0 || c == nil {
		return nil // another connection holds the endpoint now; its index entries stay
	}
	for _, rid := range c.mcp {
		if err := releaseScript.Run(ctx, r.rdb, []string{r.mcpKey(rid)}, r.mcpValue(endpointID, connID)).Err(); err != nil {
			return err
		}
	}
	return nil
}

// Owner reads the owner key.
func (r *Registry) Owner(ctx context.Context, endpointID string) (relay.EdgeOwner, error) {
	v, err := r.rdb.Get(ctx, r.connKey(endpointID)).Result()
	if errors.Is(err, redis.Nil) {
		return relay.EdgeOwner{}, nil
	}
	if err != nil {
		return relay.EdgeOwner{}, err
	}
	return relay.ParseEdgeOwner(v), nil
}

// SetMCPResources records the endpoint's mcp_server resources while connID holds it.
func (r *Registry) SetMCPResources(ctx context.Context, endpointID, connID string, resourceIDs []string) error {
	r.mu.Lock()
	c := r.owned[endpointID]
	if c == nil || c.conn != connID {
		r.mu.Unlock()
		return nil
	}
	old := c.mcp
	c.mcp = append([]string(nil), resourceIDs...)
	r.mu.Unlock()
	keep := map[string]bool{}
	for _, rid := range resourceIDs {
		keep[rid] = true
		if err := r.rdb.Set(ctx, r.mcpKey(rid), r.mcpValue(endpointID, connID), r.ttl).Err(); err != nil {
			return err
		}
	}
	drop := []string{}
	for _, rid := range old {
		if !keep[rid] {
			drop = append(drop, rid)
		}
	}
	// The connection may have ended while the keys were written: Release then found nothing to delete.
	r.mu.Lock()
	cur := r.owned[endpointID]
	released := cur == nil || cur.conn != connID
	r.mu.Unlock()
	if released {
		drop = append(drop, resourceIDs...)
	}
	for _, rid := range drop {
		if err := releaseScript.Run(ctx, r.rdb, []string{r.mcpKey(rid)}, r.mcpValue(endpointID, connID)).Err(); err != nil {
			return err
		}
	}
	return nil
}

// MCPEndpoint reads the mcp_server index.
func (r *Registry) MCPEndpoint(ctx context.Context, resourceID string) (string, error) {
	v, err := r.rdb.Get(ctx, r.mcpKey(resourceID)).Result()
	if errors.Is(err, redis.Nil) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	ep, _, _ := strings.Cut(v, " ")
	return ep, nil
}

// refreshLoop renews this task's keys every TTL/3: the heartbeat of the owner keys.
func (r *Registry) refreshLoop() {
	defer r.done.Done()
	t := time.NewTicker(r.ttl / 3)
	defer t.Stop()
	for {
		select {
		case <-r.stop:
			return
		case <-t.C:
		}
		r.refresh()
	}
}

func (r *Registry) refresh() {
	{
		ctx, cancel := context.WithTimeout(context.Background(), r.ttl/3)
		if err := r.beat(ctx); err != nil {
			r.logf("edgeredis: task heartbeat failed: %v", err)
		}
		cancel()
	}
	r.mu.Lock()
	snapshot := make(map[string]claim, len(r.owned))
	for ep, c := range r.owned {
		snapshot[ep] = claim{conn: c.conn, epoch: c.epoch, mcp: append([]string(nil), c.mcp...)}
	}
	r.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), r.ttl/3)
	defer cancel()
	ttlMs := r.ttl.Milliseconds()
	for ep, c := range snapshot {
		r.mu.Lock()
		cur := r.owned[ep]
		r.mu.Unlock()
		if cur == nil || cur.conn != c.conn {
			continue // released (or replaced on this task) since the snapshot: do not claim it again
		}
		me := relay.EdgeOwner{TaskID: r.task, ConnID: c.conn, Epoch: c.epoch}.String()
		n, err := refreshScript.Run(ctx, r.rdb, []string{r.connKey(ep), r.epochKey(ep)}, me, ttlMs, c.epoch, EpochTTL.Milliseconds()).Int()
		if err != nil {
			r.logf("edgeredis: refreshing endpoint %s failed: %v", ep, err)
			continue
		}
		if n == 0 {
			// Another task holds the endpoint now (it sent this task a replace); stop refreshing it.
			r.mu.Lock()
			if cur := r.owned[ep]; cur != nil && cur.conn == c.conn {
				delete(r.owned, ep)
			}
			r.mu.Unlock()
			continue
		}
		for _, rid := range c.mcp {
			if err := r.rdb.Set(ctx, r.mcpKey(rid), r.mcpValue(ep, c.conn), r.ttl).Err(); err != nil {
				r.logf("edgeredis: refreshing mcp resource %s failed: %v", rid, err)
			}
		}
	}
}

// ---------------------------------------------------------------------------------------------------------------
// Forwarding.

// Forward publishes req on the task's channel and waits for its reply until ctx ends.
func (r *Registry) Forward(ctx context.Context, taskID string, req relay.EdgeForwardRequest) (relay.EdgeForwardReply, error) {
	id := strings.ReplaceAll(uuid.NewString(), "-", "")
	env := envelope{ID: id, From: r.task, Request: &req}
	if dl, ok := ctx.Deadline(); ok {
		env.TimeoutMs = time.Until(dl).Milliseconds()
	}
	raw, err := json.Marshal(env)
	if err != nil {
		return relay.EdgeForwardReply{}, fmt.Errorf("%w: %v", relay.ErrEdgeNotDelivered, err)
	}
	ch := make(chan relay.EdgeForwardReply, 1)
	r.mu.Lock()
	if r.closed || !r.started {
		r.mu.Unlock()
		return relay.EdgeForwardReply{}, fmt.Errorf("%w: edgeredis registry not running", relay.ErrEdgeNotDelivered)
	}
	r.waiters[id] = ch
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		delete(r.waiters, id)
		r.mu.Unlock()
	}()
	n, err := r.rdb.Publish(ctx, r.taskChannel(taskID), raw).Result()
	if err != nil {
		return relay.EdgeForwardReply{}, fmt.Errorf("%w: edgeredis publish: %v", relay.ErrEdgeNotDelivered, err)
	}
	if n == 0 {
		return relay.EdgeForwardReply{}, relay.ErrEdgeTaskGone
	}
	select {
	case reply, ok := <-ch:
		if !ok {
			return relay.EdgeForwardReply{}, errors.New("edgeredis: registry closed")
		}
		return reply, nil
	case <-ctx.Done():
		return relay.EdgeForwardReply{}, ctx.Err()
	}
}

// Broadcast publishes req to every task.
func (r *Registry) Broadcast(ctx context.Context, req relay.EdgeForwardRequest) error {
	raw, err := json.Marshal(envelope{ID: strings.ReplaceAll(uuid.NewString(), "-", ""), From: r.task, Request: &req})
	if err != nil {
		return err
	}
	return r.rdb.Publish(ctx, r.allChannel(), raw).Err()
}

func (r *Registry) receive(ch <-chan *redis.Message) {
	defer r.done.Done()
	for msg := range ch {
		var env envelope
		if err := json.Unmarshal([]byte(msg.Payload), &env); err != nil {
			r.logf("edgeredis: dropping a message on %s that is not an envelope: %v", msg.Channel, err)
			continue
		}
		switch {
		case env.Reply != nil:
			r.mu.Lock()
			w := r.waiters[env.ID]
			delete(r.waiters, env.ID)
			r.mu.Unlock()
			if w != nil {
				w <- *env.Reply
			}
		case env.Request != nil:
			if msg.Channel == r.allChannel() {
				go r.handle(context.Background(), *env.Request)
				continue
			}
			go r.serve(env)
		}
	}
}

// serve runs one request on this task and publishes the reply on the sender's per-request channel.
func (r *Registry) serve(env envelope) {
	timeout := time.Duration(env.TimeoutMs) * time.Millisecond
	if timeout <= 0 || timeout > 10*time.Minute {
		timeout = 2 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	reply := r.handle(ctx, *env.Request)
	raw, err := json.Marshal(envelope{ID: env.ID, From: r.task, Reply: &reply})
	if err != nil {
		r.logf("edgeredis: encoding the reply to %s failed: %v", env.From, err)
		return
	}
	pctx, pcancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer pcancel()
	if err := r.rdb.Publish(pctx, r.replyChannel(env.From, env.ID), raw).Err(); err != nil {
		r.logf("edgeredis: publishing the reply to %s failed: %v", env.From, err)
	}
}

// ---------------------------------------------------------------------------------------------------------------
// Shared counters (for limits that must hold across router tasks, such as the router's per-IP provisioning limit).

func (r *Registry) windowKey(name string, window time.Duration, now time.Time) string {
	return fmt.Sprintf("%srl:%s:%d", r.prefix, name, now.UnixMilli()/window.Milliseconds())
}

// WindowIncr adds one to name's count in the current fixed window (aligned to multiples of window) and returns the
// new count. The key expires after two windows.
func (r *Registry) WindowIncr(ctx context.Context, name string, window time.Duration) (int64, error) {
	if window <= 0 {
		return 0, errors.New("edgeredis: window must be positive")
	}
	key := r.windowKey(name, window, time.Now())
	pipe := r.rdb.TxPipeline()
	incr := pipe.Incr(ctx, key)
	pipe.PExpire(ctx, key, 2*window)
	if _, err := pipe.Exec(ctx); err != nil {
		return 0, err
	}
	return incr.Val(), nil
}

// WindowCount returns name's count in the current fixed window (0 when there is none).
func (r *Registry) WindowCount(ctx context.Context, name string, window time.Duration) (int64, error) {
	if window <= 0 {
		return 0, errors.New("edgeredis: window must be positive")
	}
	n, err := r.rdb.Get(ctx, r.windowKey(name, window, time.Now())).Int64()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	return n, err
}
