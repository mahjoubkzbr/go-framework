// Package queue runs slow work asynchronously in background worker processes
// so HTTP requests can respond immediately.
//
// Define a job as a struct holding its input data with a Handle(ctx
// context.Context) error method, register the job type in
// laravel.Options.Jobs, dispatch it with [Dispatch], and run queue:work to
// process it:
//
//	_, err := queue.Dispatch(r, jobs.ProcessPodcast{PodcastID: podcast.ID})
//
// Use [OnConnection], [OnQueue], [Delay], [DelayUntil], [OnGroup], and
// [DeduplicationID] to customize routing and timing, or compose multiple jobs
// with [NewChain] and [NewBatch].
//
// A struct field tagged queue:"model" may hold a model, a pointer to a model,
// or a slice of models. The queue stores only each model's primary key and
// reloads the rows from the default database's writer connection before Handle
// runs, so a worker finds rows created right before dispatch even when read
// replicas are configured. For a model on another database, name its
// connection in the tag, such as queue:"model,connection=reporting". By
// default, if a referenced row no longer exists when the job runs, the worker
// deletes the job without running it. Set [Options.FailWhenMissingModels] to
// fail the job with a [*MissingModelsError] instead.
//
// A job's Handle method returns nil on success, an error to fail and retry
// according to its [Options], or the sentinel errors from [Release], [Delete],
// or [Fail] to control what happens next.
package queue

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"time"

	"go.laravel.com/cache"
	"go.laravel.com/db"
	"go.laravel.com/internal/fake"
	"go.laravel.com/internal/scope"
)

// Config configures a [Queue] created by [New]. The laravel package builds
// this automatically from the application's configuration and options.
type Config struct {
	// Default names the connection used when a dispatch does not specify one.
	Default string
	// Connections maps connection names to their backend drivers and default
	// queues.
	Connections map[string]Connection
	// Testing routes every dispatch to the Default connection regardless of
	// the connection named by the dispatch, so tests execute all jobs on the
	// default (usually sync) connection.
	Testing bool
	// Jobs lists a zero value of each job and callback type the queue may
	// serialize and run, such as jobs.ProcessPodcast{}.
	Jobs []any
	// Cache stores shared queue state including debounced dispatches, error
	// counts, and the restart and pause signals used by queue:restart and
	// queue:pause. If nil, [New] uses an in-memory cache.
	Cache *cache.Cache
	// Failed stores jobs that have failed permanently. If nil, permanently
	// failed jobs are not recorded.
	Failed *FailedJobs
	// Batches persists job batch progress. If nil, dispatching a batch returns
	// an error.
	Batches *BatchStore
	// Databases maps database connection names to their [*db.DB] handles for
	// reloading fields tagged queue:"model". Use "" for the default database.
	Databases map[string]*db.DB
	// Logger receives errors from failed jobs and workers. If nil, [New] uses
	// [slog.Default].
	Logger *slog.Logger
	// Events receives [JobProcessed] after each worker run and [JobFailed]
	// after a job fails permanently. If nil, no events are emitted.
	Events func(ctx context.Context, event any)
	// Unit wraps ctx to start a fresh unit of work for each job attempt,
	// shared across the job's middleware and Failed method. If nil, jobs run
	// with the caller's context.
	Unit func(ctx context.Context) context.Context
}

// Connection pairs a [Driver] backend with the default queue name used when a
// dispatch does not specify one. If Driver implements [io.Closer],
// [Queue.Close] closes it when the application shuts down.
type Connection struct {
	// Driver stores and reserves jobs for this connection.
	Driver Driver
	// Queue is the default queue name for this connection, or "default" when
	// empty.
	Queue string
}

// SyncDriver runs each job synchronously in the calling process during
// dispatch and returns the job's error directly.
var SyncDriver Driver = syncDriver{}

// DiscardDriver drops every dispatched job without storing or running it.
var DiscardDriver Driver = discardDriver{}

// Queue dispatches jobs, chains, and batches. Configuration methods such as
// [Queue.Connection], [Queue.OnQueue], and [Queue.Delay] return a new copy so
// a Queue can be shared safely across goroutines. Obtain the application's
// Queue from a context with [From].
type Queue struct {
	// shared is nil for the queue of a [Chain] or [PendingBatch] that a
	// package function started, which dispatches on the queue of the
	// application that its dispatch's ctx carries.
	shared *shared
	settings
}

// settings choose where and when a dispatch's jobs go.
type settings struct {
	connection      string
	queue           string
	delay           time.Duration
	until           time.Time
	group           string
	deduplicationID string
}

type shared struct {
	cfg     Config
	fake    fake.Slot[*activeFake]
	byName  map[string]*definition
	byType  map[reflect.Type]*definition
	cache   *cache.Cache
	logger  *slog.Logger
	testing bool
}

// New constructs a [Queue] from cfg. It returns a joined error if any job or
// callback type has an invalid signature, two types share a job name, a model
// tag references an unknown database connection, or [Config.Default] is not in
// [Config.Connections].
func New(cfg Config) (*Queue, error) {
	s := &shared{
		cfg:     cfg,
		byName:  map[string]*definition{},
		byType:  map[reflect.Type]*definition{},
		cache:   cfg.Cache,
		logger:  cfg.Logger,
		testing: cfg.Testing,
	}
	if s.cache == nil {
		s.cache = cache.New(cache.NewMemoryStore(), "")
	}
	if s.logger == nil {
		s.logger = slog.Default()
	}

	var errs []error
	for _, job := range cfg.Jobs {
		d, err := define(job)
		switch {
		case err != nil:
			errs = append(errs, fmt.Errorf("queue: %w", err))
		case s.byName[d.name] != nil && s.byName[d.name].typ != d.typ:
			errs = append(errs, fmt.Errorf("queue: %s and %s are both named %s: give one a JobName method", s.byName[d.name].typ, d.typ, d.name))
		default:
			s.byName[d.name], s.byType[d.typ] = d, d
		}
		if d != nil && d.models != nil {
			if err := d.models.check(d.name, cfg.Databases); err != nil {
				errs = append(errs, err)
			}
		}
	}
	if _, ok := cfg.Connections[cfg.Default]; !ok {
		errs = append(errs, fmt.Errorf("laravel: QUEUE_CONNECTION is set to %q, which isn't a queue connection: use one of %v", cfg.Default, slices.Sorted(maps.Keys(cfg.Connections))))
	}

	return &Queue{shared: s}, errors.Join(errs...)
}

// Connection returns a copy of q that dispatches to the named connection. It
// panics if no connection with that name is configured.
func (q *Queue) Connection(name string) *Queue {
	s := q.settings
	s.connection = name

	return q.with(s)
}

// onConnection sets the target connection on q, deferring validation until
// dispatch when q is a package-started placeholder without a shared queue.
func (q *Queue) onConnection(name string) *Queue {
	if q.shared != nil {
		return q.Connection(name)
	}
	copied := *q
	copied.connection = name

	return &copied
}

// with returns a copy of q that dispatches with s. It panics when s names
// a connection that q doesn't have.
func (q *Queue) with(s settings) *Queue {
	if _, ok := q.shared.cfg.Connections[s.connection]; s.connection != "" && !ok {
		panic(fmt.Sprintf("queue: there is no queue connection named %q: add it to config.Queue.Connections", s.connection))
	}
	copied := *q
	copied.settings = s

	return &copied
}

// in returns q, or for the queue of a chain or batch that a package
// function started, the queue of the application that ctx carries, with
// q's settings. function names the exported function that needed it.
func (q *Queue) in(ctx context.Context, function string) *Queue {
	if q.shared != nil {
		return q
	}

	return from(ctx, function).with(q.settings)
}

// adopt returns other, or for the queue of a chain or batch that a package
// function started, q with other's settings, so a chain or batch that's a
// step of another dispatches on its queue.
func (q *Queue) adopt(other *Queue) *Queue {
	if other.shared != nil {
		return other
	}

	return q.with(other.settings)
}

// OnQueue returns a copy of q that dispatches to the named queue instead of
// the job's or connection's default queue.
func (q *Queue) OnQueue(name string) *Queue {
	copied := *q
	copied.queue = name

	return &copied
}

// Delay returns a copy of q whose dispatched jobs wait d before becoming
// available to workers. Jobs on [SyncDriver] still run immediately.
func (q *Queue) Delay(d time.Duration) *Queue {
	copied := *q
	copied.delay, copied.until = d, time.Time{}

	return &copied
}

// DelayUntil returns a copy of q whose dispatched jobs wait until t on the
// application's clock before becoming available to workers. If t is in the
// past, jobs become available immediately.
func (q *Queue) DelayUntil(t time.Time) *Queue {
	copied := *q
	copied.delay, copied.until = 0, t

	return &copied
}

// delayAt returns how long q's jobs wait when they're pushed at the time
// ctx's clock reads.
func (q *Queue) delayAt(ctx context.Context) time.Duration {
	if q.until.IsZero() {
		return q.delay
	}

	return max(q.until.Sub(scope.Now(ctx)), 0)
}

// OnGroup returns a copy of q whose dispatched jobs, including every job in a
// chain or batch, belong to the named SQS message group. On an SQS FIFO queue,
// jobs in the same group run one at a time in dispatch order. On a standard
// SQS queue, the group enables fair queueing across groups. Other drivers
// ignore the group.
func (q *Queue) OnGroup(group string) *Queue {
	copied := *q
	copied.group = group

	return &copied
}

// DeduplicationID returns a copy of q that assigns id as the SQS FIFO message
// deduplication ID, causing SQS to drop duplicate dispatches with the same ID
// within five minutes. Without a deduplication ID, each job receives a unique
// ID automatically. Other drivers ignore this setting.
//
// A deduplication ID applies to a single job. For a [Chain], it attaches to
// the first job. Calling [Queue.Bulk] or dispatching a [PendingBatch] with
// more than one job returns an error, because a FIFO queue would keep only the
// first job.
func (q *Queue) DeduplicationID(id string) *Queue {
	copied := *q
	copied.deduplicationID = id

	return &copied
}

// deduplicates fails when q would give its deduplication ID to more than
// one of the jobs it dispatches together.
func (q *Queue) deduplicates(jobs int) error {
	if q.deduplicationID == "" || jobs <= 1 {
		return nil
	}

	return fmt.Errorf("queue: the deduplication ID %s would go to %d jobs, and a FIFO queue keeps only the first: dispatch each job with an ID of its own", q.deduplicationID, jobs)
}

// payload stores the job e, in the message group and with the
// deduplication ID that q gives it.
func (q *Queue) payload(ctx context.Context, e encoded) *payload {
	p := newPayload(ctx, e)
	p.Group, p.DeduplicationID = q.group, q.deduplicationID

	return p
}

// Close closes every connection driver that implements [io.Closer], closing
// each shared driver instance once. The application calls Close on shutdown.
func (q *Queue) Close() error {
	var errs []error
	closed := map[io.Closer]bool{}
	for _, name := range slices.Sorted(maps.Keys(q.shared.cfg.Connections)) {
		closer, ok := q.shared.cfg.Connections[name].Driver.(io.Closer)
		if !ok || closed[closer] {
			continue
		}
		closed[closer] = true
		errs = append(errs, closer.Close())
	}

	return errors.Join(errs...)
}

// CheckConnection verifies that the named connection exists and has a working
// driver. It returns an error if the connection is not configured or uses a
// driver created by [Unavailable]. Applications call this during startup so a
// missing driver fails at boot rather than on the first dispatch.
func (q *Queue) CheckConnection(name string) error {
	conn, ok := q.shared.cfg.Connections[name]
	if !ok {
		return fmt.Errorf("queue: there is no queue connection named %q: add it to config.Queue.Connections", name)
	}
	if unavailable, ok := conn.Driver.(unavailableDriver); ok {
		return unavailable.err
	}

	return nil
}

// DefaultConnection returns the name of the default queue connection.
func (q *Queue) DefaultConnection() string {
	return q.shared.cfg.Default
}

// Dispatch pushes job onto its configured connection and returns its [JobID].
// On [SyncDriver], the job runs immediately in the current process and
// Dispatch returns its error. Inside a database transaction, the job is pushed
// after the outermost transaction commits and is discarded if it rolls back.
//
// If the job sets [Options.Unique] or [Options.UniqueFor], Dispatch acquires a
// lock in the default cache store before pushing and returns a [JobID] without
// pushing when another dispatch already holds the lock.
//
// If the job sets [Options.DebounceFor], each dispatch waits for that duration
// before running. If a later dispatch with the same DebounceID arrives before
// the earlier one runs, the worker discards the earlier job so only the latest
// dispatch executes.
func (q *Queue) Dispatch(ctx context.Context, job any) (JobID, error) {
	e, options, err := q.encode(job)
	if err != nil {
		return "", err
	}
	out := q.routed(ctx, e, options)

	return e.ID, db.AfterCommit(ctx, func(ctx context.Context) error {
		return q.send(ctx, out, q.delayAt(ctx))
	})
}

// DispatchSync runs job immediately in the current process with its middleware
// and returns its error, bypassing asynchronous drivers, uniqueness, and
// debouncing.
func (q *Queue) DispatchSync(ctx context.Context, job any) error {
	e, options, err := q.encode(job)
	if err != nil {
		return err
	}
	p := newPayload(ctx, e)
	p.DebounceID = ""
	p.Unique = nil
	out := routed{p: p, value: e.value, options: options, connection: "sync", queue: cmp.Or(q.queue, options.Queue, "default")}
	if q.recorded(ctx, out, 0) {
		return nil
	}
	_, err = q.runOnce(ctx, out)

	return err
}

// Bulk dispatches multiple jobs in as few backend round trips as possible and
// returns their [JobID] values in order. Each entry in jobs may be a single job
// or a typed slice of jobs (such as []jobs.ImportChunk). Jobs with a delay,
// uniqueness, debouncing, or a sync driver are sent individually because
// [BulkPusher.PushBulk] sends immediate payloads. If a push fails partway
// through, earlier jobs may already be queued. Use [Queue.Batch] to track a
// group of jobs together.
func (q *Queue) Bulk(ctx context.Context, jobs ...any) ([]JobID, error) {
	jobs = flattenJobs(jobs)
	if err := q.deduplicates(len(jobs)); err != nil {
		return nil, err
	}
	all := make([]routed, len(jobs))
	ids := make([]JobID, len(jobs))
	for i, job := range jobs {
		e, options, err := q.encode(job)
		if err != nil {
			return nil, err
		}
		all[i] = q.routed(ctx, e, options)
		ids[i] = e.ID
	}

	return ids, db.AfterCommit(ctx, func(ctx context.Context) error {
		return q.pushAll(ctx, all)
	})
}

// flattenJobs expands any unnamed slice values (such as []jobs.ImportChunk) in
// jobs so callers can pass typed slices directly to Bulk, NewBatch, and
// NewChain without converting them to []any.
func flattenJobs(jobs []any) []any {
	var out []any
	for i, item := range jobs {
		rv := reflect.ValueOf(item)
		if isUnnamedSlice(rv) {
			if out == nil {
				out = make([]any, 0, len(jobs)+rv.Len()-1)
				out = append(out, jobs[:i]...)
			}
			out = appendFlattened(out, rv)
			continue
		}
		if out != nil {
			out = append(out, item)
		}
	}
	if out != nil {
		return out
	}

	return jobs
}

func isUnnamedSlice(v reflect.Value) bool {
	return v.IsValid() && v.Kind() == reflect.Slice && v.Type().PkgPath() == ""
}

func appendFlattened(out []any, rv reflect.Value) []any {
	for i := range rv.Len() {
		item := rv.Index(i).Interface()
		if nested := reflect.ValueOf(item); isUnnamedSlice(nested) {
			out = appendFlattened(out, nested)
		} else {
			out = append(out, item)
		}
	}

	return out
}

// routed is a job ready to send: its payload, the value it was encoded
// from, the value's options, and the connection and queue it goes to.
type routed struct {
	p                 *payload
	value             any
	options           Options
	connection, queue string
}

// routed returns the job e, with options, routed as q's settings choose.
func (q *Queue) routed(ctx context.Context, e encoded, options Options) routed {
	connection, queue := q.routeTo(q.connection, cmp.Or(q.queue, options.Queue))

	return routed{p: q.payload(ctx, e), value: e.value, options: options, connection: connection, queue: queue}
}

// pushAll pushes Bulk's jobs, grouping those of one connection and queue.
func (q *Queue) pushAll(ctx context.Context, all []routed) error {
	delay := q.delayAt(ctx)
	type route struct{ connection, queue string }
	var group [][]byte
	var target route
	flush := func() error {
		if len(group) == 0 {
			return nil
		}
		driver := q.shared.cfg.Connections[target.connection].Driver
		payloads := group
		group = nil
		if bulk, ok := driver.(BulkPusher); ok {
			return bulk.PushBulk(ctx, target.queue, payloads)
		}
		for _, payload := range payloads {
			if err := driver.Push(ctx, target.queue, payload, 0); err != nil {
				return err
			}
		}

		return nil
	}
	for _, job := range all {
		driver := q.shared.cfg.Connections[job.connection].Driver
		if q.recorded(ctx, job, delay) {
			continue
		}
		if job.p.Unique != nil || job.p.DebounceID != "" || driver == SyncDriver || delay > 0 {
			if err := flush(); err != nil {
				return err
			}
			if err := q.send(ctx, job, delay); err != nil {
				return err
			}
			continue
		}
		if next := (route{job.connection, job.queue}); target != next {
			if err := flush(); err != nil {
				return err
			}
			target = next
		}
		data, err := job.p.marshal(ctx)
		if err != nil {
			return err
		}
		group = append(group, data)
	}

	return flush()
}

// Sizes returns job counts for the named connection and queue. It returns
// false with a nil error when the connection's driver does not implement
// [Sizer]. Pass an empty queue name to inspect the connection's default queue.
func (q *Queue) Sizes(ctx context.Context, connection, queue string) (Sizes, bool, error) {
	conn, ok := q.shared.cfg.Connections[connection]
	if !ok {
		return Sizes{}, false, fmt.Errorf("queue: there is no queue connection named %q", connection)
	}
	sizer, ok := conn.Driver.(Sizer)
	if !ok {
		return Sizes{}, false, nil
	}
	sizes, err := sizer.Sizes(ctx, cmp.Or(queue, conn.Queue))

	return sizes, err == nil, err
}

// Clear deletes all jobs waiting on the named connection and queue and returns
// the number of deleted jobs. Pass an empty queue name to clear the
// connection's default queue.
func (q *Queue) Clear(ctx context.Context, connection, queue string) (int64, error) {
	conn, ok := q.shared.cfg.Connections[connection]
	if !ok {
		return 0, fmt.Errorf("queue: there is no queue connection named %q", connection)
	}

	return conn.Driver.Clear(ctx, cmp.Or(queue, conn.Queue))
}

// Delays reports whether jobs dispatched to connection wait on a backend queue
// for a worker rather than running immediately on [SyncDriver]. Pass an empty
// name to check the default connection. When [Config.Testing] is enabled,
// Delays checks the default connection just as dispatches do.
func (q *Queue) Delays(connection string) bool {
	connection, _ = q.routeTo(connection, "")

	return q.shared.cfg.Connections[connection].Driver != SyncDriver
}

// QueueOf returns the default queue name for connection and reports whether
// that connection is configured.
func (q *Queue) QueueOf(connection string) (string, bool) {
	conn, ok := q.shared.cfg.Connections[connection]

	return cmp.Or(conn.Queue, "default"), ok
}

// Failed returns the [*FailedJobs] store configured for permanently failed
// jobs, or nil if failed job storage is disabled.
func (q *Queue) Failed() *FailedJobs {
	return q.shared.cfg.Failed
}

// encode finds the job's type and encodes its data, and returns the job's
// options.
func (q *Queue) encode(job any) (encoded, Options, error) {
	d, err := q.definitionOf(job)
	if err != nil {
		return encoded{}, Options{}, err
	}
	if !d.handle.IsValid() {
		return encoded{}, Options{}, fmt.Errorf("queue: %s is a callback, not a job: give it to a batch's Then, Catch, or Finally, or a chain's Catch", d.typ)
	}
	data, err := d.marshal(job)
	if err != nil {
		return encoded{}, Options{}, fmt.Errorf("queue: the job %s couldn't be encoded: %w", d.name, err)
	}
	options := optionsOf(job)
	if err := options.validate(d.typ); err != nil {
		return encoded{}, Options{}, fmt.Errorf("queue: %w", err)
	}
	e := encoded{ID: JobID(NewID()), Job: d.name, Data: data, value: job}
	if ttl, ok := options.uniqueTTL(); ok {
		id := ""
		if unique, ok := job.(interface{ UniqueID() string }); ok {
			id = unique.UniqueID()
		}
		e.Unique = &uniqueLock{ID: uniqueID(id), TTL: int64(ttl)}
	}
	if options.DebounceFor > 0 {
		e.DebounceID = d.name
		if debounced, ok := job.(interface{ DebounceID() string }); ok {
			e.DebounceID = debounced.DebounceID()
		}
	}

	return e, options, nil
}

// encodeCallback encodes a batch's or chain's callback.
func (q *Queue) encodeCallback(callback any) (encoded, error) {
	d, err := q.definitionOf(callback)
	if err != nil {
		return encoded{}, err
	}
	data, err := d.marshal(callback)
	if err != nil {
		return encoded{}, fmt.Errorf("queue: the callback %s couldn't be encoded: %w", d.name, err)
	}

	return encoded{ID: JobID(NewID()), Job: d.name, Data: data, value: callback}, nil
}

func (q *Queue) definitionOf(job any) (*definition, error) {
	d, ok := q.shared.byType[reflect.TypeOf(job)]
	if !ok {
		return nil, fmt.Errorf("queue: %T isn't a job the application knows: add %T{} to laravel.Options.Jobs", job, job)
	}

	return d, nil
}

// options returns the options of the job named name that data stores, as
// JobOptions reports them on the job read back without its models. A job
// that doesn't decode has the zero options, and fails for good when it
// runs.
func (q *Queue) options(name string, data []byte) Options {
	d, ok := q.shared.byName[name]
	if !ok || !d.hasOptions {
		return Options{}
	}
	job, _, err := d.read(data)
	if err != nil {
		return Options{}
	}

	return optionsOf(d.value(job))
}

// routeTo returns the connection a job named for connection goes to, and
// its queue: queue, or else the connection's.
func (q *Queue) routeTo(connection, queue string) (string, string) {
	connection = cmp.Or(connection, q.shared.cfg.Default)
	own := q.shared.cfg.Connections[connection].Queue
	if q.shared.testing {
		connection = q.shared.cfg.Default
	}

	return connection, cmp.Or(queue, own, q.shared.cfg.Connections[connection].Queue, "default")
}

// send pushes the job, or runs it on the sync connection.
func (q *Queue) send(ctx context.Context, job routed, delay time.Duration) error {
	if q.recorded(ctx, job, delay) {
		return nil
	}
	p := job.p
	conn, ok := q.shared.cfg.Connections[job.connection]
	if !ok {
		return fmt.Errorf("queue: the job's connection %s isn't a queue connection anymore", job.connection)
	}
	driver := conn.Driver
	if driver == DiscardDriver {
		return nil
	}
	if driver == SyncDriver {
		p.DebounceID = ""
		_, err := q.runOnce(ctx, job)
		return err
	}
	delay, claim, err := q.claimDebounce(ctx, p, job.options, delay)
	if err != nil {
		return err
	}
	_, err = q.pushPayload(ctx, driver, job.queue, p, delay, func() ([]byte, error) {
		return p.marshal(ctx)
	})
	if err != nil && claim != nil {
		claim(ctx)
	}

	return err
}

// pushPayload acquires p's unique lock (if any), encodes p with encode, and
// pushes it to driver. It returns false with a nil error when another dispatch
// already holds the unique lock, and releases the lock if encoding or pushing
// fails or panics.
func (q *Queue) pushPayload(ctx context.Context, driver Driver, queue string, p *payload, delay time.Duration, encode func() ([]byte, error)) (bool, error) {
	acquired, release, err := q.acquireUnique(ctx, p)
	if err != nil || !acquired {
		return acquired, err
	}
	handedOff := false
	defer func() {
		if !handedOff && release != nil {
			release()
		}
	}()

	data, err := encode()
	if err != nil {
		return false, err
	}
	if err := driver.Push(ctx, queue, data, delay); err != nil {
		return false, err
	}
	handedOff = true

	return true, nil
}
