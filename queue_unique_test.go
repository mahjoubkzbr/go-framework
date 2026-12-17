package laravel_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/cache"
	"go.laravel.com/config"
	"go.laravel.com/db"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/laraveltest"
	"go.laravel.com/queue"
	"go.laravel.com/queuetest"
)

type uniqueGarbageJob struct {
	Key string
}

func (uniqueGarbageJob) JobOptions() queue.Options {
	return queue.Options{Unique: true, Tries: 2}
}

func (j uniqueGarbageJob) Handle(ctx context.Context) error {
	if queue.AttemptOf(ctx).Number() == 1 {
		return queue.Release(30 * time.Second)
	}
	// A dispatch during processing must still see the lock.
	if _, err := queue.Dispatch(ctx, uniqueGarbageJob{Key: j.Key}); err != nil {
		return err
	}
	note(j.Key, "collected")

	return nil
}

type uniqueIndexJob struct {
	Key  string
	ID   int
	Fail int
}

func (uniqueIndexJob) JobOptions() queue.Options {
	return queue.Options{
		UniqueFor: time.Hour,
		Tries:     2,
		Backoff:   []time.Duration{10 * time.Second},
	}
}

func (j uniqueIndexJob) UniqueID() string {
	return strconv.Itoa(j.ID)
}

func (j uniqueIndexJob) Handle(ctx context.Context) error {
	attempt := queue.AttemptOf(ctx).Number()
	note(j.Key, fmt.Sprintf("%d:%d", j.ID, attempt))
	if attempt <= j.Fail {
		return errors.New("index unavailable")
	}

	return nil
}

type uniqueWaitingJob struct {
	Key  string
	Wait bool
}

func (uniqueWaitingJob) JobOptions() queue.Options {
	return queue.Options{Unique: true}
}

var waitingChannels struct {
	sync.Mutex
	m map[string]chan struct{}
}

func registerWaiter(key string) chan struct{} {
	ch := make(chan struct{}, 1)
	waitingChannels.Lock()
	if waitingChannels.m == nil {
		waitingChannels.m = map[string]chan struct{}{}
	}
	waitingChannels.m[key] = ch
	waitingChannels.Unlock()

	return ch
}

func signalWaiter(key string) {
	waitingChannels.Lock()
	ch := waitingChannels.m[key]
	waitingChannels.Unlock()
	if ch != nil {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (j uniqueWaitingJob) Handle(ctx context.Context) error {
	if j.Wait {
		signalWaiter(j.Key)
		<-ctx.Done()
		return ctx.Err()
	}
	note(j.Key, "rebuilt")

	return nil
}

type uniqueFileJob struct {
	Key  string
	Path string
}

func (uniqueFileJob) JobOptions() queue.Options {
	return queue.Options{Unique: true}
}

func (j uniqueFileJob) UniqueID() string {
	return j.Path
}

func (j uniqueFileJob) Handle(ctx context.Context) error {
	note(j.Key, j.Path)

	return nil
}

type blockingPushDriver struct {
	started chan struct{}
}

func (d *blockingPushDriver) Push(ctx context.Context, _ string, _ []byte, _ time.Duration) error {
	select {
	case d.started <- struct{}{}:
	default:
	}
	<-ctx.Done()

	return ctx.Err()
}

func (*blockingPushDriver) Reserve(context.Context, []string) (queue.Reserved, error) {
	return nil, nil
}

func (*blockingPushDriver) Clear(context.Context, string) (int64, error) { return 0, nil }

var uniqueTestJobs = []any{
	uniqueGarbageJob{},
	uniqueIndexJob{},
	uniqueWaitingJob{},
	uniqueFileJob{},
	noteJob{},
}

func uniqueQueueOptions(cfg *config.Config) laravel.Options {
	return laravel.Options{
		Config:  cfg,
		Jobs:    uniqueTestJobs,
		Drivers: databaseDrivers,
	}
}

func pendingCount(t *testing.T, ctx context.Context, conn *db.DB) int {
	t.Helper()
	n, err := db.Table("apptest_jobs").On(conn).Count(ctx)
	if err != nil {
		t.Fatal(err)
	}

	return n
}

func TestUniqueDispatchesShareALockAcrossApplications(t *testing.T) {
	url := "sqlite://" + filepath.Join(t.TempDir(), "unique.sqlite")
	conn, err := db.Open(db.Config{URL: url}, sqlite.Driver)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	newClient := func() *laraveltest.Client {
		cfg := laraveltest.Config()
		cfg.Database.URL = url
		cfg.Cache.Store = "database"
		pointAtQueueTables(cfg)
		return laraveltest.New(t, uniqueQueueOptions(cfg))
	}

	createQueueTables(t, conn)
	first := newClient().Freeze()
	if err := cache.CreateTables(first.Context()); err != nil {
		t.Fatal(err)
	}
	second := newClient().Freeze()
	key := noteKey(t)

	var wg sync.WaitGroup
	for _, client := range []*laraveltest.Client{first, second} {
		wg.Go(func() {
			if _, err := queue.Dispatch(client.Context(), uniqueGarbageJob{Key: key}); err != nil {
				t.Errorf("Dispatch failed: %v", err)
			}
		})
	}
	wg.Wait()

	if got := pendingCount(t, first.Context(), conn); got != 1 {
		t.Fatalf("pending jobs = %d, want 1", got)
	}

	// Attempt 1 releases for 30s; lock stays held across applications.
	first.Command("queue:work --stop-when-empty --max-jobs=1").AssertSuccessful()
	if _, err := queue.Dispatch(second.Context(), uniqueGarbageJob{Key: key}); err != nil {
		t.Fatal(err)
	}
	if got := pendingCount(t, first.Context(), conn); got != 1 {
		t.Fatalf("pending jobs after release = %d, want 1", got)
	}

	// Attempt 2 dispatches itself while running (still locked), completes, and releases the lock.
	first.Travel(30 * time.Second)
	second.Travel(30 * time.Second)
	first.Command("queue:work --stop-when-empty --max-jobs=1").AssertSuccessful()
	if got := noted(key); !slices.Equal(got, []string{"collected"}) {
		t.Fatalf("noted = %q, want [collected]", got)
	}
	if got := pendingCount(t, first.Context(), conn); got != 0 {
		t.Fatalf("pending jobs after finish = %d, want 0", got)
	}

	// Now a fresh dispatch succeeds.
	if _, err := queue.Dispatch(second.Context(), uniqueGarbageJob{Key: key}); err != nil {
		t.Fatal(err)
	}
	if got := pendingCount(t, first.Context(), conn); got != 1 {
		t.Fatalf("pending jobs after unlock = %d, want 1", got)
	}
}

func TestUniqueJobsKeepLocksDuringBackoffAndReleaseOnSuccessOrFailure(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		useQueueTables(t, cfg, conn)
		cfg.Cache.Store = "database"
		client := laraveltest.New(t, uniqueQueueOptions(cfg)).Freeze()
		ctx := client.Context()

		key := noteKey(t)
		if _, err := queue.Dispatch(ctx, uniqueIndexJob{Key: key, ID: 1, Fail: 1}); err != nil {
			t.Fatal(err)
		}
		failedID, err := queue.Dispatch(ctx, uniqueIndexJob{Key: key, ID: 2, Fail: 2})
		if err != nil {
			t.Fatal(err)
		}

		// Both fail attempt 1 and wait 10s; Bulk sees both locks still held.
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if _, err := queue.Bulk(ctx, uniqueIndexJob{Key: key, ID: 1}, uniqueIndexJob{Key: key, ID: 2}); err != nil {
			t.Fatal(err)
		}
		if got := pendingCount(t, ctx, conn); got != 2 {
			t.Fatalf("pending jobs during backoff = %d, want 2", got)
		}

		// After backoff: ID 1 succeeds, ID 2 fails permanently; both locks release.
		client.Travel(10 * time.Second)
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if got, want := noted(key), []string{"1:1", "2:1", "1:2", "2:2"}; !slices.Equal(got, want) {
			t.Fatalf("noted = %q, want %q", got, want)
		}
		failedJobs, err := queue.From(ctx).Failed().All(ctx)
		if err != nil || len(failedJobs) != 1 || failedJobs[0].ID != failedID {
			t.Fatalf("failed jobs = %+v, err = %v, want %s", failedJobs, err, failedID)
		}

		// Both IDs can now be dispatched again.
		if _, err := queue.Dispatch(ctx, uniqueIndexJob{Key: key, ID: 1}); err != nil {
			t.Fatal(err)
		}
		if _, err := queue.Dispatch(ctx, uniqueIndexJob{Key: key, ID: 2}); err != nil {
			t.Fatal(err)
		}
		if got := pendingCount(t, ctx, conn); got != 2 {
			t.Fatalf("pending jobs after unlock = %d, want 2", got)
		}

		// Retrying ID 2 fails while the fresh ID 2 holds the lock, leaving failed_jobs intact.
		retryCmd := "queue:retry " + string(failedID)
		client.Command(retryCmd).AssertExitCode(1)
		if failedJobs, _ = queue.From(ctx).Failed().All(ctx); len(failedJobs) != 1 {
			t.Fatalf("failed jobs after blocked retry = %d, want 1", len(failedJobs))
		}

		// Once ID 2 finishes, queue:retry succeeds and reacquires a fresh lock.
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		client.Command(retryCmd).AssertSuccessful()
		if _, err := queue.Dispatch(ctx, uniqueIndexJob{Key: key, ID: 2}); err != nil {
			t.Fatal(err)
		}
		if got := pendingCount(t, ctx, conn); got != 1 {
			t.Fatalf("pending jobs after retry = %d, want 1", got)
		}
	})
}

func TestUniqueJobFinishingAfterExpiryDoesNotUnlockNewerDispatch(t *testing.T) {
	url := "sqlite://" + filepath.Join(t.TempDir(), "expiry.sqlite")
	conn, err := db.Open(db.Config{URL: url}, sqlite.Driver)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	cfg := laraveltest.Config()
	cfg.Database.URL = url
	useQueueTables(t, cfg, conn)

	client := laraveltest.New(t, uniqueQueueOptions(cfg)).Freeze()
	ctx, key := client.Context(), noteKey(t)

	if _, err := queue.Dispatch(ctx, uniqueIndexJob{Key: key, ID: 1}); err != nil {
		t.Fatal(err)
	}
	client.Travel(time.Hour - time.Second)
	if _, err := queue.Dispatch(ctx, uniqueIndexJob{Key: key, ID: 1}); err != nil {
		t.Fatal(err)
	}
	if got := pendingCount(t, ctx, conn); got != 1 {
		t.Fatalf("pending jobs before expiry = %d, want 1", got)
	}

	client.Travel(time.Second)
	if _, err := queue.Dispatch(ctx, uniqueIndexJob{Key: key, ID: 1}); err != nil {
		t.Fatal(err)
	}
	if got := pendingCount(t, ctx, conn); got != 2 {
		t.Fatalf("pending jobs after expiry = %d, want 2", got)
	}

	// Processing the first job must not release the second job's lock.
	client.Command("queue:work --stop-when-empty --max-jobs=1").AssertSuccessful()
	if _, err := queue.Dispatch(ctx, uniqueIndexJob{Key: key, ID: 1}); err != nil {
		t.Fatal(err)
	}
	if got := pendingCount(t, ctx, conn); got != 1 {
		t.Fatalf("pending jobs after stale job finished = %d, want 1", got)
	}
}

func TestUniqueIDsOfAnyLengthOrCaseLockSeparately(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		useQueueTables(t, cfg, conn)
		cfg.Cache.Store = "database"
		client := laraveltest.New(t, uniqueQueueOptions(cfg)).Freeze()
		ctx, key := client.Context(), noteKey(t)

		// Two URLs longer than the lock table's 255-character key that differ
		// only at the end, and paths that differ only by case or accents.
		url := "https://shop.example.com/catalog/" + strings.Repeat("category/", 30) + "?page="
		paths := []string{url + "1", url + "2", "files/Report-A", "files/report-a", "users/José", "users/Jose"}
		for range 2 {
			for _, path := range paths {
				if _, err := queue.Dispatch(ctx, uniqueFileJob{Key: key, Path: path}); err != nil {
					t.Fatal(err)
				}
			}
		}
		if got := pendingCount(t, ctx, conn); got != len(paths) {
			t.Fatalf("pending jobs = %d, want %d", got, len(paths))
		}

		// Each job releases its own lock when it finishes, so every path can be dispatched again.
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if got := noted(key); !slices.Equal(got, paths) {
			t.Fatalf("noted = %q, want %q", got, paths)
		}
		client.AssertDatabaseCount("apptest_cache_locks", 0)
		for _, path := range paths {
			if _, err := queue.Dispatch(ctx, uniqueFileJob{Key: key, Path: path}); err != nil {
				t.Fatal(err)
			}
		}
		if got := pendingCount(t, ctx, conn); got != len(paths) {
			t.Fatalf("pending jobs after unlock = %d, want %d", got, len(paths))
		}
	})
}

// Workers of earlier releases name a unique job's lock from its payload, so a
// job's lock is released whichever release queued the job and whichever runs
// it.
func TestUniqueJobLocksKeepTheirNamesAcrossReleases(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		useQueueTables(t, cfg, conn)
		cfg.Cache.Store = "database"
		client := laraveltest.New(t, uniqueQueueOptions(cfg)).Freeze()
		ctx, key := client.Context(), noteKey(t)

		path := "files/Report-A"
		if _, err := queue.Dispatch(ctx, uniqueFileJob{Key: key, Path: path}); err != nil {
			t.Fatal(err)
		}
		payload, err := db.Table("apptest_jobs").On(conn).Value[string](ctx, "payload")
		if err != nil {
			t.Fatal(err)
		}
		var p struct {
			Job    string `json:"job"`
			Unique struct {
				ID string `json:"id"`
			} `json:"unique"`
		}
		if err := json.Unmarshal([]byte(payload), &p); err != nil {
			t.Fatal(err)
		}
		name, err := db.Table("apptest_cache_locks").On(conn).Value[string](ctx, "key")
		if err != nil {
			t.Fatal(err)
		}
		if want := cfg.Cache.Prefix + fmt.Sprintf("laravel:unique:%d:%s:%s", len(p.Job), p.Job, p.Unique.ID); len(p.Unique.ID) != 64 || name != want {
			t.Fatalf("lock name = %q, want the name an earlier worker gives it with a 64-digit ID, %q", name, want)
		}

		// A payload queued by an earlier release holds the UniqueID itself, and its lock is named after it.
		digest, _ := json.Marshal(p.Unique.ID)
		id, _ := json.Marshal(path)
		if _, err := db.Table("apptest_jobs").On(conn).Update(ctx, db.Values{"payload": strings.Replace(payload, string(digest), string(id), 1)}); err != nil {
			t.Fatal(err)
		}
		earlier := cfg.Cache.Prefix + fmt.Sprintf("laravel:unique:%d:%s:%s", len(p.Job), p.Job, path)
		if _, err := db.Table("apptest_cache_locks").On(conn).Update(ctx, db.Values{"key": earlier}); err != nil {
			t.Fatal(err)
		}
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if got := noted(key); !slices.Equal(got, []string{path}) {
			t.Fatalf("noted = %q, want [%s]", got, path)
		}
		client.AssertDatabaseCount("apptest_cache_locks", 0)
	})
}

func TestUniqueJobsReleaseLockBeforeNextChainLinkRuns(t *testing.T) {
	for _, connection := range []string{"database", "sync"} {
		t.Run(connection, func(t *testing.T) {
			url := "sqlite://" + filepath.Join(t.TempDir(), "chain.sqlite")
			conn, err := db.Open(db.Config{URL: url}, sqlite.Driver)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })
			cfg := laraveltest.Config()
			cfg.App.Env = config.Local
			cfg.Database.URL = url
			useQueueTables(t, cfg, conn)

			client := laraveltest.New(t, uniqueQueueOptions(cfg)).Freeze()
			ctx, key := client.Context(), noteKey(t)

			if _, err := queue.NewChain(
				uniqueIndexJob{Key: key, ID: 1},
				uniqueIndexJob{Key: key, ID: 1},
				noteJob{Key: key, Note: "done"},
			).OnConnection(connection).Dispatch(ctx); err != nil {
				t.Fatal(err)
			}
			if connection == "database" {
				client.Command("queue:work --stop-when-empty --max-jobs=1").AssertSuccessful()
				if _, err := queue.Dispatch(ctx, uniqueIndexJob{Key: key, ID: 1}); err != nil {
					t.Fatal(err)
				}
				if got := pendingCount(t, ctx, conn); got != 1 {
					t.Fatalf("pending jobs while next link holds lock = %d, want 1", got)
				}
				client.Command("queue:work --stop-when-empty").AssertSuccessful()
			}
			if got, want := noted(key), []string{"1:1", "1:1", "done"}; !slices.Equal(got, want) {
				t.Fatalf("noted = %q, want %q", got, want)
			}

			// If another dispatch holds a middle link's lock, that link and the rest of the chain are skipped.
			if connection == "database" {
				skipKey := noteKey(t) + "-skip"
				if _, err := queue.Delay(5*time.Minute).Dispatch(ctx, uniqueIndexJob{Key: skipKey, ID: 9}); err != nil {
					t.Fatal(err)
				}
				if _, err := queue.NewChain(
					noteJob{Key: skipKey, Note: "before"},
					uniqueIndexJob{Key: skipKey, ID: 9},
					noteJob{Key: skipKey, Note: "after"},
				).Dispatch(ctx); err != nil {
					t.Fatal(err)
				}
				client.Command("queue:work --stop-when-empty").AssertSuccessful()
				if got, want := noted(skipKey), []string{"before"}; !slices.Equal(got, want) {
					t.Fatalf("noted with locked middle link = %q, want %q", got, want)
				}
			}
		})
	}
}

func TestUniqueJobBatchSyncTransactionAndRefusedPush(t *testing.T) {
	url := "sqlite://" + filepath.Join(t.TempDir(), "modes.sqlite")
	conn, err := db.Open(db.Config{URL: url}, sqlite.Driver)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	cfg := laraveltest.Config()
	cfg.App.Env = config.Local
	cfg.Database.URL = url
	useQueueTables(t, cfg, conn)
	cfg.Queue.Connections["broken"] = config.QueueConnection{Driver: "database", Table: "missing_jobs_table"}

	client := laraveltest.New(t, uniqueQueueOptions(cfg)).Freeze()
	ctx, key := client.Context(), noteKey(t)

	// Refused push leaves the lock free.
	if _, err := queue.OnConnection("broken").Dispatch(ctx, uniqueIndexJob{Key: key, ID: 1}); err == nil {
		t.Fatal("expected refused push to fail")
	}

	// Rolled-back transaction takes no lock; committed transaction locks after commit.
	_ = db.Transaction(ctx, func(ctx context.Context) error {
		if _, err := queue.Dispatch(ctx, uniqueIndexJob{Key: key, ID: 1}); err != nil {
			return err
		}
		return errors.New("rollback")
	})
	if got := pendingCount(t, ctx, conn); got != 0 {
		t.Fatalf("pending jobs after rollback = %d, want 0", got)
	}
	if err := db.Transaction(ctx, func(ctx context.Context) error {
		_, err := queue.Dispatch(ctx, uniqueIndexJob{Key: key, ID: 1})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if got := pendingCount(t, ctx, conn); got != 1 {
		t.Fatalf("pending jobs after commit = %d, want 1", got)
	}

	// Sync connection respects the held lock, while DispatchSync bypasses uniqueness.
	if _, err := queue.OnConnection("sync").Dispatch(ctx, uniqueIndexJob{Key: key, ID: 1}); err != nil {
		t.Fatal(err)
	}
	if got := noted(key); len(got) != 0 {
		t.Fatalf("sync dispatch ran while locked: %q", got)
	}
	if err := queue.DispatchSync(ctx, uniqueIndexJob{Key: key, ID: 1}); err != nil {
		t.Fatal(err)
	}
	if got, want := noted(key), []string{"1:1"}; !slices.Equal(got, want) {
		t.Fatalf("DispatchSync noted = %q, want %q", got, want)
	}

	// Batches bypass uniqueness so every member runs and the batch completes.
	batchID, err := queue.NewBatch(
		uniqueIndexJob{Key: key, ID: 1},
		uniqueIndexJob{Key: key, ID: 1},
	).Dispatch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	client.Command("queue:work --stop-when-empty").AssertSuccessful()
	batch, ok, err := queue.FindBatch(ctx, batchID)
	if err != nil || !ok || !batch.Finished() {
		t.Fatalf("batch = %+v, ok = %t, err = %v, want finished", batch, ok, err)
	}
	if got, want := noted(key), []string{"1:1", "1:1", "1:1", "1:1"}; !slices.Equal(got, want) {
		t.Fatalf("noted = %q, want %q", got, want)
	}
}

func TestCancellingAUniqueDispatchDuringPushOrSyncReleasesItsLock(t *testing.T) {
	for _, connection := range []string{"blocking", "sync"} {
		t.Run(connection, func(t *testing.T) {
			started := make(chan struct{}, 1)
			cfg := laraveltest.Config()
			cfg.App.Env = config.Local
			cfg.Queue.Default = "sync"

			opts := uniqueQueueOptions(cfg)
			opts.QueueConnections = map[string]queue.Connection{
				"blocking": {Driver: &blockingPushDriver{started: started}, Queue: "default"},
			}
			client := laraveltest.New(t, opts)
			ctx, key := client.Context(), noteKey(t)
			waiter := started
			if connection == "sync" {
				waiter = registerWaiter(key)
			}

			dispatchCtx, cancel := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() {
				_, err := queue.OnConnection(connection).Dispatch(dispatchCtx, uniqueWaitingJob{Key: key, Wait: true})
				done <- err
			}()

			select {
			case <-waiter:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for unique dispatch to start")
			}

			// While active, another dispatch sees the lock.
			if _, err := queue.OnConnection("sync").Dispatch(ctx, uniqueWaitingJob{Key: key}); err != nil {
				t.Fatal(err)
			}
			if got := noted(key); len(got) != 0 {
				t.Fatalf("duplicate ran while lock held: %q", got)
			}

			// Cancelling releases the lock immediately.
			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled dispatch err = %v, want context.Canceled", err)
			}
			if _, err := queue.OnConnection("sync").Dispatch(ctx, uniqueWaitingJob{Key: key}); err != nil {
				t.Fatal(err)
			}
			if got, want := noted(key), []string{"rebuilt"}; !slices.Equal(got, want) {
				t.Fatalf("noted after cancel = %q, want %q", got, want)
			}
		})
	}
}

func TestUniqueJobsInQueueFake(t *testing.T) {
	url := "sqlite://" + filepath.Join(t.TempDir(), "fake.sqlite")
	conn, err := db.Open(db.Config{URL: url}, sqlite.Driver)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	cfg := laraveltest.Config()
	cfg.Database.URL = url
	cfg.Cache.Store = "database"
	useQueueTables(t, cfg, conn)

	client := laraveltest.New(t, uniqueQueueOptions(cfg)).Freeze()
	ctx, key := client.Context(), noteKey(t)
	if err := cache.CreateTables(ctx); err != nil {
		t.Fatal(err)
	}

	fake := queuetest.New(client)
	_, _ = queue.Dispatch(ctx, uniqueIndexJob{Key: key, ID: 1})
	_, _ = queue.Dispatch(ctx, uniqueIndexJob{Key: key, ID: 1})
	_, _ = queue.Dispatch(ctx, uniqueIndexJob{Key: key, ID: 2})
	fake.AssertPushedTimes[uniqueIndexJob](2)

	_, _ = queue.Dispatch(ctx, uniqueGarbageJob{Key: key})
	_, _ = queue.Dispatch(ctx, uniqueGarbageJob{Key: key})
	fake.AssertPushedTimes[uniqueGarbageJob](1)

	// Fake did not touch cache_locks.
	locks, err := db.Table("cache_locks").On(conn).Count(ctx)
	if err != nil || locks != 0 {
		t.Fatalf("cache_locks count = %d, err = %v, want 0", locks, err)
	}

	// Traveling past UniqueFor unlocks uniqueIndexJob inside the fake, while Unique stays locked.
	client.Travel(time.Hour)
	_, _ = queue.Dispatch(ctx, uniqueIndexJob{Key: key, ID: 1})
	_, _ = queue.Dispatch(ctx, uniqueGarbageJob{Key: key})
	fake.AssertPushedTimes[uniqueIndexJob](3)
	fake.AssertPushedTimes[uniqueGarbageJob](1)
}

type badUniqueAndDebounced struct{}

func (badUniqueAndDebounced) JobOptions() queue.Options {
	return queue.Options{Unique: true, DebounceFor: time.Minute}
}
func (badUniqueAndDebounced) Handle(context.Context) error { return nil }

type badNegativeUniqueFor struct{}

func (badNegativeUniqueFor) JobOptions() queue.Options {
	return queue.Options{UniqueFor: -time.Second}
}
func (badNegativeUniqueFor) Handle(context.Context) error { return nil }

type badUniqueIDSignature struct{}

func (badUniqueIDSignature) UniqueID() int                { return 1 }
func (badUniqueIDSignature) Handle(context.Context) error { return nil }

func TestUniqueJobOptionValidationAndSerialization(t *testing.T) {
	for _, tc := range []struct {
		job  any
		want string
	}{
		{badUniqueAndDebounced{}, "can't be both unique and debounced"},
		{badNegativeUniqueFor{}, "positive UniqueFor"},
		{badUniqueIDSignature{}, "UniqueID has the wrong signature"},
	} {
		_, err := queue.New(queue.Config{
			Default:     "sync",
			Connections: map[string]queue.Connection{"sync": {Driver: queue.SyncDriver}},
			Jobs:        []any{tc.job},
		})
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("queue.New(%T) err = %v, want substring %q", tc.job, err, tc.want)
		}
	}

	in := queue.Options{Unique: true, UniqueFor: 45 * time.Minute}
	data, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var out queue.Options
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatal(err)
	}
	if out.Unique != in.Unique || out.UniqueFor != in.UniqueFor {
		t.Fatalf("Options round-trip = %+v, want %+v", out, in)
	}
}
