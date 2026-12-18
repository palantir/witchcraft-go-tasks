// Copyright (c) 2026 Palantir Technologies. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package taskgroup_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"testing/synctest"
	"time"

	werror "github.com/palantir/witchcraft-go-error"
	"github.com/palantir/witchcraft-go-health/v2/conjure/witchcraft/api/health"
	"github.com/palantir/witchcraft-go-health/v2/sources"
	"github.com/palantir/witchcraft-go-health/v2/sources/window"
	"github.com/palantir/witchcraft-go-health/v2/status"
	"github.com/palantir/witchcraft-go-logging/wlog"
	"github.com/palantir/witchcraft-go-logging/wlog/svclog/svc1log"
	"github.com/palantir/witchcraft-go-tasks/function"
	"github.com/palantir/witchcraft-go-tasks/internal/testcontext"
	"github.com/palantir/witchcraft-go-tasks/jobs"
	"github.com/palantir/witchcraft-go-tasks/runnable"
	"github.com/palantir/witchcraft-go-tasks/taskgroup"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func start(ctx context.Context, r function.NamedRunnable) <-chan error {
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	return done
}

func TestFiniteTasks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := testcontext.GetTestContext(t)
		first, second := make(chan struct{}), make(chan struct{})
		group := taskgroup.New("init", taskgroup.MustSucceed(
			runnable.New("first", func(ctx context.Context) error {
				close(first)
				<-second
				return ctx.Err()
			}),
			runnable.New("second", func(ctx context.Context) error {
				close(second)
				<-first
				return ctx.Err()
			}),
		))
		assert.Equal(t, "init", group.Name())
		synctest.Wait()
		select {
		case <-first:
			t.Error("registration started a task")
		default:
		}
		require.NoError(t, group.Run(ctx))
		<-first
		<-second
		assert.NoError(t, ctx.Err())
	})
}

func TestOptionsAccumulateAndCopyInputs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
		defer cancel()
		started := make(chan string, 6)
		var opts []taskgroup.Option
		workers := make([]function.NamedRunnable, 1)
		periodic := make([]jobs.Job, 1)
		checks := make([]status.HealthCheckSource, 1)
		for _, name := range []string{"cache", "index"} {
			workers[0] = runnable.New(name, func(ctx context.Context) error {
				started <- name
				<-ctx.Done()
				return ctx.Err()
			})
			opts = append(opts, taskgroup.Forever(workers...))
			workers[0] = runnable.New(name+"-init", func(context.Context) error {
				started <- name + "-init"
				return nil
			})
			periodic[0] = jobs.NewDefaultJob(name, function.RunnableFunc(func(context.Context) error {
				started <- name + "-job"
				return nil
			}), jobs.WithStartImmediately(true))
			key := health.CheckType(name)
			checks[0] = sources.StaticHealthCheckSource(health.HealthStatus{
				Checks: map[health.CheckType]health.HealthCheckResult{key: sources.HealthyHealthCheckResult(key)},
			})
			opts = append(opts, taskgroup.MustSucceed(workers...), taskgroup.Jobs(periodic...), taskgroup.WithHealth(checks...))
		}
		clear(workers)
		clear(periodic)
		clear(checks)
		group := taskgroup.New("session", opts...)
		clear(opts)
		results := group.Health().HealthStatus(ctx).Checks
		assert.Contains(t, results, health.CheckType("cache"))
		assert.Contains(t, results, health.CheckType("index"))
		done := start(ctx, group)
		synctest.Wait()
		cancel()
		require.NoError(t, <-done)
		close(started)
		var got []string
		for name := range started {
			got = append(got, name)
		}
		assert.ElementsMatch(t, []string{"cache", "cache-init", "cache-job", "index", "index-init", "index-job"}, got)
	})
}

func TestSingleUse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
		defer cancel()
		empty := taskgroup.New("empty", taskgroup.Jobs())
		assert.Empty(t, empty.Health().HealthStatus(ctx).Checks)
		require.NoError(t, empty.Run(ctx))
		assert.Error(t, empty.Run(ctx))

		worker := runnable.New("worker", func(ctx context.Context) error {
			<-ctx.Done()
			return nil
		})
		group := taskgroup.New("workers", taskgroup.Forever(worker))
		results := make(chan error, 2)
		for range 2 {
			go func() { results <- group.Run(ctx) }()
		}
		synctest.Wait()
		require.Len(t, results, 1)
		assert.Error(t, <-results)
		cancel()
		assert.NoError(t, <-results)
	})
}

func TestDuplicateJobNames(t *testing.T) {
	run := function.RunnableFunc(func(context.Context) error { return nil })
	first := jobs.NewDefaultJob("refresh", run)
	second := jobs.NewDefaultJob("refresh", run)
	assert.PanicsWithValue(t, "taskgroup: duplicate job name: refresh", func() {
		taskgroup.New("workers", taskgroup.Jobs(first), taskgroup.Jobs(second))
	})
}

func TestTerminalExitDrainsSiblings(t *testing.T) {
	failure := errors.New("lost connection")
	for _, tt := range []struct {
		name      string
		forever   bool
		run       runnable.RunFn
		want      error
		wantNames bool
	}{
		{"forever error", true, func(context.Context) error { return failure }, failure, false},
		{"finite error", false, func(context.Context) error { return failure }, failure, false},
		{"unexpected success", true, func(context.Context) error { return nil }, nil, true},
		{"panic", true, func(context.Context) error { panic(failure) }, failure, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := testcontext.GetTestContext(t)
				ready, release := make(chan struct{}), make(chan struct{})
				stopping := make(chan error, 1)
				sibling := runnable.New("sibling", func(ctx context.Context) error {
					close(ready)
					<-ctx.Done()
					stopping <- context.Cause(ctx)
					<-release
					return errors.New("secondary failure")
				})
				task := runnable.New("origin", func(ctx context.Context) error {
					<-ready
					return tt.run(ctx)
				})
				origin := taskgroup.MustSucceed(task)
				if tt.forever {
					origin = taskgroup.Forever(task)
				}
				group := taskgroup.New("workers", taskgroup.Forever(sibling), origin)
				done := start(ctx, group)
				cause := <-stopping
				synctest.Wait()
				assert.Empty(t, done)
				close(release)
				err := <-done
				assert.ErrorIs(t, err, cause)
				if tt.want != nil {
					assert.ErrorIs(t, err, tt.want)
				} else {
					assert.ErrorContains(t, err, "unexpectedly")
				}
				if tt.wantNames {
					safe, _ := werror.ParamsFromError(err)
					assert.Equal(t, "workers", safe["taskGroup"])
					assert.Equal(t, "origin", safe["runnableName"])
				}
				assert.NoError(t, ctx.Err())
			})
		})
	}
}

func TestParentCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(testcontext.GetTestContext(t))
		defer cancel(nil)
		finished, release := make(chan struct{}), make(chan struct{})
		migration := runnable.New("init", func(context.Context) error {
			close(finished)
			return nil
		})
		group := taskgroup.New("workers", taskgroup.MustSucceed(migration), taskgroup.Forever(
			runnable.New("slow", func(ctx context.Context) error {
				<-ctx.Done()
				<-release
				return fmt.Errorf("stopped: %w", ctx.Err())
			}),
			runnable.New("fast", func(ctx context.Context) error {
				<-ctx.Done()
				return context.Cause(ctx)
			}),
		))
		done := start(ctx, group)
		<-finished
		synctest.Wait()
		assert.Empty(t, done)
		cancel(errors.New("owner stopped"))
		synctest.Wait()
		assert.Empty(t, done)
		close(release)
		assert.NoError(t, <-done)
	})
}

type cancelOnStartup struct {
	jobs.Job
	cancel context.CancelFunc
}

func (j cancelOnStartup) ShouldStartImmediately(context.Context) bool {
	j.cancel()
	return true
}

func TestCancellationDuringStartup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
		defer cancel()
		unexpected := runnable.New("unexpected", func(context.Context) error {
			t.Error("task started with cancelled parent")
			return nil
		})
		job := cancelOnStartup{jobs.NewDefaultJob("job", unexpected), cancel}
		group := taskgroup.New("startup", taskgroup.Jobs(job))
		require.NoError(t, group.Run(ctx))
		require.ErrorIs(t, ctx.Err(), context.Canceled)

		next := taskgroup.New("cancelled",
			taskgroup.Forever(unexpected),
			taskgroup.MustSucceed(unexpected),
			taskgroup.Jobs(jobs.NewDefaultJob("job", unexpected, jobs.WithStartImmediately(true))),
		)
		assert.NoError(t, next.Run(ctx))
	})
}

func TestCancellationDuringStartupLog(t *testing.T) {
	ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
	defer cancel()
	reader, writer := io.Pipe()
	t.Cleanup(func() { assert.NoError(t, reader.Close()) })
	ctx = svc1log.WithLogger(ctx, svc1log.New(writer, wlog.InfoLevel))
	worker := runnable.New("watch", func(context.Context) error {
		return errors.New("started after cancellation")
	})
	group := taskgroup.New("session", taskgroup.Forever(worker))
	done := make(chan error, 1)
	go func() {
		err := group.Run(ctx)
		done <- errors.Join(err, writer.Close())
	}()

	// Hold the startup log write open until the group has been cancelled.
	_, err := io.ReadFull(reader, make([]byte, 1))
	require.NoError(t, err)
	cancel()
	_, err = io.Copy(io.Discard, reader)
	require.NoError(t, err)
	assert.NoError(t, <-done)
}

func TestCancellationErrors(t *testing.T) {
	ctx := testcontext.GetTestContext(t)
	for _, failure := range []error{context.Canceled, context.DeadlineExceeded} {
		failed := runnable.New("failed", func(context.Context) error { return failure })
		group := taskgroup.New("active", taskgroup.MustSucceed(failed))
		assert.ErrorIs(t, group.Run(ctx), failure)
	}
	failure := errors.New("flush failed")
	for _, err := range []error{failure, context.DeadlineExceeded, fmt.Errorf("stop: %w", errors.Join(context.Canceled, failure))} {
		parent, cancel := context.WithCancel(ctx)
		failed := runnable.New("failed", func(context.Context) error {
			cancel()
			return err
		})
		group := taskgroup.New("draining", taskgroup.Forever(failed))
		assert.ErrorIs(t, group.Run(parent), err)
		cancel()
	}
	synctest.Test(t, func(t *testing.T) {
		parent, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		worker := runnable.New("worker", func(ctx context.Context) error {
			<-ctx.Done()
			return fmt.Errorf("stop: %w", ctx.Err())
		})
		group := taskgroup.New("deadline", taskgroup.Forever(worker))
		assert.NoError(t, group.Run(parent))
		assert.ErrorIs(t, parent.Err(), context.DeadlineExceeded)
	})
}

func TestJoinedCancellationCause(t *testing.T) {
	cause := errors.Join(errors.New("owner stopped"), errors.New("session ended"))
	failure := errors.New("flush failed")
	for _, tt := range []struct {
		name    string
		cleanup error
	}{
		{"clean shutdown", nil},
		{"cleanup failure", failure},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(testcontext.GetTestContext(t))
			defer cancel(nil)
			worker := runnable.New("worker", func(ctx context.Context) error {
				cancel(cause)
				err := fmt.Errorf("shutdown: %w", context.Cause(ctx))
				if tt.cleanup != nil {
					return errors.Join(err, tt.cleanup)
				}
				return err
			})
			group := taskgroup.New("workers", taskgroup.Forever(worker))
			assert.ErrorIs(t, group.Run(ctx), tt.cleanup)
		})
	}
}

func TestNestedGroupWaitsForJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := testcontext.GetTestContext(t)
		release, ready := make(chan struct{}), make(chan struct{})
		requests := make(chan struct{}, 1)
		refresh := jobs.NewDefaultJob("refresh", function.RunnableFunc(func(ctx context.Context) error {
			close(ready)
			<-ctx.Done()
			<-release
			return ctx.Err()
		}), jobs.WithStartImmediately(true), jobs.WithRunRequests(requests))
		child := taskgroup.New("inner-cache", taskgroup.Jobs(refresh))
		failure := errors.New("outer failure")
		fail := runnable.New("fail", func(context.Context) error {
			<-ready
			requests <- struct{}{}
			return failure
		})
		parent := taskgroup.New("outer", taskgroup.Forever(child), taskgroup.WithHealth(child.Health()), taskgroup.MustSucceed(fail))
		done := start(ctx, parent)
		synctest.Wait()
		assert.Empty(t, done)
		close(release)
		assert.ErrorIs(t, <-done, failure)
		assert.Len(t, requests, 1)
		assert.Equal(t, health.HealthState_HEALTHY, parent.Health().HealthStatus(ctx).Checks["INNER_CACHE_JOBS"].State.Value())
	})
}

func TestGroupHealth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
		defer cancel()
		cache := sources.StaticHealthCheckSource(health.HealthStatus{
			Checks: map[health.CheckType]health.HealthCheckResult{"CACHE": sources.HealthyHealthCheckResult("CACHE")},
		})
		requests := make(chan struct{}, 1)
		failure := errors.New("refresh failed")
		var runs int
		refresh := jobs.NewDefaultJob("refresh", function.RunnableFunc(func(context.Context) error {
			runs++
			if runs == 1 {
				return failure
			}
			return nil
		}), jobs.WithStartImmediately(true), jobs.WithRunRequests(requests))
		first := taskgroup.New("workers", taskgroup.Jobs(refresh), taskgroup.WithHealth(cache))
		other := jobs.NewDefaultJob("refresh", function.RunnableFunc(func(context.Context) error {
			return nil
		}), jobs.WithStartImmediately(true))
		cleanup := jobs.NewDefaultJob("cleanup", function.RunnableFunc(func(context.Context) error {
			return failure
		}), jobs.WithStartImmediately(true), jobs.WithInterval(time.Hour))
		jobHealth := window.MustNewKeyedErrorHealthCheckSource("OTHER_JOBS", window.UnhealthyIfAtLeastOneError, window.WithWindowSize(time.Minute))
		second := taskgroup.New("workers", taskgroup.Jobs(other), taskgroup.WithJobHealth(jobHealth), taskgroup.Jobs(cleanup))
		combined := status.NewCombinedHealthCheckSource(first.Health(), second.Health())
		a, b := start(ctx, first), start(ctx, second)
		synctest.Wait()
		checks := combined.HealthStatus(ctx).Checks
		assert.Len(t, checks, 3)
		assert.Equal(t, health.HealthState_HEALTHY, checks["CACHE"].State.Value())
		assert.Equal(t, health.HealthState_ERROR, checks["WORKERS_JOBS"].State.Value())
		assert.Equal(t, map[string]any{"refresh": failure.Error()}, checks["WORKERS_JOBS"].Params)
		assert.Equal(t, map[string]any{"cleanup": failure.Error()}, checks["OTHER_JOBS"].Params)
		fresh := taskgroup.New("workers", taskgroup.Jobs(other))
		assert.Equal(t, health.HealthState_HEALTHY, fresh.Health().HealthStatus(ctx).Checks["WORKERS_JOBS"].State.Value())
		requests <- struct{}{}
		synctest.Wait()
		checks = combined.HealthStatus(ctx).Checks
		assert.Equal(t, health.HealthState_HEALTHY, checks["WORKERS_JOBS"].State.Value())
		assert.Equal(t, health.HealthState_ERROR, checks["OTHER_JOBS"].State.Value())
		<-time.After(time.Minute)
		assert.Equal(t, health.HealthState_HEALTHY, combined.HealthStatus(ctx).Checks["OTHER_JOBS"].State.Value())
		cancel()
		assert.NoError(t, <-a)
		assert.NoError(t, <-b)
	})
}

func TestConcurrentHealthPolling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
		defer cancel()
		polling, release := make(chan struct{}, 1), make(chan struct{})
		check := status.HealthCheckSourceFunc(func(context.Context) health.HealthStatus {
			select {
			case polling <- struct{}{}:
				<-release
			default:
			}
			return health.HealthStatus{}
		})
		job := jobs.NewDefaultJob("run", function.RunnableFunc(func(ctx context.Context) error {
			<-ctx.Done()
			return nil
		}), jobs.WithStartImmediately(true))
		group := taskgroup.New("poll", taskgroup.WithHealth(check), taskgroup.Jobs(job))
		source := group.Health()
		polled := make(chan health.HealthStatus, 1)
		go func() { polled <- source.HealthStatus(ctx) }()
		synctest.Wait()
		require.Len(t, polling, 1)
		done := start(ctx, group)
		assert.Contains(t, source.HealthStatus(ctx).Checks, health.CheckType("POLL_JOBS"))
		synctest.Wait()
		cancel()
		assert.Contains(t, source.HealthStatus(ctx).Checks, health.CheckType("POLL_JOBS"))
		assert.NoError(t, <-done)
		close(release)
		assert.Contains(t, (<-polled).Checks, health.CheckType("POLL_JOBS"))
	})
}
