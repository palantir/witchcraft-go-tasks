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

package runnable_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"testing/synctest"
	"time"

	werror "github.com/palantir/witchcraft-go-error"
	"github.com/palantir/witchcraft-go-health/v2/conjure/witchcraft/api/health"
	"github.com/palantir/witchcraft-go-health/v2/sources/window"
	"github.com/palantir/witchcraft-go-logging/wlog"
	"github.com/palantir/witchcraft-go-logging/wlog/svclog/svc1log"
	"github.com/palantir/witchcraft-go-logging/wlog/trclog/trc1log"
	"github.com/palantir/witchcraft-go-tasks/function"
	"github.com/palantir/witchcraft-go-tasks/internal/testcontext"
	"github.com/palantir/witchcraft-go-tasks/jobs"
	"github.com/palantir/witchcraft-go-tasks/runnable"
	"github.com/palantir/witchcraft-go-tracing/wtracing"
	"github.com/palantir/witchcraft-go-tracing/wzipkin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func start(ctx context.Context, r function.NamedRunnable) <-chan error {
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	return done
}

func TestSupervisedFiniteTasks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := testcontext.GetTestContext(t)
		first, second := make(chan struct{}), make(chan struct{})
		group := runnable.NewSupervised("init",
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
		)
		assert.Equal(t, "init", group.Name())
		synctest.Wait()
		select {
		case <-first:
			t.Error("construction started a task")
		default:
		}
		require.NoError(t, group.Run(ctx))
		<-first
		<-second
		assert.NoError(t, ctx.Err())
	})
}

func TestSupervisedReuseAndFixedMembership(t *testing.T) {
	ctx := testcontext.GetTestContext(t)
	require.NoError(t, runnable.NewSupervised("empty").Run(ctx))
	var runs int
	tasks := []function.NamedRunnable{runnable.New("worker", func(context.Context) error {
		runs++
		return nil
	})}
	supervisor := runnable.NewSupervised("workers", tasks...)
	clear(tasks)
	require.NoError(t, supervisor.Run(ctx))
	require.NoError(t, supervisor.Run(ctx))
	assert.Equal(t, 2, runs)
}

func TestSupervisedConcurrentRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := testcontext.GetTestContext(t)
		first, cancelFirst := context.WithCancel(ctx)
		defer cancelFirst()
		second, cancelSecond := context.WithCancel(ctx)
		defer cancelSecond()
		started := make(chan struct{}, 2)
		worker := runnable.New("worker", func(ctx context.Context) error {
			started <- struct{}{}
			<-ctx.Done()
			return nil
		})
		supervisor := runnable.NewSupervised("workers", runnable.MustRunUntilCanceled(worker))
		a, b := start(first, supervisor), start(second, supervisor)
		synctest.Wait()
		require.Len(t, started, 2)
		cancelFirst()
		assert.NoError(t, <-a)
		synctest.Wait()
		assert.Empty(t, b)
		cancelSecond()
		assert.NoError(t, <-b)
	})
}

func TestMustRunUntilCanceled(t *testing.T) {
	ctx := testcontext.GetTestContext(t)
	worker := runnable.New("watch", func(context.Context) error { return nil }, runnable.MustRunUntilCanceled)
	assert.Equal(t, "watch", worker.Name())
	err := worker.Run(ctx)
	require.ErrorContains(t, err, "unexpectedly")
	safe, _ := werror.ParamsFromError(err)
	assert.Equal(t, "watch", safe["runnableName"])

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopping := runnable.New("stopping", func(context.Context) error {
		cancel()
		return nil
	})
	assert.NoError(t, runnable.MustRunUntilCanceled(stopping).Run(ctx))
}

func TestSupervisedTerminalExitDrainsSiblings(t *testing.T) {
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
				if tt.forever {
					task = runnable.MustRunUntilCanceled(task)
				}
				group := runnable.NewSupervised("workers", sibling, task)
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
					assert.Equal(t, "workers", safe["supervisorName"])
					assert.Equal(t, "origin", safe["runnableName"])
				}
				assert.NoError(t, ctx.Err())
			})
		})
	}
}

func TestSupervisedFailureLogging(t *testing.T) {
	failure := werror.Wrap(errors.New("connection lost"), "fetch failed", werror.SafeParam("attempt", 2))
	for _, tt := range []struct {
		name string
		run  runnable.RunFn
		want string
	}{
		{"error", func(context.Context) error { return failure }, ""},
		{"panic", func(context.Context) error { panic(failure) }, "panic recovered"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var logs bytes.Buffer
			ctx := svc1log.WithLogger(t.Context(), svc1log.New(&logs, wlog.InfoLevel))
			inner := runnable.NewSupervised("inner", runnable.New("fetch", tt.run))
			err := runnable.NewSupervised("outer", inner).Run(ctx)
			require.ErrorIs(t, err, failure)
			if tt.want == "" {
				assert.Same(t, failure, err)
				assert.Empty(t, logs.String())
			} else {
				assert.Equal(t, 1, bytes.Count(logs.Bytes(), []byte("\n")))
				assert.Contains(t, logs.String(), tt.want)
				assert.Contains(t, logs.String(), `"runnableName":"fetch"`)
			}
			assert.Contains(t, werror.GenerateErrorString(err, false), "supervised_test.go")
			assert.Contains(t, fmt.Sprintf("%+v", err), "supervised_test.go")
			safe, _ := werror.ParamsFromError(err)
			assert.Equal(t, 2, safe["attempt"])
		})
	}
}

func TestSupervisedParentCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(testcontext.GetTestContext(t))
		defer cancel(nil)
		finished, release := make(chan struct{}), make(chan struct{})
		migration := runnable.New("init", func(context.Context) error {
			close(finished)
			return nil
		})
		group := runnable.NewSupervised("workers", migration,
			runnable.New("slow", func(ctx context.Context) error {
				<-ctx.Done()
				<-release
				return nil
			}, runnable.MustRunUntilCanceled),
			runnable.New("fast", func(ctx context.Context) error {
				<-ctx.Done()
				return nil
			}, runnable.MustRunUntilCanceled),
		)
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

func TestSupervisedAlreadyCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
	cancel()
	unexpected := runnable.New("unexpected", func(context.Context) error {
		return errors.New("task started with canceled parent")
	})
	assert.NoError(t, runnable.NewSupervised("workers", unexpected).Run(ctx))
	assert.NoError(t, runnable.MustRunUntilCanceled(unexpected).Run(ctx))
}

func TestSupervisedCancellationDuringStartupLog(t *testing.T) {
	unexpected := runnable.New("watch", func(context.Context) error {
		return errors.New("started after cancellation")
	})
	t.Run("worker", func(t *testing.T) {
		assertCanceledDuringStartup(t, t.Context(), runnable.NewSupervised("session", unexpected), 0)
	})
	for skip, name := range []string{"schedule", "job iteration"} {
		t.Run(name, func(t *testing.T) {
			source := window.MustNewKeyedErrorHealthCheckSource("JOBS", window.HealthyIfNoRecentErrors)
			job := jobs.NewDefaultJob("refresh", unexpected, jobs.WithStartImmediately(true))
			var traces bytes.Buffer
			tracer, err := wzipkin.NewTracer(trc1log.New(&traces))
			require.NoError(t, err)
			ctx := wtracing.ContextWithTracer(t.Context(), tracer)
			assertCanceledDuringStartup(t, ctx, jobs.NewScheduledRunnable(job, source), skip)
			if skip == 0 {
				assert.Empty(t, traces.String())
			} else {
				assert.Contains(t, traces.String(), `"skipped":"canceled"`)
			}
			assert.Equal(t, health.HealthState_HEALTHY, source.HealthStatus(t.Context()).Checks["JOBS"].State.Value())
		})
	}
}

func assertCanceledDuringStartup(t *testing.T, ctx context.Context, task function.NamedRunnable, skipLogs int) {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	reader, writer := io.Pipe()
	t.Cleanup(func() { assert.NoError(t, reader.Close()) })
	ctx = svc1log.WithLogger(ctx, svc1log.New(writer, wlog.DebugLevel))
	done := make(chan error, 1)
	go func() {
		err := task.Run(ctx)
		done <- errors.Join(err, writer.Close())
	}()

	// Hold the startup log write open until cancellation.
	for range skipLogs {
		_, err := bufio.NewReader(reader).ReadString('\n')
		require.NoError(t, err)
	}
	_, err := io.ReadFull(reader, make([]byte, 1))
	require.NoError(t, err)
	cancel()
	_, err = io.Copy(io.Discard, reader)
	require.NoError(t, err)
	assert.NoError(t, <-done)
}

func TestSupervisedCancellationErrors(t *testing.T) {
	ctx := testcontext.GetTestContext(t)
	for _, failure := range []error{context.Canceled, context.DeadlineExceeded} {
		failed := runnable.New("failed", func(context.Context) error { return failure })
		group := runnable.NewSupervised("active", failed)
		assert.ErrorIs(t, group.Run(ctx), failure)
	}
	failure := errors.New("flush failed")
	for _, err := range []error{
		failure,
		context.Canceled,
		fmt.Errorf("stop: %w", context.Canceled),
		context.DeadlineExceeded,
		errors.Join(context.Canceled, failure),
	} {
		parent, cancel := context.WithCancel(ctx)
		failed := runnable.New("failed", func(context.Context) error {
			cancel()
			return err
		})
		group := runnable.NewSupervised("draining", runnable.MustRunUntilCanceled(failed))
		assert.ErrorIs(t, group.Run(parent), err)
		cancel()
	}
}

func TestSupervisedChildTimeoutBeforeParentDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		parent, cancel := context.WithTimeout(testcontext.GetTestContext(t), time.Minute)
		defer cancel()
		requestTimeout := errors.New("request timed out")
		worker := runnable.New("worker", func(ctx context.Context) error {
			request, stop := context.WithTimeoutCause(ctx, time.Second, requestTimeout)
			defer stop()
			<-request.Done()
			// Cleanup lasts until the parent deadline, when both Err values match.
			<-ctx.Done()
			assert.Equal(t, ctx.Err(), request.Err())
			assert.ErrorIs(t, context.Cause(request), requestTimeout)
			return request.Err()
		})
		group := runnable.NewSupervised("deadline", worker)
		assert.ErrorIs(t, group.Run(parent), context.DeadlineExceeded)
	})
}

func TestSupervisedNestedFailureBeforeParentDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		parent, cancel := context.WithTimeout(testcontext.GetTestContext(t), time.Minute)
		defer cancel()
		ready := make(chan struct{})
		slow := runnable.New("slow", func(ctx context.Context) error {
			close(ready)
			<-ctx.Done()
			// Keep the inner supervisor draining until the outer deadline expires.
			<-parent.Done()
			return nil
		})
		failure := fmt.Errorf("upstream request: %w", context.DeadlineExceeded)
		fetch := runnable.New("fetch", func(context.Context) error {
			<-ready
			return failure
		})
		inner := runnable.NewSupervised("inner", slow, fetch)
		outer := runnable.NewSupervised("outer", runnable.MustRunUntilCanceled(inner))
		assert.ErrorIs(t, outer.Run(parent), failure)
	})
}

func TestSupervisedNestedShutdownWaitsForJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := testcontext.GetTestContext(t)
		release, ready := make(chan struct{}), make(chan struct{})
		requests := make(chan struct{}, 1)
		refresh := jobs.NewDefaultJob("refresh", function.RunnableFunc(func(ctx context.Context) error {
			close(ready)
			<-ctx.Done()
			<-release
			return nil
		}), jobs.WithStartImmediately(true), jobs.WithRunRequests(requests))
		source := window.MustNewKeyedErrorHealthCheckSource("JOBS", window.HealthyIfNoRecentErrors)
		child := runnable.NewSupervised("inner-cache", jobs.NewScheduledRunnable(refresh, source))
		failure := errors.New("outer failure")
		fail := runnable.New("fail", func(context.Context) error {
			<-ready
			requests <- struct{}{}
			return failure
		})
		parent := runnable.NewSupervised("outer", child, fail)
		done := start(ctx, parent)
		synctest.Wait()
		assert.Empty(t, done)
		close(release)
		assert.ErrorIs(t, <-done, failure)
		assert.Len(t, requests, 1)
		assert.Equal(t, health.HealthState_HEALTHY, source.HealthStatus(ctx).Checks["JOBS"].State.Value())
	})
}

func TestSupervisedJobHealth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
		defer cancel()
		first := window.MustNewKeyedErrorHealthCheckSource("JOBS", window.HealthyIfNoRecentErrors)
		second := window.MustNewKeyedErrorHealthCheckSource("JOBS", window.HealthyIfNoRecentErrors)
		requests := make(chan struct{}, 1)
		failed := true
		refresh := jobs.NewDefaultJob("refresh", function.RunnableFunc(func(context.Context) error {
			if failed {
				return errors.New("refresh failed")
			}
			return nil
		}), jobs.WithStartImmediately(true), jobs.WithRunRequests(requests))
		other := jobs.NewDefaultJob("refresh", function.RunnableFunc(func(context.Context) error {
			return nil
		}), jobs.WithStartImmediately(true))

		a := start(ctx, runnable.NewSupervised("first", jobs.NewScheduledRunnable(refresh, first)))
		b := start(ctx, runnable.NewSupervised("second", jobs.NewScheduledRunnable(other, second)))
		assert.Contains(t, first.HealthStatus(ctx).Checks, health.CheckType("JOBS"))
		synctest.Wait()
		assert.Equal(t, health.HealthState_ERROR, first.HealthStatus(ctx).Checks["JOBS"].State.Value())
		assert.Equal(t, health.HealthState_HEALTHY, second.HealthStatus(ctx).Checks["JOBS"].State.Value())
		assert.Empty(t, a)
		failed = false
		requests <- struct{}{}
		synctest.Wait()
		assert.Equal(t, health.HealthState_HEALTHY, first.HealthStatus(ctx).Checks["JOBS"].State.Value())
		cancel()
		assert.Contains(t, first.HealthStatus(ctx).Checks, health.CheckType("JOBS"))
		assert.NoError(t, <-a)
		assert.NoError(t, <-b)
	})
}
