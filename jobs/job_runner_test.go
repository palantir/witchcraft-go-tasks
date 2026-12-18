// Copyright (c) 2025 Palantir Technologies. All rights reserved.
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

package jobs

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/palantir/pkg/refreshable/v2"
	werror "github.com/palantir/witchcraft-go-error"
	"github.com/palantir/witchcraft-go-health/v2/conjure/witchcraft/api/health"
	"github.com/palantir/witchcraft-go-health/v2/sources/window"
	"github.com/palantir/witchcraft-go-tasks/internal/testcontext"
	"github.com/palantir/witchcraft-go-tasks/runnable"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewDefaultJobRunner(t *testing.T) {
	healthCheckSource := window.MustNewKeyedErrorHealthCheckSource(health.CheckType("test"), window.UnhealthyIfAtLeastOneError)
	runner := NewDefaultJobRunner(healthCheckSource)
	assert.NotNil(t, runner)
}

func TestScheduledRunnable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
		defer cancel()
		source := window.MustNewKeyedErrorHealthCheckSource("JOBS", window.HealthyIfNoRecentErrors)
		requests := make(chan struct{}, 1)
		periodic := make(chan time.Time)
		var runs int
		var logged []error
		job := NewDefaultJob("refresh", runnable.New("refresh", func(ctx context.Context) error {
			runs++
			switch runs {
			case 1:
				panic("failed refresh")
			case 3:
				periodic <- time.Now()
				<-ctx.Done()
				return fmt.Errorf("stopped: %w", ctx.Err())
			}
			return nil
		}), WithStartImmediately(true), WithRunRequests(requests), WithInterval(time.Minute),
			WithErrorLogger(func(_ context.Context, err error) { logged = append(logged, err) }))

		schedule := NewScheduledRunnable(job, source)
		assert.Equal(t, "refresh", schedule.Name())
		done := make(chan error, 1)
		go func() { done <- schedule.Run(ctx) }()
		synctest.Wait()
		require.Len(t, logged, 1)
		assert.ErrorContains(t, logged[0], "panic recovered")
		safe, _ := werror.ParamsFromError(logged[0])
		assert.Equal(t, "refresh", safe["jobName"])
		assert.Equal(t, health.HealthState_ERROR, source.HealthStatus(ctx).Checks["JOBS"].State.Value())

		requests <- struct{}{}
		synctest.Wait()
		assert.Equal(t, health.HealthState_HEALTHY, source.HealthStatus(ctx).Checks["JOBS"].State.Value())
		assert.Equal(t, time.Now().Add(time.Minute), <-periodic)
		cancel()
		assert.NoError(t, <-done)
		assert.Equal(t, 3, runs)
		require.Len(t, logged, 2)
		assert.ErrorIs(t, logged[1], context.Canceled)
		assert.Equal(t, health.HealthState_ERROR, source.HealthStatus(ctx).Checks["JOBS"].State.Value())
	})
}

func TestScheduledRunnableReportsPanicDuringShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
	defer cancel()
	source := window.MustNewKeyedErrorHealthCheckSource("JOBS", window.UnhealthyIfAtLeastOneError)
	var logged error
	job := NewDefaultJob("refresh", runnable.New("refresh", func(ctx context.Context) error {
		cancel()
		panic(ctx.Err())
	}), WithStartImmediately(true), WithErrorLogger(func(_ context.Context, err error) { logged = err }))

	require.NoError(t, NewScheduledRunnable(job, source).Run(ctx))
	assert.ErrorContains(t, logged, "panic recovered")
	assert.Equal(t, health.HealthState_ERROR, source.HealthStatus(ctx).Checks["JOBS"].State.Value())
}

func TestScheduledRunnableWaitsForShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
		defer cancel()
		source := window.MustNewKeyedErrorHealthCheckSource("JOBS", window.UnhealthyIfAtLeastOneError)
		requests := make(chan struct{}, 1)
		release := make(chan struct{})
		failure := errors.New("flush failed")
		var runs int
		var logged error
		job := NewDefaultJob("flush", runnable.New("flush", func(ctx context.Context) error {
			runs++
			<-ctx.Done()
			<-release
			return errors.Join(ctx.Err(), failure)
		}), WithStartImmediately(true), WithRunRequests(requests), WithInterval(0),
			WithErrorLogger(func(_ context.Context, err error) { logged = err }))

		schedule := NewScheduledRunnable(job, source)
		done := make(chan error, 1)
		go func() { done <- schedule.Run(ctx) }()
		synctest.Wait()
		requests <- struct{}{}
		cancel()
		synctest.Wait()
		assert.Empty(t, done)
		close(release)
		assert.NoError(t, <-done)
		assert.ErrorIs(t, logged, failure)
		assert.Equal(t, health.HealthState_ERROR, source.HealthStatus(ctx).Checks["JOBS"].State.Value())
		assert.NoError(t, schedule.Run(ctx), "an already canceled schedule should return immediately")
		assert.Equal(t, 1, runs)
	})
}

func TestDefaultJobRunner_StartJobs(t *testing.T) {
	t.Run("starts job that runs on interval", func(t *testing.T) {
		ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
		defer cancel()
		healthCheckSource := window.MustNewKeyedErrorHealthCheckSource(health.CheckType("test"), window.UnhealthyIfAtLeastOneError)
		runner := NewDefaultJobRunner(healthCheckSource)
		var count atomic.Int32
		r := runnable.New("test-runnable", func(ctx context.Context) error {
			count.Add(1)
			return nil
		})
		job := NewDefaultJob("test-job", r, WithInterval(50*time.Millisecond))
		runner.StartJobs(ctx, []Job{job})
		assert.Eventually(t, func() bool {
			return count.Load() >= 3
		}, 500*time.Millisecond, 10*time.Millisecond)
	})
	t.Run("starts job immediately when configured", func(t *testing.T) {
		ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
		defer cancel()
		healthCheckSource := window.MustNewKeyedErrorHealthCheckSource(health.CheckType("test"), window.UnhealthyIfAtLeastOneError)
		runner := NewDefaultJobRunner(healthCheckSource)
		var executed atomic.Bool
		r := runnable.New("test-runnable", func(ctx context.Context) error {
			executed.Store(true)
			return nil
		})
		job := NewDefaultJob("test-job", r,
			WithInterval(time.Hour),
			WithStartImmediately(true),
		)
		runner.StartJobs(ctx, []Job{job})
		assert.Eventually(t, func() bool {
			return executed.Load()
		}, 100*time.Millisecond, 5*time.Millisecond)
	})
	t.Run("calls error logger on job failure", func(t *testing.T) {
		ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
		defer cancel()
		healthCheckSource := window.MustNewKeyedErrorHealthCheckSource(health.CheckType("test"), window.UnhealthyIfAtLeastOneError)
		runner := NewDefaultJobRunner(healthCheckSource)
		expectedErr := errors.New("job error")
		var loggedErr atomic.Value
		r := runnable.New("test-runnable", func(ctx context.Context) error {
			return expectedErr
		})
		job := NewDefaultJob("test-job", r,
			WithInterval(50*time.Millisecond),
			WithErrorLogger(func(ctx context.Context, err error) {
				loggedErr.Store(err)
			}),
		)
		runner.StartJobs(ctx, []Job{job})
		assert.Eventually(t, func() bool {
			v := loggedErr.Load()
			if v == nil {
				return false
			}
			return v.(error) == expectedErr
		}, 200*time.Millisecond, 10*time.Millisecond)
	})
	t.Run("stops job when context is cancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
		healthCheckSource := window.MustNewKeyedErrorHealthCheckSource(health.CheckType("test"), window.UnhealthyIfAtLeastOneError)
		runner := NewDefaultJobRunner(healthCheckSource)
		var count atomic.Int32
		r := runnable.New("test-runnable", func(ctx context.Context) error {
			count.Add(1)
			return nil
		})
		job := NewDefaultJob("test-job", r, WithInterval(50*time.Millisecond))
		runner.StartJobs(ctx, []Job{job})
		assert.Eventually(t, func() bool {
			return count.Load() >= 2
		}, 500*time.Millisecond, 10*time.Millisecond)
		cancel()
		countAtCancel := count.Load()
		assert.Eventually(t, func() bool {
			return count.Load() == countAtCancel
		}, 200*time.Millisecond, 50*time.Millisecond, "job should stop after context cancellation")
	})
	t.Run("starts multiple jobs", func(t *testing.T) {
		ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
		defer cancel()
		healthCheckSource := window.MustNewKeyedErrorHealthCheckSource(health.CheckType("test"), window.UnhealthyIfAtLeastOneError)
		runner := NewDefaultJobRunner(healthCheckSource)
		var executed1, executed2 atomic.Bool
		r1 := runnable.New("test-runnable-1", func(ctx context.Context) error {
			executed1.Store(true)
			return nil
		})
		r2 := runnable.New("test-runnable-2", func(ctx context.Context) error {
			executed2.Store(true)
			return nil
		})
		job1 := NewDefaultJob("test-job-1", r1, WithInterval(time.Hour), WithStartImmediately(true))
		job2 := NewDefaultJob("test-job-2", r2, WithInterval(time.Hour), WithStartImmediately(true))
		runner.StartJobs(ctx, []Job{job1, job2})
		assert.Eventually(t, func() bool {
			return executed1.Load() && executed2.Load()
		}, 100*time.Millisecond, 5*time.Millisecond)
	})
	t.Run("submits health check on job execution", func(t *testing.T) {
		ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
		defer cancel()
		healthCheckSource := window.MustNewKeyedErrorHealthCheckSource(health.CheckType("test"), window.UnhealthyIfAtLeastOneError)
		runner := NewDefaultJobRunner(healthCheckSource)
		var executed atomic.Bool
		r := runnable.New("test-runnable", func(ctx context.Context) error {
			executed.Store(true)
			return nil
		})
		job := NewDefaultJob("test-job", r, WithInterval(time.Hour), WithStartImmediately(true))
		runner.StartJobs(ctx, []Job{job})
		require.Eventually(t, func() bool {
			return executed.Load()
		}, 100*time.Millisecond, 5*time.Millisecond)
		var status health.HealthStatus
		var mu sync.Mutex
		assert.Eventually(t, func() bool {
			mu.Lock()
			defer mu.Unlock()
			status = healthCheckSource.HealthStatus(ctx)
			_, ok := status.Checks[health.CheckType("test")]
			return ok
		}, 100*time.Millisecond, 5*time.Millisecond)
		mu.Lock()
		defer mu.Unlock()
		assert.Equal(t, health.HealthState_HEALTHY, status.Checks[health.CheckType("test")].State.Value())
	})
	t.Run("submits error to health check on job failure", func(t *testing.T) {
		ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
		defer cancel()
		healthCheckSource := window.MustNewKeyedErrorHealthCheckSource(health.CheckType("test"), window.UnhealthyIfAtLeastOneError)
		runner := NewDefaultJobRunner(healthCheckSource)
		var executed atomic.Bool
		r := runnable.New("test-runnable", func(ctx context.Context) error {
			executed.Store(true)
			return errors.New("job failed")
		})
		job := NewDefaultJob("test-job", r,
			WithInterval(time.Hour),
			WithStartImmediately(true),
			WithErrorLogger(func(ctx context.Context, err error) {}),
		)
		runner.StartJobs(ctx, []Job{job})
		require.Eventually(t, func() bool {
			return executed.Load()
		}, 100*time.Millisecond, 5*time.Millisecond)
		var status health.HealthStatus
		var mu sync.Mutex
		assert.Eventually(t, func() bool {
			mu.Lock()
			defer mu.Unlock()
			status = healthCheckSource.HealthStatus(ctx)
			check, ok := status.Checks[health.CheckType("test")]
			return ok && check.State.Value() == health.HealthState_ERROR
		}, 100*time.Millisecond, 5*time.Millisecond)
		mu.Lock()
		defer mu.Unlock()
		assert.Equal(t, health.HealthState_ERROR, status.Checks[health.CheckType("test")].State.Value())
	})
	t.Run("recovers from panic and continues running", func(t *testing.T) {
		ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
		defer cancel()
		healthCheckSource := window.MustNewKeyedErrorHealthCheckSource(health.CheckType("test"), window.UnhealthyIfAtLeastOneError)
		runner := NewDefaultJobRunner(healthCheckSource)
		var count atomic.Int32
		r := runnable.New("test-runnable", func(ctx context.Context) error {
			c := count.Add(1)
			if c == 1 {
				panic("first iteration panic")
			}
			return nil
		})
		job := NewDefaultJob("test-job", r,
			WithInterval(50*time.Millisecond),
			WithStartImmediately(true),
			WithErrorLogger(func(ctx context.Context, err error) {}),
		)
		runner.StartJobs(ctx, []Job{job})
		assert.Eventually(t, func() bool {
			return count.Load() >= 2
		}, 500*time.Millisecond, 10*time.Millisecond, "job should continue running after panic")
	})
}

func TestDefaultJobRunner_RunRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
		defer cancel()
		healthCheckSource := window.MustNewKeyedErrorHealthCheckSource(health.CheckType("test"), window.UnhealthyIfAtLeastOneError)
		runner := NewDefaultJobRunner(healthCheckSource)
		requests := make(chan struct{}, 1)
		expectedErr := errors.New("requested run failed")
		var loggedErr error
		var runs int
		job := NewDefaultJob("test-job", runnable.New("test-runnable", func(ctx context.Context) error {
			runs++
			return expectedErr
		}), WithInterval(time.Hour), WithErrorLogger(func(ctx context.Context, err error) {
			loggedErr = err
		}), WithRunRequests(requests))
		runner.StartJobs(ctx, []Job{job})
		synctest.Wait()
		assert.Zero(t, runs)
		requests <- struct{}{}
		synctest.Wait()
		assert.Equal(t, 1, runs)
		assert.ErrorIs(t, loggedErr, expectedErr)
		assert.Equal(t, health.HealthState_ERROR, healthCheckSource.HealthStatus(ctx).Checks[health.CheckType("test")].State.Value())
		requests <- struct{}{}
		synctest.Wait()
		assert.Equal(t, 2, runs)
	})
}

func TestDefaultJobRunner_RunRequestsDuringExecution(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
		defer cancel()
		healthCheckSource := window.MustNewKeyedErrorHealthCheckSource(health.CheckType("test"), window.UnhealthyIfAtLeastOneError)
		runner := NewDefaultJobRunner(healthCheckSource)
		requests := make(chan struct{}, 1)
		release := make(chan struct{})
		var runs int
		job := NewDefaultJob("test-job", runnable.New("test-runnable", func(ctx context.Context) error {
			runs++
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil
		}), WithInterval(time.Hour), WithStartImmediately(true), WithRunRequests(requests))
		runner.StartJobs(ctx, []Job{job})
		synctest.Wait()
		assert.Equal(t, 1, runs)
		sent := make(chan struct{}, 3)
		for range 3 {
			go func() {
				requests <- struct{}{}
				sent <- struct{}{}
			}()
		}
		synctest.Wait()
		assert.Equal(t, 1, runs, "run requests must not overlap the active execution")
		assert.Len(t, sent, 1, "the remaining senders must be blocked on the full channel")
		close(release)
		synctest.Wait()
		assert.Len(t, sent, 3, "all blocked senders must be released")
		assert.Equal(t, 2, runs, "pending requests should result in one follow-up execution")
	})
}

func TestDefaultJobRunner_CoalescesUnbufferedRunRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
		defer cancel()
		healthCheckSource := window.MustNewKeyedErrorHealthCheckSource(health.CheckType("test"), window.UnhealthyIfAtLeastOneError)
		runner := NewDefaultJobRunner(healthCheckSource)
		requests := make(chan struct{})
		sent := make(chan struct{}, 3)
		for range 3 {
			go func() {
				requests <- struct{}{}
				sent <- struct{}{}
			}()
		}
		synctest.Wait()
		var runs int
		job := NewDefaultJob("test-job", runnable.New("test-runnable", func(ctx context.Context) error {
			runs++
			return nil
		}), WithInterval(time.Hour), WithRunRequests(requests))
		runner.StartJobs(ctx, []Job{job})
		synctest.Wait()
		assert.Len(t, sent, 3, "all blocked senders must be released")
		assert.Equal(t, 1, runs, "pending unbuffered requests should result in one execution")
	})
}

func TestDefaultJobRunner_CoalescesRunRequestsWithImmediateRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
		defer cancel()
		healthCheckSource := window.MustNewKeyedErrorHealthCheckSource(health.CheckType("test"), window.UnhealthyIfAtLeastOneError)
		runner := NewDefaultJobRunner(healthCheckSource)
		requests := make(chan struct{}, 3)
		for range 3 {
			requests <- struct{}{}
		}
		close(requests)
		var runs int
		job := NewDefaultJob("test-job", runnable.New("test-runnable", func(ctx context.Context) error {
			runs++
			return nil
		}), WithInterval(time.Hour), WithStartImmediately(true), WithRunRequests(requests))
		runner.StartJobs(ctx, []Job{job})
		synctest.Wait()
		assert.Equal(t, 1, runs, "the initial execution should satisfy all pending requests")
	})
}

func TestDefaultJobRunner_CoalescesRunRequestsWithTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
		defer cancel()
		healthCheckSource := window.MustNewKeyedErrorHealthCheckSource(health.CheckType("test"), window.UnhealthyIfAtLeastOneError)
		runner := NewDefaultJobRunner(healthCheckSource)
		requests := make(chan struct{}, 3)
		for range 3 {
			requests <- struct{}{}
		}
		var runs, remainingRequests int
		job := NewDefaultJob("test-job", runnable.New("test-runnable", func(ctx context.Context) error {
			runs++
			remainingRequests = len(requests)
			cancel()
			return nil
		}), WithInterval(0), WithRunRequests(requests))
		runner.StartJobs(ctx, []Job{job})
		synctest.Wait()
		assert.Equal(t, 1, runs)
		assert.Zero(t, remainingRequests, "pending requests must be drained when the timer and channel are both ready")
	})
}

func TestDefaultJobRunner_RunRequestsResetInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
		defer cancel()
		healthCheckSource := window.MustNewKeyedErrorHealthCheckSource(health.CheckType("test"), window.UnhealthyIfAtLeastOneError)
		runner := NewDefaultJobRunner(healthCheckSource)
		requests := make(chan struct{}, 1)
		release := make(chan struct{})
		runTimes := make(chan time.Time, 1)
		job := NewDefaultJob("test-job", runnable.New("test-runnable", func(ctx context.Context) error {
			runTimes <- time.Now()
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil
		}), WithInterval(10*time.Minute), WithRunRequests(requests))
		start := time.Now()
		runner.StartJobs(ctx, []Job{job})
		time.AfterFunc(5*time.Minute, func() { requests <- struct{}{} })
		time.AfterFunc(7*time.Minute, func() { close(release) })
		assert.WithinDuration(t, start.Add(5*time.Minute), <-runTimes, 0)
		synctest.Wait()
		time.AfterFunc(5*time.Minute, func() { close(requests) })
		assert.WithinDuration(t, start.Add(17*time.Minute), <-runTimes, 0, "the interval starts after execution finishes and is unchanged by closing the request channel")
		assert.WithinDuration(t, start.Add(27*time.Minute), <-runTimes, 0, "periodic execution continues after requests close")
	})
}

func TestDefaultJobRunner_RunRequestsFromValidated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(testcontext.GetTestContext(t))
		defer cancel()
		healthCheckSource := window.MustNewKeyedErrorHealthCheckSource(health.CheckType("test"), window.UnhealthyIfAtLeastOneError)
		runner := NewDefaultJobRunner(healthCheckSource)
		source := refreshable.New("initial")
		validated, unsubscribe, err := refreshable.Validate(ctx, source, func(ctx context.Context, value string) error {
			return nil
		})
		require.NoError(t, err)
		defer unsubscribe()
		var values []string
		job := NewDefaultJob("test-job", runnable.New("test-runnable", func(ctx context.Context) error {
			value, err := validated.Validation()
			if err != nil {
				return err
			}
			values = append(values, value)
			return nil
		}), WithInterval(time.Hour), WithRunRequestsFromValidated(ctx, validated))
		runner.StartJobs(ctx, []Job{job})
		synctest.Wait()
		assert.Equal(t, []string{"initial"}, values)
		source.Update("first update")
		synctest.Wait()
		assert.Equal(t, []string{"initial", "first update"}, values)
		source.Update("second update")
		synctest.Wait()
		assert.Equal(t, []string{"initial", "first update", "second update"}, values)
		cancel()
		synctest.Wait()
		source.Update("after cancellation")
		assert.Empty(t, job.GetRunRequests(ctx), "canceling the context must remove the subscription")
	})
}
