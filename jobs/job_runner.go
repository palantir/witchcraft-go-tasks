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

// Package jobs schedules serial, periodic executions of background work.
// Use JobRunner to start jobs asynchronously or NewScheduledRunnable to wait
// for a schedule and its last execution to stop.
package jobs

import (
	"context"
	"time"

	"github.com/palantir/witchcraft-go-health/v2/sources/window"
	"github.com/palantir/witchcraft-go-logging/wlog/svclog/svc1log"
	"github.com/palantir/witchcraft-go-logging/wlog/wapp"
	wparams "github.com/palantir/witchcraft-go-params"
	"github.com/palantir/witchcraft-go-tasks/function"
	"github.com/palantir/witchcraft-go-tasks/internal/cancellation"
	"github.com/palantir/witchcraft-go-tasks/runnable"
	"github.com/palantir/witchcraft-go-tracing/wtracing"
)

type defaultJobRunner struct {
	keyedErrorHealthCheckSource window.KeyedErrorHealthCheckSource
}

// NewDefaultJobRunner returns the default implementation of the JobRunner.
//
// The runner executes each job in its own goroutine, respecting the job's interval and
// start-immediately settings. It integrates with the provided KeyedErrorHealthCheckSource
// to report job execution results, excluding cancellation-only errors.
//
// Features:
//   - Runs each job asynchronously in a separate goroutine
//   - Supports additional run requests configured with WithRunRequests
//   - Recovers from panics in Job.Run and logs them
//   - Adds tracing spans for each job execution
//   - Logs job lifecycle events (start, errors) via svc1log
//   - Stops all jobs gracefully when the context is cancelled
//
// Example:
//
//	healthCheckSource := window.MustNewKeyedErrorHealthCheckSource(
//	    health.CheckType("jobs"),
//	    window.UnhealthyIfAtLeastOneError,
//	)
//	runner := NewDefaultJobRunner(healthCheckSource)
//	runner.StartJobs(ctx, []Job{job1, job2})
func NewDefaultJobRunner(keyedErrorHealthCheckSource window.KeyedErrorHealthCheckSource) JobRunner {
	return &defaultJobRunner{
		keyedErrorHealthCheckSource: keyedErrorHealthCheckSource,
	}
}

// StartJobs starts all of the provided jobs. Creates a new goroutine for each job.
func (d defaultJobRunner) StartJobs(ctx context.Context, jobs []Job) {
	for _, job := range jobs {
		go d.startJob(ctx, job)
	}
}

// NewScheduledRunnable returns a runnable named after job. Run executes the job
// serially on its schedule and on request. Errors and panics from Job.Run are
// reported through health and Job.LogError without stopping the schedule.
// Panics in scheduling callbacks and Job.LogError propagate to the caller.
//
// Run returns nil after cancellation and any in-flight execution has returned.
// Job.Run should return nil or wrap the cancelled context's Err or Cause on
// clean shutdown. Other errors, including joined failures, are still reported.
func NewScheduledRunnable(job Job, health window.KeyedErrorHealthCheckSource) function.NamedRunnable {
	runner := defaultJobRunner{keyedErrorHealthCheckSource: health}
	return runnable.New(job.Name(), func(ctx context.Context) error {
		runner.startJob(ctx, job)
		return nil
	})
}

func (d defaultJobRunner) startJob(ctx context.Context, job Job) {
	if ctx.Err() != nil {
		return
	}
	ctx = wparams.ContextWithSafeParam(ctx, "jobName", job.Name())
	requests := job.GetRunRequests(ctx)
	var delay time.Duration
	if !job.ShouldStartImmediately(ctx) {
		delay = job.GetInterval(ctx)
	}
	svc1log.FromContext(ctx).Info("Starting scheduler for job")
	timer := time.NewTimer(delay)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-requests:
			if !ok {
				requests = nil
				continue
			}
		case <-timer.C:
		}
		drainRunRequests(ctx, requests)
		if ctx.Err() != nil {
			return
		}
		d.runJobNoError(ctx, job)
		if ctx.Err() != nil {
			return
		}
		timer.Reset(job.GetInterval(ctx))
	}
}

func drainRunRequests(ctx context.Context, requests <-chan struct{}) {
	for ctx.Err() == nil {
		select {
		case _, ok := <-requests:
			if !ok {
				return
			}
		default:
			return
		}
	}
}

func (d defaultJobRunner) runJobNoError(ctx context.Context, job Job) {
	fnSpan, ctx := wtracing.StartSpanFromTracerInContext(ctx, "defaultJobRunner.runJobNoError")
	defer fnSpan.Finish()
	svc1log.FromContext(ctx).Debug("Starting single iteration of the job")
	err := wapp.RunWithRecoveryLoggingWithError(ctx, job.Run)
	if cancellation.Is(ctx, err) {
		return
	}
	d.keyedErrorHealthCheckSource.Submit(ctx, job.Name(), err)
	if err != nil {
		job.LogError(ctx, err)
	}
}
