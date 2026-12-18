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

// Package taskgroup runs a fixed set of background tasks under a shared
// cancellation context. Create a fresh Group for each lifetime.
package taskgroup

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"

	werror "github.com/palantir/witchcraft-go-error"
	"github.com/palantir/witchcraft-go-health/v2/conjure/witchcraft/api/health"
	"github.com/palantir/witchcraft-go-health/v2/sources/window"
	"github.com/palantir/witchcraft-go-health/v2/status"
	"github.com/palantir/witchcraft-go-logging/wlog/wapp"
	wparams "github.com/palantir/witchcraft-go-params"
	"github.com/palantir/witchcraft-go-tasks/function"
	"github.com/palantir/witchcraft-go-tasks/internal/cancellation"
	"github.com/palantir/witchcraft-go-tasks/jobs"
	"github.com/palantir/witchcraft-go-tasks/runnable"
	"golang.org/x/sync/errgroup"
)

// Group is a single-use function.NamedRunnable with fixed membership.
// Tasks must stop on cancellation and join their own goroutines before returning.
type Group struct {
	name    string
	tasks   []task
	health  status.HealthCheckSource
	started atomic.Bool
}

type task struct {
	function.NamedRunnable
	forever bool
}

type options struct {
	tasks     []task
	jobs      []jobs.Job
	jobHealth window.KeyedErrorHealthCheckSource
	sources   []status.HealthCheckSource
}

// Option configures a Group at construction. Forever, MustSucceed, Jobs and
// WithHealth each snapshot their inputs and add to any earlier registrations.
type Option func(*options)

// New creates a group without starting any work. Use stable, log-safe names
// for the group and its tasks. New panics if two jobs have the same name.
func New(name string, opts ...Option) *Group {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	if len(o.jobs) > 0 {
		if o.jobHealth == nil {
			checkType := strings.ToUpper(strings.ReplaceAll(name, "-", "_")) + "_JOBS"
			o.jobHealth = window.MustNewKeyedErrorHealthCheckSource(health.CheckType(checkType), window.HealthyIfNoRecentErrors)
		}
		o.sources = append(o.sources, o.jobHealth)
		seen := make(map[string]bool, len(o.jobs))
		for _, job := range o.jobs {
			schedule := jobs.NewScheduledRunnable(job, o.jobHealth)
			jobName := schedule.Name()
			if seen[jobName] {
				panic("taskgroup: duplicate job name: " + jobName)
			}
			seen[jobName] = true
			o.tasks = append(o.tasks, task{schedule, true})
		}
	}
	return &Group{name: name, tasks: o.tasks, health: status.NewCombinedHealthCheckSource(o.sources...)}
}

// Forever adds tasks that must keep running until cancellation.
// Returning nil while the group is active is a terminal error.
func Forever(tasks ...function.NamedRunnable) Option {
	return runnables(true, tasks)
}

// MustSucceed adds tasks that may finish successfully while other tasks continue.
func MustSucceed(tasks ...function.NamedRunnable) Option {
	return runnables(false, tasks)
}

func runnables(forever bool, tasks []function.NamedRunnable) Option {
	tasks = slices.Clone(tasks)
	return func(o *options) {
		for _, r := range tasks {
			o.tasks = append(o.tasks, task{r, forever})
		}
	}
}

// Jobs adds periodic jobs. Failures affect health and leave the schedule running.
// Use unique job names within the group because health is keyed by job name.
func Jobs(periodic ...jobs.Job) Option {
	periodic = slices.Clone(periodic)
	return func(o *options) {
		o.jobs = append(o.jobs, periodic...)
	}
}

// WithJobHealth sets the health source for all Jobs. The last such option wins.
// By default each group with jobs gets its own window.HealthyIfNoRecentErrors
// check. Its type is the uppercased group name with hyphens replaced by
// underscores and "_JOBS" appended. Supply fresh sources with distinct check
// types when publishing groups whose names produce the same default.
func WithJobHealth(source window.KeyedErrorHealthCheckSource) Option {
	return func(o *options) {
		o.jobHealth = source
	}
}

// WithHealth adds application health sources. To include a nested group's
// health, pass its Health() explicitly.
func WithHealth(sources ...status.HealthCheckSource) Option {
	sources = slices.Clone(sources)
	return func(o *options) {
		o.sources = append(o.sources, sources...)
	}
}

// Name returns the group's runnable name.
func (g *Group) Name() string {
	return g.name
}

// Health returns the combined source for application checks and any jobs.
// Use distinct check types. Later sources override earlier ones, with job
// health included last. The source can be polled before, during and after Run.
func (g *Group) Health() status.HealthCheckSource {
	return g.health
}

// Run starts the tasks concurrently and waits for every started task to return.
// The first runnable failure or panic cancels siblings and is returned after
// shutdown. Individual job executions report failures through Health instead.
// For clean shutdown, return nil or an error matching the cancelled context's
// Err or Cause. Translate any task-specific shutdown errors in the task itself.
// An independent failure joined with a cancellation error still fails the group.
// An empty group, successful finite tasks or clean cancellation return nil.
// An already cancelled context starts no tasks. A second call returns an error.
func (g *Group) Run(ctx context.Context) error {
	if g.started.Swap(true) {
		return werror.ErrorWithContextParams(ctx, "task group already started", werror.SafeParam("taskGroup", g.name))
	}

	ctx = wparams.ContextWithSafeParam(ctx, "taskGroup", g.name)
	group, ctx := errgroup.WithContext(ctx)
	for _, t := range g.tasks {
		group.Go(func() error {
			return wapp.RunWithRecoveryLoggingWithError(ctx, t.runWithLogging)
		})
	}
	return group.Wait()
}

func (t task) runWithLogging(ctx context.Context) error {
	if ctx.Err() != nil {
		return nil
	}
	return runnable.New(t.Name(), func(ctx context.Context) error {
		// Recover with the runnable name added by WithServiceLogging.
		return wapp.RunWithRecoveryLoggingWithError(ctx, t.run)
	}, runnable.WithServiceLogging()).Run(ctx)
}

func (t task) run(ctx context.Context) error {
	if ctx.Err() != nil {
		return nil
	}
	err := t.Run(ctx)
	if cancellation.Is(ctx, err) {
		return nil
	}
	if err == nil && t.forever && ctx.Err() == nil {
		return werror.ErrorWithContextParams(ctx, "forever runnable returned unexpectedly")
	}
	return err
}
