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

// Package runnable builds and combines named tasks. Use NewParallel for
// independent work and NewSupervised when a failure should stop siblings.
package runnable

import (
	"context"

	werror "github.com/palantir/witchcraft-go-error"
	"github.com/palantir/witchcraft-go-logging/wlog/svclog/svc1log"
	"github.com/palantir/witchcraft-go-logging/wlog/wapp"
	wparams "github.com/palantir/witchcraft-go-params"
	"github.com/palantir/witchcraft-go-tasks/function"
	"golang.org/x/sync/errgroup"
)

// NewSupervised runs tasks concurrently under a shared cancellation context.
// The first error cancels siblings. Run waits for every started task to finish,
// then returns that error unchanged. Panics are logged and converted to errors.
// A successful task leaves siblings running. Wrap long-lived tasks with
// [MustRunUntilCanceled] to reject early exits.
//
// Parent cancellation asks tasks to stop. Run returns nil if all tasks return
// nil, even when the parent is canceled. A task that returns ctx.Err() or an
// error wrapping it reports a failure. Tasks must join their own goroutines
// and return nil on clean shutdown.
//
// NewSupervised copies the task list. Each Run has its own lifecycle, so reuse
// and concurrent calls are safe if the tasks support them. An empty list or an
// already canceled context returns nil without starting work.
func NewSupervised(name string, tasks ...function.NamedRunnable) function.NamedRunnable {
	children := make([]RunFn, len(tasks))
	for i, task := range tasks {
		taskName := task.Name()
		children[i] = func(ctx context.Context) error {
			ctx = wparams.ContextWithSafeParam(ctx, "runnableName", taskName)
			logger := svc1log.FromContext(ctx)
			logger.Debug("Runnable starting")
			// Startup logging may have blocked while the supervisor was canceled.
			if ctx.Err() != nil {
				return nil
			}
			defer logger.Debug("Runnable finished")
			return wapp.RunWithRecoveryLoggingWithError(ctx, task.Run)
		}
	}

	return New(name, func(ctx context.Context) error {
		ctx = wparams.ContextWithSafeParam(ctx, "supervisorName", name)
		group, ctx := errgroup.WithContext(ctx)
		for _, child := range children {
			if ctx.Err() != nil {
				break
			}
			group.Go(func() error {
				return child(ctx)
			})
		}
		return group.Wait()
	})
}

// MustRunUntilCanceled wraps a long-lived task so that returning nil before
// cancellation is an error. It preserves the task's name and any returned error.
func MustRunUntilCanceled(task function.NamedRunnable) function.NamedRunnable {
	name := task.Name()
	return New(name, func(ctx context.Context) error {
		if ctx.Err() != nil {
			return nil
		}
		err := task.Run(ctx)
		if err == nil && ctx.Err() == nil {
			return werror.ErrorWithContextParams(ctx, "runnable returned unexpectedly", werror.SafeParam("runnableName", name))
		}
		return err
	})
}
