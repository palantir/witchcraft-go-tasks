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

package async

import (
	"context"

	"github.com/palantir/witchcraft-go-logging/wlog/wapp"
	"github.com/palantir/witchcraft-go-tasks/function"
)

// Start runs fn once in a new goroutine and returns a future that shares its
// result and error across all calls to Get. A panic in fn is logged and
// returned as an error.
//
// If ctx is already canceled when the goroutine starts, it skips fn and
// returns ctx.Err(). Once running, fn is responsible for observing ctx.
//
// Canceling the context passed to Get ends only that wait. If the result
// is already available, Get returns it even if the wait context is canceled.
func Start[T any](ctx context.Context, fn function.SupplierFunc[T]) Future[T] {
	var result T
	var err error
	done := make(chan struct{})
	go func() {
		defer close(done)
		err = wapp.RunWithRecoveryLoggingWithError(ctx, func(ctx context.Context) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			var runErr error
			result, runErr = fn(ctx)
			return runErr
		})
	}()

	return NewFunctionalFuture(func(waitCtx context.Context) (T, error) {
		select {
		case <-done:
		case <-waitCtx.Done():
			// Both cases can be ready. Prefer a completed result.
			select {
			case <-done:
			default:
				return *new(T), waitCtx.Err()
			}
		}
		return result, err
	})
}
