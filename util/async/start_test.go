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

package async_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/palantir/witchcraft-go-tasks/util/async"
	"github.com/stretchr/testify/require"
)

func TestStartSharesResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		calls := 0
		future := async.Start(t.Context(), func(context.Context) (int, error) {
			calls++
			<-release
			return 42, nil
		})
		synctest.Wait()
		require.Equal(t, 1, calls, "work should start before Get")

		results := make(chan int, 2)
		for range 2 {
			go func() {
				value, err := future.Get(t.Context())
				if err != nil {
					t.Error(err)
				}
				results <- value
			}()
		}
		synctest.Wait()
		require.Empty(t, results)
		close(release)
		require.Equal(t, 42, <-results)
		require.Equal(t, 42, <-results)

		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		value, err := future.Get(canceled)
		require.NoError(t, err)
		require.Equal(t, 42, value)
		require.Equal(t, 1, calls)
	})
}

func TestStartCancelWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		future := async.Start(t.Context(), func(ctx context.Context) (int, error) {
			<-release
			return 42, ctx.Err()
		})
		waitCtx, cancel := context.WithCancel(t.Context())
		waited := make(chan error, 1)
		go func() {
			_, err := future.Get(waitCtx)
			waited <- err
		}()
		synctest.Wait()
		require.Empty(t, waited)
		cancel()
		require.ErrorIs(t, <-waited, context.Canceled)

		close(release)
		value, err := future.Get(t.Context())
		require.NoError(t, err)
		require.Equal(t, 42, value)
	})
}

func TestStartAlreadyCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	future := async.Start(ctx, func(context.Context) (int, error) {
		t.Error("unexpected call to supplier")
		return 1, nil
	})
	value, err := future.Get(t.Context())
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, value)
}

func TestStartCancelOperation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		failure := errors.New("cleanup failed")
		future := async.Start(ctx, func(ctx context.Context) (int, error) {
			<-ctx.Done()
			return 1, failure
		})
		synctest.Wait()
		cancel()
		for range 2 {
			value, err := future.Get(t.Context())
			require.ErrorIs(t, err, failure)
			require.Equal(t, 1, value)
		}
	})
}

func TestStartPanic(t *testing.T) {
	failure := errors.New("supplier failed")
	future := async.Start(t.Context(), func(context.Context) (int, error) {
		panic(failure)
	})
	value, err := future.Get(t.Context())
	require.ErrorIs(t, err, failure)
	require.Zero(t, value)
}
