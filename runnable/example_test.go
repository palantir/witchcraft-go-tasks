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
	"context"
	"fmt"

	"github.com/palantir/witchcraft-go-health/v2/sources/window"
	"github.com/palantir/witchcraft-go-tasks/function"
	"github.com/palantir/witchcraft-go-tasks/jobs"
	"github.com/palantir/witchcraft-go-tasks/runnable"
)

func ExampleNewSupervised() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ready := make(chan struct{})
	watch := runnable.New("watch", func(ctx context.Context) error {
		close(ready)
		<-ctx.Done()
		fmt.Println("watch stopped")
		return nil
	})
	refresh := jobs.NewDefaultJob("refresh", function.RunnableFunc(func(ctx context.Context) error {
		<-ready
		fmt.Println("cache refreshed")
		cancel()
		return nil
	}), jobs.WithStartImmediately(true))

	jobHealth := window.MustNewKeyedErrorHealthCheckSource("CACHE_JOBS", window.HealthyIfNoRecentErrors)
	group := runnable.NewSupervised("cache",
		runnable.MustRunUntilCanceled(watch),
		jobs.NewScheduledRunnable(refresh, jobHealth),
	)
	fmt.Println(group.Run(ctx))
	// Output:
	// cache refreshed
	// watch stopped
	// <nil>
}
