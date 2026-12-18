<p align="right">
<a href="https://autorelease.general.dmz.palantir.tech/palantir/witchcraft-go-tasks"><img src="https://img.shields.io/badge/Perform%20an-Autorelease-success.svg" alt="Autorelease"></a>
</p>

witchcraft-go-tasks
===================

[![](https://godoc.org/github.com/palantir/witchcraft-go-tasks?status.svg)](http://godoc.org/github.com/palantir/witchcraft-go-tasks)

`witchcraft-go-tasks` defines primitives for background task execution, runnable tasks, job scheduling, worker pools, caches and queues.

Supervised task groups
----------------------

Use a [task group](https://pkg.go.dev/github.com/palantir/witchcraft-go-tasks/taskgroup) when several workers must stop together. Each component can contribute tasks and checks independently. This service builds a fresh group for each session and includes the index only when enabled.

```go
func (c *Cache) Tasks() []taskgroup.Option {
    return []taskgroup.Option{
        taskgroup.Forever(c.watcher),
        taskgroup.Jobs(c.refresh),
        taskgroup.WithHealth(c.health),
    }
}

func (i *Index) Tasks() []taskgroup.Option {
    return []taskgroup.Option{
        taskgroup.MustSucceed(i.migration),
        taskgroup.Forever(i.worker),
        taskgroup.WithHealth(i.health),
    }
}

func runSession(ctx context.Context, cache *Cache, index *Index) error {
    opts := cache.Tasks()
    if index != nil {
        opts = append(opts, index.Tasks()...)
    }
    return taskgroup.New("session", opts...).Run(ctx)
}
```

To expose health only during a session, register `group.Health()` before calling
`group.Run(ctx)` and unregister it when `Run` returns.

Give jobs unique names across components. `New` panics on duplicate job names
because the health window uses them as keys.
The default job check here is `SESSION_JOBS`. Names such as `cache-sync` and
`cache_sync` both produce `CACHE_SYNC_JOBS`. When publishing both groups together,
pass a fresh `window.KeyedErrorHealthCheckSource` with a distinct check type to
`taskgroup.WithJobHealth` for one of them.

All tasks start concurrently. A migration can finish successfully while the worker
continues. A worker exit or migration error cancels the group. Periodic failures
affect health and the schedule continues. For a single schedule, use
`jobs.NewScheduledRunnable(cache.refresh, jobHealth).Run(ctx)`.

`Run` waits for every started task, including in-flight jobs. Each task must respect
cancellation and wait for its own goroutines. A wrapper that returns before its
work finishes, such as `runnable.WithTimeout`, cannot provide this guarantee.

License
-------
This project is made available under the [Apache 2.0 License](http://www.apache.org/licenses/LICENSE-2.0).
