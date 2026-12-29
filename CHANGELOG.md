# Change Log

## 0.3.17

This is mainly a bugfix and cleanup release. It fixes a long-standing bug in `jepsen.history` and makes stacktraces from concurrent tasks easier to read. Tests can stream large operations to disk without blowing up. It modernizes the Knossos Linearizability checker for today's OpenJDK and Clojure, removes `jepsen.txn` and `jepsen.charybdefs, and streamlines several minor issues with node roles. The latest version of Elle categorizes anomalies more precisely. It also fixes the Kafka tests, which were broken by a previous release.

### Bugfixes

- `jepsen.history.folds/fuse` correctly propagates reduced values. Folds often implicitly fused together passes, so any reduction over a history that used early returns could theoretically throw. This was a long-standing bug in jepsen.history that I'm pleased to have finally fixed.
- `store.format` only chunked large vectors (like the history) by the number of elements, not their size in bytes. A test which produced very large operations would write out a chunk of several GB which, although correctly written, could not be deserialized since it exceeded the maximum size of a mapped ByteBuffer. We now limit these chunks on both read and write paths. History chunks are at most 16384 elements *or* about 1 GB, whichever comes first.
- `tests.kafka` generators no longer explode; they were broken by the introduction of the new append/rw test max-key trackers.
- `tests.kafka` no longer reports a nonmonotonic poll error when a client assigns itself an existing topic-partition with `:seek-to-beginning?`.
- `role/restricted-db`, when asked for primary nodes, now returns only those nodes which are present in the test map. This means a generator of, say, coordinator faults will no longer receive *all* primaries, just the coordinator primaries.

### API Changes

- `jepsen.txn` is removed. There were essentially only two users of the library, and both only needed a few functions.
- `jepsen.charybdefs` is removed. It hasn't been maintained in almost a decade, and nobody seemed to be actively using it.
- `elle.core/DataExplainer` has a new `priority` function, which custom explainers must implement.

### New Features

- Elle now reports additional anomalies, especially when given non-overlapping models. When asked to verify Strong Serializability, it will try to identify (e.g) g1c-process, rather than only looking for g1c-realtime. This also lets us catch anomalies that would have gone missing when users ask for multiple, non-dominating consistency models, like [:strong-session-snapshot-isolation :strong-read-commited].
- `store.fressian` now supports Bifurcan lists, maps, and sets, if you'd like to serializze them.
- `control.util/process-running?`: a new function to tell whether a named process is running.
- `role/restricted-client-2`: a variant of `restricted-client` which does not remap processes to different nodes. This will replace `restricted-client` later, but I want to allow time for a proper deprecation warning.

### Minor Changes

- `history.task` now throws exceptions with additional stacktrace information. This is a little noisy, but it at least helps you track down the caller when something goes wrong.
- Jepsen and its dependencies are now generally ready for Clojure 1.13, which broke a few older libraries like Analemma
- Knossos no longer uses high-scale-lib for its cache, which used some deprecated JVM features. Java.util.concurrent's ConcurrentHashMap is fast now!
- `nemesis.combined` no longer picks `:majority` or `:minority` for DB faults when too few nodes are available.
- `control.net-test` no longer relies on aphyr.com's IP address.
- `client/invoke!` has better docs now.
- `checker.timeline`'s checker is now a deftype, not a reify.
- Additional migration to clj-commons' version of Slingshot.
- Jepsen now lives at the top level of its repository, instead of a subdirectory. RIP the monorepo!

### Dependency Bumps

- clojure 1.12.8
- elle 0.2.9
- http-kit 2.9.0
- jepsen.generator 0.1.10
- jepsen.history 0.1.10
- knossos 0.3.18
- slingshot 0.14.23
- sshj 0.50.0
- tools.logging 1.3.2

## 0.3.16

This release is focused on generators. We have a family of functions for
generating random strings, and for filtering random functions. Two new
generators allow you to run generators on each node in a test, and to stamp a
node field on invocations. Combined nemeses can rotate through mixtures of
faults over time. Roles can restrict generators and nemesis packages.

### Bugfixes

- `tests.cycle`'s final generator now reads every key, rather than missing the maximum and final batches
- `nemesis.combined/package-gen` now issues a delay, rather than a sleep, which shortens the wait time at the end of a test

### API Changes

- `role/restrict-client` is deprecated; use `restrict-generator` instead.

### New Features

- `generator/with-node`: adds a `:node` field to each operation
- `generator/each-node`: runs a separate instance of a generator for each node

- `generator.test` now simulates log and sleep operations, so you can test them
- `random/str`: generate random unicode strings.
- `random/filter-fn`: wrap a (presumably random) function so that its outputs pass a predicate
- `random/zipf-codepoint`: generate random codepoints
- `random/zipf-alphanumeric-codepoint`: generate alphanumeric codepoints
- `nemesis.combined/package-gen`: generates nemesis operations from a shifting mixture of packages over time
- `role/restrict-generator`: restricts a generator to just one role
- `control.util/strip-ansi-escapes`: remove ANSI color escapes from a log file

# Minor changes:

- `jepsen.generator` now uses the clj-commons version of slingshot
- `generator.interpreter` now throws a better error message for malformed sleep operations
- `generator/limit`: sleep and log operations no longer count towards the limit
- `generator/sleep`: better error messages when you don't provide a numeric argument
- `os.debian` installs `less` and `colorized-logs` by default; we use them all the time
- ` cli/parse-comma-separated-kws`: a utility we use all the time in argument parsing
- `checker.plot`: better errors when histories are empty
- clojure 1.12.7
- tools.logging 1.3.2
- jepsen.generator 0.1.9
- knossos 0.3.17
- ring 1.15.6

## 0.3.15

This release fixes a major bug in Elle's `rw-register` workload, which in turn
was caused by https://github.com/lacuna/bifurcan/issues/60 and
https://github.com/lacuna/bifurcan/issues/59. These are now fixed upstream. The
`control.util/grepkill!` function was also nonfunctional, and is now fixed.
There are also a few minor dependency bumps, and better support for using roles
with generators that depend on `(:nodes test)`.

### Bugfixes

- Elle 0.2.8 fixes a major correctness bug which caused `rw-register` workloads
  to incorrectly infer cyclic version orders for keys. This was due to a bug in
  the underlying Bifurcan data structure library used throughout Jepsen; that bug
  has now been fixed upstream.
- `control.util/grepkill!` has silently done nothing since 0.3.12: a
  misplaced paren left its timeout with an empty body, so it never sent a
  signal. Kill faults built on `grepkill!` (which sends SIGKILL by default)
  and pause/resume faults built on `grepkill! :stop`/`:cont` did nothing.
  It sends signals again.

### Minor Changes

- `(generator/mix [x)]` now returns `x`.
- `generator.test` simulation functions can now take an optional test map.
- `role/restrict-generator`: wraps a generator in one which only sees nodes for
  a specific role
- `role/restrict-nemesis-package` now restricts the generator as well. This
  works better with generators that need to target specific nodes.
- jepsen.history 0.1.9
- jepsen.generator 0.1.6
- sshj 0.41.2

## 0.3.14

This release focuses on generator performance and correctness, and introduces
several new generators. It also improves the web interface and fixes some
long-standing issues with time zones.

### Bugfixes

- `generator/process-limit` could crash when it received an update before being
  asked for an operation.
- `generator/process-limit` can now limit to fewer processes than there are
  available threads.
- `generator/reserve` now nests properly within other `reserve`s, or other
  generators which restrict threads.
- `generator/limit` no longer counts down the limit when operations are
  `:pending`.
- `checker/counter` now ignores nemesis operations

### API Changes

- `generator/stagger` now uses an exponential, rather than uniform distribution
  of delays between operations. You often want very short and much longer
  delays between operations, especially for nemeses; now stagger will produce
  these.
- `jepsen.generator` now uses `jepsen.random` throughout. This shouldn't affect
  tests of actual databases (since the values are similarly random), but it
  will change the deterministic pseudorandom choices observed by tests of the
  generators themselves.
- Jepsen test directories and files now include time zones. This makes them
  properly portable across different zones.
- `checker/set` considers empty histories valid; this makes it easier to check
  independent sets even when the database is down for the full duration of a
  key.

### New Features

- `generator/track`: keeps track of some value extracted from each operation.
- `generator/until`: a generalized version of `until-ok`
- `generator/relaxed-reconnect`: when a thread can't open a client, give it a short rest
- A new CLI option `--seed` provides some degree of replayable deterministic
  randomness
- `independent/track-keys` and `final-generator` let you perform some final
  operation at the end of a test across all keys.
- The web interface now lets you preview and browse `test.jepsen` files; it
  shows the test map without `:results` or `:history`.

### Minor Changes

- `generator.interpreter` now updates its generator when operations are
  `:pending`. This significantly improves performance by allowing expensive
  computations, like functions used as generators, to be memoized rather than
  re-evaluated many times in a row.
- `cli/parse-concurrency` now allows `nil`; this is helpful when
  workloads want to suggest their own concurrencies.
- Jepsen no longer depends on Joda Time; we now use `java.time` throughout.
- The web interface now displays times in the local time zone
- The web interface no longer caches incomplete tests.
- `tests.cycle` uses the new `track` generator to keep track of its maximum keys.
- Clojure 1.12.6
- SSHJ 0.41.1

## 0.3.13

This is a small release. It makes expensive generators more efficient with a
cache, allows rw and append tests a final chance to detect data loss at the end
of tests, and lets file snapshot nemeses run when `/tmp` is on a different
kind of filesystem.

### New Features

- `generator/cache`: caches operations from an expensive generator to reduce
  (e.g.) IO costs.
- `tests.cycle.rw` and `append` now come with `:final-generator` and
  `:wrap-generator` which, during the final phase of a test, can issue final
   reads of all keys.
- `snapshot-file-chunks` now works across filesystem types.

### Minor Changes

- `core/prepare-test`: Don't double-wrap generators in `Forgettable` when run as
a part of `test-all`. This didn't break anything, but it was unnecesary.



## 0.3.12

A big release! This fixes several deadlocks and a safety error in Elle's inference of version orders for rw workloads which caused tests to incorrectly report that version orders were cyclic. It also adds new features: more sophisticated transaction generation and checking for Elle, more robust, useful client setup/teardown, and better support for multi-role tests with dependencies between components. There are a slew of quality-of-life improvements: compact printing of operations, automatically inferring network devices, the ability to serialize byte arrays, initialize Jepsen's random seeds, flattening deeply nested checkers, and so on.

### Bugfixes

- `jepsen.history` had a deadlock in calls to `invocation` and `completion` for `SparseHistory`.
- `checker.perf` could crash when trying to render performance plots for histories where operations never completed. It now skips these operations.
- Under specific conditions, Elle could incorrectly infer that the version order for a key was cyclic despite no cycle existing. This bug was caused by the incorrect use of a mutable data structure for performance. It seems to have been rare: it hinged on a specific combination of search order and the specific `:index` values of operations, and took years to appear in Jepsen's tests.
- Elle failed to detect internal anomalies in rw and append workloads where a key's value was known to exist, but a read returned `nil`. It now catches these anomalies.
- `jepsen.role` allowed each DB setup thread to wait on their own individually-assigned barriers, causing deadlock during setup. It now generates a shared barrier for all nodes in a role on DB setup.
- `db.watchdog`'s `teardown!` would fail to tear down the wrapped DB when no watchdog existed.

### API Changes

- Client setup/teardown has been reworked. We now call `client/teardown!` at the start of each test, before `client/setup!`; this ensures that workloads start with a clean state when (e.g.) testing a hosted service. We create dedicated clients for setup/teardown, rather than using the same ones for the main `invoke` calls; this is more robust when a client (e.g.) decides its node is inaccessible and refuses to run `teardown!`. Finally, client teardown is skipped when testing with `--leave-db-running`; this ensures you can inspect DB state.
- Jepsen is now built for JDK 21+
- `control.util/ls-full` is deprecated; use `(ls dir {:full-path? true})`.
- A new namespace, `jepsen.print`, takes over printing and logging output. Many functions from `jepsen.util` now live here.

### New Features

- Operations now print as maps in `results.edn`, which makes things *much* more readable.
- Elle can now take a new `:transaction-order` key for checking read-write registers. This allows databases which know (or think they know) the order of transactions to specify it; Elle can use this to infer version orders and detect anomalies that would otherwise go hidden.
- Elle now supports a Zipfian distribution for the frequency of keys in the pool.
- Elle now generates a Zipfian distributed number of writes per key. Previously, the number of writes per key was constant, which caused tests to miss bugs that required frequent creation of new keys. Now we generate a variety of short-lived and long-lived keys in a single test. The defaults have been re-tuned to hopefully yield a good balance of long-lived-but-reasonably-debuggable histories.
- `role/db` can express dependencies between roles, making it easy to say "Don't start this service until postgres is up".
- `checker/flatten`: flattens deeply composed checkers.
- `jepsen.net` automatically infers which network device to use, rather than hardcoding `eth0`.
- `rand/set-rng!` and `set-seed!`: allows setting Jepsen's RNG once. Helpful for building deterministic test runs.

### Minor Changes

- We now use `dom.top.core/timeout` instead of `jepsen.util/timeout`. This seems significantly more robust when dealing with (e.g.) clients that swallow or retry InterruptedExceptions.
- `store.format` can now serialize byte arrays, so you can include them in histories and checker results.
- `control.util/await-tcp-port` can now take a host, if you'd like to wait on (e.g.) another node's TCP port.
- `control.util/stop-daemon` can now take a custom signal.
- `store/with-history!` now handles the history writer, as opposed to `generator.interpreter/run!`.
- `control.util/kill-bin!` can wait for the process it's killing.
- `lazyfs/mounted?`: a function to check if the filesystem is mounted.
- SSHJ's logging complaints about missing common keys are now suppressed.
- Fixed a `generator` docstring which mis-explained `:pending` ops.
- Improved tests for LazyFS.

[Full Changelog](https://github.com/jepsen-io/jepsen/compare/v0.3.11...v0.3.12)
