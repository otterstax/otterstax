# Instructions for OtterStax

The project map — what OtterStax is, `config.yaml`, the startup in `main.cpp`, the architecture, the
names, the build and Docker commands, the Known Constraints and the dependency versions — is the
root `CLAUDE.md`; each module's details are in its own `CLAUDE.md`. This file holds only the working
rules that are not written there.

## Before building

Size the jobs to RAM first (root `CLAUDE.md`, "Build resources"): `JOBS = min(nCPU,
floor(RAM_MB / 1536))`, and for Docker the VM's RAM (`docker info --format '{{.NCPU}} CPUs /
{{.MemTotal}} bytes'`), not the host's. `-j nproc` can OOM-kill the compiler
(`c++: internal compiler error: Killed`, BuildKit's `ResourceExhausted: cannot allocate memory`):
the build stops partway, so the test steps never run and the failure looks unrelated to the change.
Pass the jobs computed for the machine at hand:
`docker build --build-arg DEPS_IMAGE="$(./scripts/deps-image.sh release)" --build-arg BUILD_JOBS=<JOBS> -f Dockerfile.test -t otterstax-test .`,
`./docker-run-tests.sh -j <JOBS>` (without `-j` the script caps them by Docker's CPUs and RAM).
If `conanfile.py` changed, remove the build directory before `conan install`.

## Code conventions

- **Actors.** Talk to an actor only through `actor_zeta::send(address, &Actor::method, args...)` and
  `co_await` the future inside an actor coroutine; a frontend awaits through
  `frontend/common/asio_future_bridge.hpp` (Spark: `frontend/spark_connect_server/await_future.hpp`). A new
  handler: the coroutine method (returns `unique_future<T>`), its pointer in `dispatch_traits<...>`,
  its branch in `behavior()`, a Tracy zone (root `CLAUDE.md`).
- **Memory.** Allocate on the `std::pmr::memory_resource*` you are given (the runtime's); actors are
  `actor_zeta::spawn`ed and held by `std::unique_ptr<T, actor_zeta::pmr::deleter_t>`.
- **Ownership.** One owner per object; no new `std::shared_ptr` (Arrow's own handles stay at the
  Arrow call site, carried between actors by `tsl::arrow_stream_t`). A `query_session_t` is closed by
  dropping its `session_ptr`, never destroyed directly (`session/CLAUDE.md`, the close protocol).
- **Errors.** Nothing throws across a module boundary: `core::error_t` / `core::result_wrapper_t<T>`,
  `[[nodiscard]]`; a third-party throw is caught where it is made.
- **otterbrix first.** What otterbrix lacks is a request to otterbrix, not a workaround in
  OtterStax; a claim about otterbrix is checked in its sources, at the tag `conanfile.py`
  requires (`otterbrix` `1.0.0b2-rc-11`).
- **Namespaces.** `otterstax::{runtime, backends, federation, catalog, session, engine, kafka}`;
  `frontend::{mysql, postgres, spark}`, `flight::*`; the connectors `mysql::` / `pg::` / `ch::`,
  `conn::s3` / `conn::file`; `db::S3Manager`; `sql_gen`, `tsl` (translators); `config::`.

## Documentation

Run the documentation reference check after touching any `CLAUDE.md`, root `readme.md` or a
document under `docs/`: `python3 scripts/tools/doc_refs_check.py .` from the repository root (CI
runs it too). It must exit 0 (`0 unresolved`). Every path-like inline code span must name a tracked
file or directory, a path with a line suffix, or be a known exception. A span that is not a
repository path — a container or host path, a run output, another project's source, a Conan package
reference, an API or operator notation — is added to `EXCEPTIONS` in the script with a category and
a one-line reason, never left unresolved. Do not point at a document that does not exist; when a
document is removed, fix or drop its references in the same change.

## Tracy coverage for new functions

What must carry a zone, and where it goes (first statement; in a coroutine a block that closes
before the first `co_await`), is the root `CLAUDE.md`, "Profiling Instrumentation (Tracy)", and
`session/CLAUDE.md`, "Tracy zones in coroutines". Beyond them, for a new or changed function:

- **Name.** A sub-step of a handler takes the handler's name plus a suffix
  (`FlightServer::handle_do_put::execute`).
- **Result needed after the block.** Declare the variable outside and assign inside
  (`grpc::Status executed; { OTX_ZONE_N(...); executed = ...; }`); a `break` / `return` inside the
  block is fine, RAII closes the zone.
- **Skip.** Trivial setters and getters, a protobuf field read, a one-line lookup, a parse of a few
  bytes. A zone there is timeline noise and costs a timestamp per call; remove one a change adds.
- **Loops.** A zone per iteration only when each iteration is expensive (a conversion of a whole
  batch); otherwise one zone around the loop or the call that does the work.
- **Process-long functions.** No zone on a function that runs until shutdown (`main`): the zone
  stays open for the whole run and shows nothing.
- **Checking a change.** `git diff -U0 | grep '^+.*OTX_ZONE'` lists the zones a change adds; for
  each, no `co_await` inside its block and a real cost. The macros are no-ops without Tracy, so a
  normal build does not catch a misplaced zone: check by reading.

## Anti-patterns

1. `actor_zeta::spawn` outside the owner of the actor (`remote_backends_t` for the connection actors
   and agents, `main.cpp` / the test stack for the S3 / file / Kafka actors, `session_factory_t`
   for the sessions).
2. `std::make_unique` for an actor (use `actor_zeta::spawn` with the pmr deleter).
3. A blocking `get()` / `wait()` on an actor-zeta future.
4. A four-part table name: a table is `uid.ns.t` (a connection, or `local` for
   the clients' own tables); four parts are refused.
5. Weakening or hiding a test to make a run green (`tests/CLAUDE.md`, "Engine-defect tags").
