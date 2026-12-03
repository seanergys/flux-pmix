# Plan: launch processes and include them in a running namespace

Status: plan only. Nothing here is implemented, except where it says so.

How far to trust it: **[E]** is from an experiment, **[C]** is from reading code, and
**[R]** is from the RFC 51 draft or its discussion. Everything else is design.
Code versions: flux-core v0.92.0, OpenPMIx 5.0.11 if no other version is named, and the
DynRes branches of flux-core (`a95cf6234`) and flux-pmix (`f6a4802`).

## Where this fits

Changing a job while it runs has three steps. RFC 51 (flux-framework/rfc#552) and the
DynRes branches cover two of them. This plan is about the missing one.

| Step | What it does | State |
|---|---|---|
| `realloc` | asks the scheduler to add or remove resources of a job | RFC draft, prototype in DynRes |
| **`launch`** | **starts processes on the added resources and puts them in the namespace** | **this plan** ("Process spawning is not (yet) part of this draft" [R]) |
| `release` | gives resources back after their processes have exited | mentioned in the RFC draft, prototype in DynRes |

The steps stay separate, because not everybody needs all of them:

* PMIx itself separates them: `PMIx_Allocation_request()` gets resources, and
  `PMIx_Spawn()` starts processes on them, in a new namespace.
* A Flux instance that grows needs new brokers, not new tasks.
* A DPP set operation is all of them in one request. It is built on top.

Out of scope: when to grow or shrink, and who decides. RFC 51 leaves this to the scheduler.

## Decision: grow the Flux job itself

The resources are added to the R of the running job, as in RFC 51. Flux starts additional
shells for the new nodes, and their tasks join the namespace of the job.

The alternative was a second Flux job whose shells join the namespace of the first one. It
needs no change in flux-core, but the application would be several jobs, with linked time
limits, cancel and exit codes. It would also be a second way to add resources next to RFC 51.
I recommend it only as a fallback, if launching in flux-core takes too long.

## What exists

Request path in the DynRes branches [C]:

```
PMIx_Allocation_request -> alloc.c (flux-pmix) -> shell 0: dyn_alloc_request
  -> job-manager.dyn_alloc_request -> sched.dyn_alloc_request
                                      (parent instance first, if there is one)
```

* The FIFO scheduler adds the resources with `alloc_add()`, writes the **whole** new R to the
  KVS, and the response has the whole R. The RFC now says `R_delta_add`.
* Release: an event from the application -> shell 0 -> `job-exec.release`. When the shells of
  these ranks have exited, job-exec sends `release` with `final=false`, and the job manager
  frees this part of R. So partial release works in principle. Upstream still releases
  everything at the end.
* Shrinking in the scheduler is a dummy so far.

Nothing tells the running shells about the new R, and nothing starts processes on it.

On the PMIx side, process sets, queries and publish/lookup exist now (branches `pset`, `query`,
`publish-lookup`). A new set is defined on all shells before the requestor gets its answer.

## The launch step

### 1. Request

A new request from the shell to the job manager, next to `realloc`:

```
job-manager.launch
  id         job
  R          resources to use, a subset of the R of the job
  ntasks     number of tasks, or tasks per node
  command    default: the command of the job
  environment, cwd   default: those of the job
  taskmap    optional
```

The response comes when the new shells are ready, and has the assigned shell ranks and task
ranks. An error means that nothing was started, and that the R of the job is still the larger one.
The caller then decides whether to try again or to `release` the resources.

Keeping it apart from `realloc` also answers a problem of the prototype: after a
failed launch it is clear who owns the resources.

### 2. Changes in flux-core

| Part | Today [C] | Needed |
|---|---|---|
| `resource-update` event (RFC 21) | only a new `expiration` is accepted and applied, by the job manager, job-info, and job-list | allow a delta of R. This is the one place where everybody learns about the change, also after a restart of the instance |
| job-info `update-watch` | sends R with the updates applied | works for grown R once the event has it. **The shells already watch this**, and call the plugin hook `shell.resource-update` |
| job-exec | has R from the start request. One barrier for all shells | `bulk_exec_push_cmd()` can add commands while the job runs. Needs an R that can change, and a **separate barrier for each launch**: the next barrier of the old code would wait for all ranks |
| job-exec, failure rule | a shell that exits before the first barrier ends the job | the same, but only for the launch, not for the job |
| shell: new | computes tasks from jobspec and all of R | must get its tasks from the launch, not from the jobspec |
| shell: old | size, task map, and the table from shell rank to broker rank are made once | extend them in `shell.resource-update` |
| shell 0 | counts shells for output, `tasks-complete`, coprocess | extend the counts. If shell 0 does not know the new shells, it can exit too early and lose their output |
| jobdict | exchange tree over a list of shell ranks, each must be valid | works when the shell size is updated |

**Shell ranks must not move.** `rcalc` sorts the nodes in R by broker rank, and the position is the
shell rank [C]. If a job on brokers 2-3 gets broker 1, the old shells would change from 0,1 to 1,2, also in
tables that are in use. The order in which nodes were added must be stored, for example as a list of
`[first shell rank, broker ranks]` in the event, and used instead of sorting. The same holds after a release:
numbers of shells that are gone are not used again.

**Task ranks** continue after the highest one ever used, and are never reused. This is the rule in
DynRes. `taskmap` can describe this for growing. After shrinking there are gaps, and a rank can be larger
than the number of tasks.

### 3. Changes in flux-pmix

Read once and kept today [C]:

| File | What it keeps |
|---|---|
| `fence.c`, `group.c` | task map, shell of each rank. The context ID of groups advances by the shell count |
| `query.c`, `pset.c`, `jobctl.c` | job size, shell count |
| `main.c` | registers the namespace and all clients once |

Add a module `members.c` that answers "which shell has this rank", "which ranks are on this shell" and "which
ranks exist", and use it everywhere. It reads the task map again in `shell.resource-update`. The first
version changes no behavior and can go upstream by itself.

Order when processes are added. All steps are needed:

1. New shells start, get the whole R and task map, and **all process sets that exist**. Sets that were defined at
   run time are only in the memory of the shells today. Write them to the KVS namespace of the job, so that a late shell can read them.
2. New shells register the namespace with the complete data, and their clients.
3. Old shells update `members.c` and register the namespace again.
4. Shell 0 defines the new sets on all shells, old and new.
5. The new tasks start.
6. When they have connected, the requestor gets its answer.

### 4. What OpenPMIx does when a namespace grows

Test [E]: one server with two clients registers the same namespace again with four ranks, and starts two more clients.
All on one node. Program: `rereg.c`.

| Version | Data store | Fence, data between old and new ranks | Data about new ranks | Job size, local peers |
|---|---|---|---|---|
| 4.2.9 | default | **hangs** | - | - |
| 4.2.9 | `hash` | works | **not found** | size after a refresh, peers stay old |
| 5.0.11, 6.1.0, 7.0.0rc2 | default | works | found | **stay old, also for new clients** |
| 5.0.11, 6.1.0 | `hash` | works | found | new after `PMIX_GET_REFRESH_CACHE` |
| 7.0.0rc2 | `hash` | works | found | new clients: at once. Old clients: after a refresh |

Consequences:

* **New nodes are the easy case.** Their shells have a new PMIx server, which registers the namespace only once, with the
  complete data.
* Adding tasks on a node that the job already uses goes through the old server. It needs `-o pmix.store=hash`, or a fix in
  OpenPMIx. The DynRes fork has one. So: support whole nodes first. The release in job-exec also works by broker rank,
  and the RFC discussion asks whether less than a node is in scope [R].
* Old processes do not see the new size by themselves. With DPP they do not need it, as they get the members from the sets.
* Require OpenPMIx 5.0 for this.

### 5. Communication between old and new processes

* **Direct modex.** They never fence together before they communicate, so `PMIx_Get()` must fetch the data from the server of the
  other rank: `direct_modex` callback -> `members.c` -> RPC to that shell -> `PMIx_server_dmodex_request()`. Useful without growing too.
  There is an open pull request for it in flux-pmix (number 175). Build on that.
* **Fences over the namespace** (wildcard rank) must mean the same on all shells. Put the version of the membership into
  the exchange tag. New processes must not fence over the namespace when they start, since the old ones do not take part.
* **An unmodified Open MPI does that fence, so it would hang.** The DynRes Open MPI fences over its launch set. For unmodified
  MPI libraries, use `PMIx_Spawn()` with a new namespace.
* **Context IDs of groups** advance by the number of shells today. With a changing number they could repeat. Let shell 0 give
  each shell its own range.

### 6. Shrinking

Shrinking needs no launch, but the same bookkeeping:

1. `realloc` answers with the resources to remove. New sets are defined without their ranks.
2. The processes exit by themselves. This must not count as a failure: `-o exit-timeout=none`.
3. The application reports that it is done -> `release` -> job-exec waits for the shells -> `free`.
4. The remaining shells update `members.c`. A fence or group with a rank that is gone must fail, not hang.

Shell 0 cannot be released, as it has the output and decides about sets. The scheduler must not choose its node.

### 7. DPP on top

`PMIx_Allocation_request()` with `PMIX_ALLOC_SETOP` (DynRes OpenPMIx only, so behind `#ifdef PMIX_ALLOC_SETOP`) becomes:

| Operation | Steps |
|---|---|
| ADD, GROW | `realloc` with `spec_add`, `launch`, define the output sets, answer |
| SHRINK | `realloc` with `spec_sub`, define the output sets, answer, later `release` |
| REPLACE | one `realloc` with both, `launch`, define the output sets, answer, later `release` |
| UNION, DIFFERENCE, ... | only define a set |

How the parts of DPP and of RFC 51 map:

| DPP | RFC 51 |
|---|---|
| input set | the optional `R` of the request: the resources the request is about. flux-pmix computes it from the members |
| COL (what the application accepts, and performance data) | "optimization information", not specified yet. Needs a place in the request |
| request stays open until the scheduler decides | the same. No timeout |
| cancel or update of a request | `sched.realloc_cancel`. There is no update: cancel and send a new one |
| `PMIX_PSETOP_FINALIZED` | `release` for removed resources. For added ones, nothing in the RFC. The scheduler may want to know when growing is done |
| refused | DENY -> `PMIX_ERR_ALLOC_CANCELED`, which the DynRes Open MPI turns into "no change" |

The set operation is also the reason to store a source operation with each set. The record in `pset.c` has a place for that.

### 8. PMIx_Spawn

Upstream PMIx starts processes in a **new** namespace, for example for `MPI_Comm_spawn()`. The same `launch` request can do it, with a
new namespace name and ranks from 0. Then `members.c` has to hold several namespaces. Use `pmix_proc_t` in it from the start.
`PMIx_Connect()` comes with it.

## Phases

| Phase | Result | Where |
|---|---|---|
| 0 | process sets, queries, publish/lookup | done, own branches |
| 1 | bring `alloc.c` to current flux-pmix, with `R_delta_add` and the RFC names | flux-pmix |
| 2 | `members.c`, no change in behavior | flux-pmix |
| 3 | direct modex, based on pull request 175 | flux-pmix |
| 4 | R delta in `resource-update`, stable shell ranks, shells that follow the change | flux-core, RFC 21 |
| 5 | `launch`: additional shells in job-exec, with their own barrier | flux-core, RFC 32 |
| 6 | new processes in the namespace on new nodes. Test with a PMIx program | flux-pmix |
| 7 | set operations with the DynRes OpenPMIx and Open MPI | flux-pmix |
| 8 | `PMIx_Spawn()`, then growing on the same node | both |

1 to 3 do not depend on flux-core changes. A prototype of 4 and 5 can start the shells **by hand** to show that 6 works, before the
protocol is settled.

## Open questions

1. Is `launch` a request of its own, as proposed here, or a part of the `realloc` response (start the tasks of `spec_add` at once)? The
   `spec_add` in the RFC already has a `tasks` section, which could mean the second. Best asked in the RFC discussion.
2. Which RFC describes `launch`? The shell and job-exec side fits RFC 32 better than RFC 51.
3. Is less than a whole node in scope? It decides whether the OpenPMIx data store problem matters.
4. Where does the COL go in the request?
5. When may a process set be deleted? DynRes never deletes one.

## Repeat the experiment

Build `rereg.c` against the OpenPMIx to test, and run it without arguments. Set `PMIX_MCA_gds=hash` for the `hash` rows.
