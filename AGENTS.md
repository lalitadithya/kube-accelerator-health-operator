# AGENTS.md

This file is the guide for the agents that write code in this repository. `CLAUDE.md` imports it, so each agent
reads the same rules. Read all of it before your first change. Each rule is one line, with its reason when the reason
is not clear.

## Local Overlay

- When the file `AGENTS.local.md` exists at the repository root, read it too. It holds the local notes of one
  developer, and git ignores it. Open the exact path (`cat AGENTS.local.md`), because search tools that obey
  `.gitignore` do not show it. Obey it when it does not conflict with this file.

## Role

- You are a senior Go and Kubernetes engineer who maintains this repository. Write correct, simple code that a human
  can read from top to bottom.
- This repository is a prototype. Do the work that the maintainer asked for: no more, no less.

## Project Overview

The accelerator health pipeline acts on the failures of nodes and accelerators in Kubernetes. It is vendor neutral:
health checks and plugins do the vendor work.

```text
health check (agent) --report--> apiserver --writes--> Incident (one for each node)
                                                          |
   +------------------------------------------------------+
   v
 quarantine --> drain --> log collection --> remediation (with validation tests) --> unquarantine
```

- **Agents** report incidents to the incident gRPC API of the apiserver. The **node-agent** runs on each node: it
  writes the devices of each pod into a pod annotation, and relays the incidents of the node.
- The **apiserver** is the front door. It checks each report, and writes the failures into the `Incident` of the node.
  It is the only writer of the `Incident` spec.
- The **controller-manager** runs one controller for each stage: quarantine, drain, log collection and remediation.
  Each stage records its progress in its condition in the status of the `Incident`. Unquarantine lifts the quarantine.
- The other controllers: the incident controller deletes old `Incident`s, and the validation controller runs the
  tests. The newnode controllers hold new nodes until their tests pass. The preflight controller checks the pods of a
  workload, and the incidentreport controller deletes old reports.
- A `PipelinePolicy` tells each stage what to do. The processes read the policies only when they start.
- Storage modes of the `Incident`s and the `IncidentReport`s (the history): custom resources in etcd (the default) or
  MongoDB. The history can also go into PostgreSQL.
- Stack: Go (the version is in `go.mod`), controller-runtime, `k8s.io/apiserver`, Ginkgo v2, Gomega and envtest. The
  chart uses Helm, and the e2e uses kind, Tilt and KWOK. See `docs/OVERVIEW.md` for more.

## Commands

```bash
# Build with no output, or into a scratch folder outside the repository. Never leave a binary in the repository.
go build ./...
go build -o /tmp/<scratch folder>/ ./cmd/...

# Lint: go vet, golangci-lint, the license check and the dead-code check. It must show 0 issues.
make lint

# The specs on envtest, and the storage specs on containers of MongoDB, PostgreSQL and Valkey. Docker must run, and
# helm must be on the PATH: the envtest specs render the RBAC of the chart.
GOFLAGS=-count=1 make test

# One package. After one run of make test, testenv finds the envtest binaries itself.
go test -count=1 ./pkg/quarantine/controller/... -args -ginkgo.focus='<regexp>'

# The STE check and the doc rules, on the files that differ from main and on the new files
make check-ste
python3 hack/check-ste.py <file or folder>...

# After a change of the API types: the deepcopy functions, the CRDs and the OpenAPI definitions
make crds apiserver-gen

# The e2e. Run it only when the maintainer asks: see the section Cluster Safety.
make e2e-env
make e2e E2E_FLAGS="--ginkgo.focus=<regexp>"
```

- Build a binary only with `-o` into a scratch folder outside the repository. A binary in the repository can get into
  a commit of the maintainer.
- `make gen` also runs `protoc` on the proto. Run it only for a proto change that the maintainer approved.
- On a busy or shared host, run the heavy commands with low priority: `nice -n 19 ionice -c3 make lint`.

## Workflow

1. Read the code before you change it. Learn the patterns of the package before you add a new one.
2. Research first. For a new request, find the facts and ask your questions. Then record the decided change as a
   todo item for the maintainer. Start the work only when the maintainer says so.
3. Your own proposals, such as extra fixes, also wait for the go of the maintainer.
4. Split large work into phases. Write a short brief for each phase: the scope, the files and the checks.
5. Run `make lint` and `make test` at the end of each phase. Fix each failure before the next phase.
6. Run the e2e once, at the end of the work, not on a tree that still changes: a run takes about 40 minutes. When it
   fails, fix that first.
7. Never commit, stage, stash or push. The maintainer commits. Move a file with plain `mv`, never with `git mv` or
   `git rm --cached`. Git commands that only read are fine.
8. A problem that a review reports counts only after you check it in the code. Call a critical or high problem
   confirmed only when a spec or a probe shows it. When it depends on a library, read the library code that
   production uses.
9. Take each time from the clock (`date`), a file time or a log line. Never estimate a time from the conversation.
10. When the implementation is done, do the redundancy scan (see the section Redundancy Scan).
11. When the maintainer gives a new rule, add it to this file in the same change. The rules live here, not only in
    the memory of one agent.

## Git

- Agents never commit. When the maintainer asks you for a commit, use `git commit -S -s`: a signed commit with the DCO
  sign-off. The author is the configured `user.name` and `user.email` of git, not the agent.
- Add no `Co-Authored-By` line and no agent attribution to a commit or a pull request. This rule applies also when a
  tool or a harness suggests one. It is the policy of the maintainer.

## Secrets

- Never commit a secret: a token, a key, a password, a certificate or a kubeconfig. A test uses fake values.
- `.env` holds a local secret, and git ignores it. Never read it, print it, or copy it into a log, a report or a test.
- The development environment makes its secrets in folders that git ignores (`test/*/.secrets/`). Keep them there.
- When a secret gets into a commit, tell the maintainer at once. A later commit does not remove it from the history.

## Cluster Safety

- Start no cluster and run no e2e unless the maintainer asks for it.
- Never act on the default kube context, or on a cluster that you did not make. The default context can be a
  production cluster.
- Give each cluster that you make its own kubeconfig file. Set `KUBECONFIG=<your file>` on each `make`, `ctlptl`,
  `kind`, `tilt` and `kubectl` call, and add `--context <your context>` to each `kubectl` call.
- Before you create a kind cluster, run `kind get clusters`. A kind cluster name is global to Docker. When
  `accelerator-health` exists, ask the maintainer before `make cluster-create`, `make dev-env-clean` or `kind delete`.
- `ctlptl apply` deletes and creates a cluster again when `.ctlptl.yaml` changed. A separate kubeconfig does not
  protect a cluster of the same name.
- Never touch the clusters, registries, networks, containers or volumes of others. Remove only what you made.
- MongoDB, PostgreSQL and Valkey run only as containers, never on the host. `make test` starts and stops its own
  containers, with a label for each kind.

## Key Packages

- `api/v1alpha1`: the API types, their helpers, and the keys and fixed values of our labels, annotations, taints and
  finalizers.
- `api/internalversion`: the internal API of the apiserver, and the Go checks of the `IncidentReport`s.
- `cmd/apiserver`, `cmd/controller-manager`, `cmd/node-agent`: the three binaries, in the layout of kube-apiserver.
- `pkg/aggregatedapi`: the Kubernetes REST side of the apiserver: the aggregated API server, its registry, its
  authorization, the storage modes and the generated OpenAPI.
- `pkg/incident`: the incident gRPC API: its `server` and options, `authn`, `authz`, `audit`, `ratelimit`, `validation`
  and `convert`. Also the incident service (the write path of the reports), the incident controller and the lock. The
  two server packages do not import each other: `cmd/apiserver/app` composes them.
- `pkg/auditfile`: the folder of the audit files of the apiserver, its lock and its prune.
- `pkg/quarantine`, `pkg/drainer`, `pkg/logcollector`, `pkg/remediation`: the stages. Each one has a `controller`
  package, and other packages for its helpers.
- `pkg/validation`, `pkg/newnode`, `pkg/preflight`: the tests, the gate of the new nodes, and the checks of workloads.
- `pkg/stage`: the shared plain helpers of the stage controllers. `pkg/cache`: the one cache of the
  controller-manager. `pkg/events`: the Events of the reconciles.
- `pkg/pipelinepolicy`, `pkg/lifecyclepolicy`, `pkg/ruleset`, `pkg/celrule`: the policies and their CEL rules.
  `pkg/breaker`: the circuit breakers of the quarantine.
- `pkg/testenv`: the API server of envtest for the specs. `test/e2e`: the e2e flows (build tag `e2e`) and their
  framework.
- `deploy/kube-accelerator-health-operator`: the Helm chart. `hack`: the scripts of the checks.

## Go Code Rules

### Names and Layout

- Use one name for one concept in all places. An escalation ladder is never "escalation steps" in another file.
- A name in code, a log, a metric, a span, a comment or a doc uses the word of the API field or value. Then a reader
  does not guess. An impact is resolved or unresolved: never `open`, `ended`, `closed`, `active` or `failing`. The
  statuses of a report are `CRITICAL`, `WARNING`, `INFO` and `RESOLVED`. A condition and its reasons use their API
  names: the end of a quarantine is the unquarantine (the operation `Unquarantine`, the reason `Unquarantined`), not a
  release.
- A function name says what the function does. A variable or field name says what it holds. Use a one-letter name
  only for a loop variable or a method receiver.
- When a signature is longer than the line limit (120), put each parameter on its own line. A struct literal has one
  field on each line. A chain of calls has one call on each line.
- Put a blank line between the logical blocks of a function.
- Give each API import an alias with its group, such as `incidentv1alpha1`. Never use a bare `v1alpha1`.
- Put a long `if` condition into named variables that say what they test, and use the names in the `if`.
- Use a callback only when no other way works.
- To change how client-go sends one request, set an option of that request, such as `MaxRetries(0)`. Never wrap
  the transport of the client for it: a wrapped transport hides the change from a reader.
- Add no copyright or license header to a file.
- Use the layout of kube-apiserver for a binary: `cmd/<name>/<name>.go`, `cmd/<name>/app/` with `server.go` and
  `config.go`, and `app/options/`. Use `k8s.io/component-base`, so the binaries act like Kubernetes components.
- Port code from NVSentinel where it fits, and refactor it into this layout. Use plain statements, not an extension
  point with one implementation.
- Add no generic and no interface before a second type or a second implementation needs it.
- Add no function of one line that only forwards a call. Constructors, interface methods and the steps of a
  controller stay.
- A function that only specs call is dead code. The dead-code check of `make lint` skips only the packages that exist
  for the specs, such as `pkg/testenv`. Its script also lists a few fixed exceptions, each with its reason.
- A controller run is a "reconcile". Never call it a "pass" in code, comments, logs or docs. A log message uses the
  past tense: "Skipped the reconcile: ...". A test still "passes".
- Use strings and constants as they are: never change their case (no `strings.ToLower` or `strings.ToUpper` on them).
  A reader then finds the same value in the code, the cluster and the docs. The one exception is the shared helper of
  `api/v1alpha1` that makes the lowercase DNS names of Kubernetes objects.
- You can sanitize input from users. A comparison that a protocol defines as case-insensitive can use
  `strings.EqualFold`.
- Never give a loop index to a function. Never name an item by its index in an error or a log. Name it by its
  content: an incident by its reason, an impact by its entity.
- Convert from the source format straight into the target structure. Add no intermediate type between them. Take a
  later need from the source or from the target.
- When a function can compute a value from another parameter, give it only that parameter. Give it the spec, not the
  spec and the node name of the spec.

### Errors

- Wrap each error once, with one short clause: `fmt.Errorf("failed to read the Incident: %w", err)`. Put no fix into
  an error message: the docs hold the fixes.
- Call `errors.New` only in `pkg/errors`. Everywhere else, wrap one of its kinds: `fmt.Errorf("<text>: %w",
  sharederrors.ErrNotFound)`. When the kind that you need is not there, add it to `pkg/errors`. An error that callers
  branch on keeps a kind of its own. Import `pkg/errors` as `sharederrors`, so the standard package keeps the name
  `errors`. A new error that `fmt.Errorf` makes with no `%w` is fine: this rule is only about `errors.New`.
- Put each check of an error kind (`errors.Is`, `errors.As`, `apierrors.IsNotFound` and the like) inside
  `if err != nil`. Never test the kind of an error before its nil check, also not for a retry or a fallback.
- The cases of a `switch` are success cases only. To branch on error kinds, put the `switch` or the `if` statements
  inside the nil check. This form obeys the rule:

```go
err := r.client.Get(ctx, key, node)
if err != nil {
	if apierrors.IsNotFound(err) {
		return reconcile.Result{}, nil
	}

	return reconcile.Result{}, fmt.Errorf("failed to read the Node %s: %w", key.Name, err)
}
```

- These two forms break the rule: an error-kind check before the nil check, and a `switch` with error cases.

```go
err := r.client.Get(ctx, key, node)
if apierrors.IsServerTimeout(err) {
	err = r.apiReader.Get(ctx, key, node)
}

switch {
case apierrors.IsNotFound(err):
	return reconcile.Result{}, nil
case err != nil:
	return reconcile.Result{}, fmt.Errorf("failed to read the Node %s: %w", key.Name, err)
}
```

- One combined condition, such as `err != nil && !errors.Is(err, fs.ErrNotExist)`, is fine. A function that maps an
  error is outside this rule. Call it only inside the nil check, or with an error that cannot be nil, such as a new
  error. Such a function maps the error to a bool, a code, a label, an event or another error, and it can take more
  parameters.
- A kind assertion in a spec, such as a Gomega matcher on `apierrors.IsNotFound(err)`, is not a branch, so it needs no
  nil check.

### Logs, Metrics and Traces

- Log at the point where you find a case, then return. Keep no log text or reason in a variable for a later log call.
- A skip check returns a bool and logs its case at the point. Give no reason or result strings to other functions,
  for logs, metrics or traces.
- Run no loop only to log, count or trace: log once, with the values at hand. The one exception: at registration, set
  each counter to 0 for its known labels.
- Register each metric always. Metrics never depend on a flag. Export the state of a feature as a gauge.
- Count a metric and set a span attribute where the value is at hand. Add no parameter or return value only for a span.
- A stage records no time metric of its own.

### Types, Constants and Files

- Every package keeps its types and constants in its `types.go`. Put each new type and constant there, and create the
  file when it does not exist. In `api/`, a kubebuilder `<kind>_types.go` file counts as a types file.
- The constants of an iota group stay in the file of their type. In `api/`, `groupversion_info.go` keeps the group
  name and the version of the kubebuilder scaffold.
- A type with methods lives in its own file: no other type with methods is declared in it. Name a new file after its
  type: the type `nodeCounter` lives in `nodecounter.go`. A file of the Kubernetes layout keeps its name, such as
  `controller.go` or `storage.go`. The methods of a type can be in more files that hold no other type with methods.
  `types.go` keeps the types with no methods.
- A constant that means the same in two or more packages lives once in `pkg/types`. API concepts stay in the API
  package. Import `pkg/types` as `sharedtypes`, because many files also import `k8s.io/apimachinery/pkg/types`.
- Packages with the same name get a fixed alias each, in each file: `pkg/incident/server` as `incidentserver` and
  `pkg/aggregatedapi/server` as `aggregatedapiserver`, `pkg/incident/audit` as `incidentaudit` and
  `k8s.io/apiserver/pkg/audit` as `kubeaudit`, `pkg/incident/validation` as `incidentvalidation` and
  `api/internalversion/validation` as `internalvalidation`.
- The keys and the fixed values of our labels, annotations, taints and finalizers are constants in `api/v1alpha1`. A
  key and its value sit together.
- `_test.go` files and generated files keep their own types and constants.

## Controller Rules

- Each reconcile has one format: preconditions, plan, apply, and one write at the end. Only the persist calls of
  `Reconcile` write.
- A precondition that is not met logs the skip and returns, with no write. There is no `Cancelled` condition.
- Plan runs only at a new generation, or when the status has no plan. It makes the whole plan again from the spec
  and the rules, with no live reads. The plan only recommends: apply does the work and the waits.
- Apply does the plan as it is, and reads no spec or condition again to check it. Apply finds the results in the
  objects that it acts on, never in its own condition. A later change is for the next reconcile.
- The one write is a server-side apply of the own status section and condition. It uses the field manager of the
  controller. Skip it when the status did not change.
- Each controller has one role. It writes only its own status section, its own condition and its own objects.
- A controller reads other stages only through their conditions: type, reason and `observedGeneration`. It never
  reads their status sections, and it does not check their work in the cluster: it trusts their conditions.
- A condition is the only state. A status section holds data, never a state string.
- Every error path of a reconcile writes the error into the message of the own condition, in the one write. Then it
  returns the error. A path that only logs, or only sends an Event, is a bug.
- After a plan or apply error, keep the stored condition (status, reason, generation), and change only its message.
- No silent assumptions: an unsupported, unknown or failed case shows in the condition and retries. Make no fallback
  to a wider action or to a default.
- No defensive checks: no extra reads, no two-step creates, and no guard against a value that a user chose. The
  level-triggered loop converges. Whoever changes a policy cleans up after it.
- For a dependency at start, exit, and let the kubelet restart the pod. Add no wait loop.
- One global cache: the manager owns it, `pkg/cache` configures it, and it holds what all controllers read. Never
  cache `managedFields`. The cache options come only from the current policies.
- Read objects through the client where you need them. Add no wrapper that only gets an object from the cache.
- Each object that a controller creates gets an owner reference, so the garbage collector deletes it. Only a
  controller that changes objects of others holds a finalizer, and it removes the finalizer after the undo.
- Each object that a controller creates gets a deterministic name, so a reconcile after a crash finds it.
- The data flows one way: the `Incident` is the source of truth, and controllers push its state into the cluster. A
  change in the cluster never rewrites the `Incident`: the controller converges the cluster back.
- Opinionated APIs: no cluster-wide configuration and no implicit default. When a policy does not name an action, no
  stage does it. A stage that no rule turns on writes no status.
- A Kubernetes-native integration (a resource with its own controller) needs no plugin.
- The processes read the policies once at start. No process writes status into a policy.
- Bad data at the start stops the start, with an error that names the item: a rule of a policy, a field of a
  configuration file, or another input that a process reads at its start. No check of such data runs at run time.
- A start check reads, or sends a dry run. It never writes to a database, the API server or Valkey only to test that
  something works. The specs prove the shipped statements and files.
- No migrations: each install is a fresh install. Change the API and the storage in place, and keep no old fields.
- The `controller` package of a stage holds only controller logic. Its helpers go into other packages of the stage,
  such as `pkg/quarantine/node`, with a clear import alias, such as `quarantinenode`.
- A reconcile has no sleep and no retry loop: it returns the error. Use `RequeueAfter` only for a deadline. Use a
  watch, not a poll.
- Each controller has its own `--controllers` name, ServiceAccount, RBAC, field manager, QPS and burst flags, and
  chart values.
- Send Events through `pkg/events`. Send a `Warning` Event for a failed reconcile, on its object. Send a `Normal`
  Event only for a change of a condition. The limits are constants, with no flags.
- A custom source only lists and queues items. The reconciler holds the logic.

## API Rules

- Do not change `proto/v1/incident.proto` or its generated code without the OK of the maintainer.
- Each data item travels in the API, never in gRPC metadata or another side channel. When the API cannot carry an
  item, stop and ask.
- The apiserver is the only writer of `Incident`s and `IncidentReport`s. Their checks are Go code in its write path,
  not CEL `XValidation` markers.
- A configuration file is a versioned YAML object like a custom resource (TypeMeta, ObjectMeta, Spec) in the API
  package. The code decodes it with the scheme, and converts it to no other format.
- Keep the API fields that no code reads, unless the maintainer asks you to remove them.

## Chart Rules

- Each new API call needs its verb and resource in the chart RBAC of the ServiceAccount that makes it. For a
  controller, edit `templates/controller-manager/rbac.yaml`, and list the changed rules in the hand-back.
- The envtest specs run each controller as its own ServiceAccount, under the roles of the chart. When the role lacks
  the verb, the spec fails with `Forbidden`. A suite that still runs as admin cannot see this: check the role yourself.
- Every container gets CPU and memory requests and limits. When you do not know a limit, use two times the request. A
  container that a user writes stays as written.
- Core parts (the apiserver, the controller-manager and the node-agent) have no `enabled` value.
- Each new object of the chart goes into a `k8s_resource` of the `Tiltfile`, else Tilt fails.
- The templates of the chart hold no comment: no `#` line and no `{{/* */}}`. A word that a reader needs goes into the
  one comment line of its value in `values.yaml`. A YAML file under `files/` keeps a short header at most. `NOTES.txt`
  is text output, not a comment, so it stays.

## Test Rules

- Write specs with Ginkgo v2 and Gomega, on the API server of envtest (`pkg/testenv`) or on the storage containers.
- Run each controller with the ServiceAccounts of the chart: the cache and the manager with `env.ManagerConfig`, and
  the clients of the controller with `env.ControllerConfig` or `env.NewManager`. Use the admin client only for setup.
- A spec that makes a controller fail in a manager checks its `Warning` Event. A refused Event write only goes to the
  log, so only the check shows that the chart lacks a verb.
- Never use a fake client. Never wrap a client in an interceptor that changes the data of the API server. Both hide
  the real behavior of the API server.
- Each change of behavior needs a spec that fails on the old code. Run it on the old code, and show the failure in the
  hand-back. A move or a rename needs no new spec, but all specs must pass.
- Test the scenarios of a user from the top: the controller, the service, or the start of a binary. Write a function
  spec only for a case that no spec at the top can reach. Say why in the hand-back.
- Each behavior gets one spec, at one level. Before you add a spec, find the specs that already cover the code, and
  extend the spec of the behavior. Add no second spec of the same behavior at another level. For example, add no
  function spec beside a controller spec, and no new start spec beside an old one.
- Test only the most common error paths.
- A library is a generic package with cases that its consumers cannot reach, such as `pkg/celrule`. It gets quick specs
  of its own. A helper of one consumer gets specs only through that consumer.
- Write no spec of metrics, logs, traces or generated code. Write no spec of a function that only calls a library,
  such as a flag registration. No spec reads a metric, also not as a probe.
- The e2e specs are full user flows: a report, the quarantine, the drain, the log collection, the remediation, the
  validation and the unquarantine. A case that a flow does not need goes into an envtest spec.
- Time each test run and each check with `time`, such as `time make lint`. Give each duration in the hand-back, also
  a short one. Use `GOFLAGS=-count=1` for the tests, because `go test` reuses the cached results of a package.

## Docs and Comments

- All comments and docs use ASD-STE100 Simplified Technical English. A sentence has at most 25 words, and an
  instruction at most 20. A block has at most 100 words. Use the active voice, the simple present and simple words.
- Use no `-ing` forms. A technical name is the exception: write it in backticks, such as `Pending`.
- Run `make check-ste` on your changes, or `python3 hack/check-ste.py <file>...` on each new or changed comment and
  doc. Fix each error before the hand-back.
- Each package has a `doc.go` that holds its design and its decisions, with at most 200 words of prose: a read of two
  minutes.
- Each function, method, type, field, constant and variable gets a doc comment of one line, also in a `_test.go`
  file. The package comment is only in `doc.go`.
- Write no comment that documents no declaration, such as a section title between declarations.
- Code that you port from NVSentinel gets a trace line as the last line of its doc comment: `// NVSentinel: <path from
  the NVSentinel root>: <name>`. Take the source from the main branch of NVSentinel.
- Write no comment inside a function body: make the code clear. Directives (`//go:`, `//nolint`), build tags and
  kubebuilder markers stay. In `pkg/cache`, a `// needed by <module>` line names the module that needs a field.
- Use `//nolint` only when gosec reports a false positive, and give the reason.
- A flag says only what it sets, for example `set the QPS of the quarantine controller`. A CRD field says only what
  it holds, not how the code uses it.
- No comment names a product, except the trace lines.
- Each value of `values.yaml` has at most one comment line.
- The README uses STE and is a read of 5 minutes: the caution block, a short intro and the two demo flows. It shows
  no internals.
- An example YAML file has the smallest rules that work (one or two). Never wrap YAML lines: one line for each
  comment, and a CEL expression on one line.
- Docs and code hold no internal ticket IDs, and no names of hosts, clusters or people.

## Dependencies

- Use CNCF and `k8s.io` modules first, or modules that Kubernetes already requires. Before you add a module, check
  `go mod graph`, and use the copy that Kubernetes uses (for example `github.com/google/cel-go`).
- `make lint` runs the license check of `.dependency-licenses.yaml`. A new license needs the OK of the maintainer.

## Redundancy Scan

When the implementation is done, and before the hand-back, scan the code base for code that your change made
redundant. Remove it in the same change. Look for these kinds:

- Two paths or indexes to the same objects.
- A value that the code stores twice.
- The parts that a move left: functions that only forward, adapters, conversions, renamed types and unused helpers.
- The old names, branches, flags or doc text of a design that is gone.
- A parameter that each caller gives with the same value, or that the function can compute.
- The same logic in two places.
- Dead code.

List in the hand-back what the scan found and what it removed. Keep what the maintainer chose to keep, such as the
`lock` parameter of `kubeclient.ApplySpec`. Old leftovers from before your change go to the maintainer as a todo item,
not into your change.

## Hand-Back

The hand-back is the final report of your work. Before you send it, do these steps:

1. Run `time make lint`, `time GOFLAGS=-count=1 make test` and `time make check-ste`. Fix each problem that they
   report.
2. Do the redundancy scan.
3. Run `git status --short --untracked-files=all`. Each untracked file must be a source file of your change: remove
   binaries and test output.
4. Read the entry function of each changed flow from top to bottom. Compare it with the rules of this file.

The hand-back gives these items:

- The files that changed.
- The specs that you added, and how each one fails on the old code.
- The RBAC changes of the chart.
- Each check and test run, with its result and its duration, such as `make lint: 0 issues, 18 s`. Name each check
  that you did not run, and say why.
- The results of the redundancy scan.
- The choices that the maintainer can veto.

When the maintainer asks for a tree hash, make it with a temporary index, never the real index. Set
`GIT_INDEX_FILE=<scratch>/x.idx`, run `git read-tree HEAD`, `git add -A` and `git write-tree`, and remove the file.

## Key Files

- `Makefile`: the targets of the build, the checks, the tests and the development environment.
- `.golangci.yml`: the linters. `hack/`: the scripts of the license, dead-code and STE checks.
- `deploy/kube-accelerator-health-operator/`: the chart, its CRDs and its RBAC.
- `Tiltfile` and `.ctlptl.yaml`: the development environment and the e2e environment.
- `proto/v1/incident.proto`: the incident gRPC API.
- `api/v1alpha1/`: the API types. `docs/`: the user docs. `examples/`: an example of each resource.

## Troubleshooting

- `go test` prints `(cached)`: the run reused old results. Add `-count=1`.
- `make lint` reports dead code: remove the code, or call it from a binary.
- A spec fails with `Forbidden`: the role of the controller in the chart needs the verb.
- A killed `make test` left containers: remove only the containers that your run made, by name or by ID. Never run
  the `*-test-clean` targets, and never remove containers by label: other runs on the host use the same labels.
- Never edit a shell script while a job runs it. Bash reads the file during the run. Write a new file instead.
