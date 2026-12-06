<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/brand/changeport-logo-dark.svg">
    <img alt="ChangePort" src="docs/brand/changeport-logo.svg" height="40">
  </picture>
</h1>

The place where CDC is done correctly

Changeport starts as a managed Kafka service on AWS with a dedicated cluster
per customer; see [docs/PROJECT_PLAN.md](docs/PROJECT_PLAN.md).

## Architecture

```text
                                Customer team
                              (browser, HTTPS)
                                      |
                                      v
+-- Control plane: Go services ---------------------------------------------+
|                                                                           |
|  +-------------------+    +---------v---------+    +-------------------+  |
|  | Provisioning      |    | API and React UI  |<---| Metrics, alerting |  |
|  | cmd/provisioner   |    | topology, lag,    |    | VictoriaMetrics,  |  |
|  |                   |    | diagnoses, usage  |    | Alertmanager      |  |
|  +-------------------+    +-------------------+    +-------------------+  |
|                               login: Clerk                                |
+------------|-------------------------------------------------^------------+
             | Kubernetes API:                                 |
             | namespace, node pool,        broker and client  |
             v Kafka (one template)     metrics, tenant label  |
+-- Data plane: one EKS cluster per environment, 3 AZs --------|------------+
|                                                                           |
|  strimzi namespace: Strimzi cluster operator, watching all namespaces     |
|                                                                           |
|  +-- customer-acme --------------+     +-- customer-globex ------------+  |
|  | Kafka 4.3, KRaft, RF 3        |     | Kafka 4.3, KRaft, RF 3        |  |
|  | brokers across 3 AZs          |     | brokers across 3 AZs          |  |
|  | dedicated nodes (Auto Mode)   |     | dedicated nodes (Auto Mode)   |  |
|  +-------------------------------+     +-------------------------------+  |
|                  ^                                     |                  |
+------------------|-------------------------------------|------------------+
                   |                                     v
        Customer applications                    S3 tiered storage
      over TLS to their own cluster             (history for replay)
```

Every customer's Kafka cluster runs in its own namespace on dedicated nodes,
inside one EKS cluster per environment. Customer applications connect
straight to their own cluster; the control plane is never in the data path.
Terraform builds the base infrastructure (VPC, EKS, S3, IAM), and the
provisioning service creates everything per customer through the Kubernetes
API from one template.

Built so far: the provisioning service stub, the platform components and
customer clusters with public TLS listeners and SCRAM users, running locally
on kind (see [Local development](#local-development)), and the Terraform
layout for EKS, not applied yet. The rest is planned; shared clusters behind
a topic-rewriting proxy follow in Phase 6, then Kafka Connect and CDC.

More on the data plane:

- [docs/architecture/data-plane.md](docs/architecture/data-plane.md): how the customers' clusters run, as built.
- [site/content/docs](site/content/docs/index.md): the customer docs, which the site publishes under `/docs/`: connecting, with examples in Java, Python, Go and Node.js, topics, consumer groups, delivery guarantees, Postgres sources, alerts, and a troubleshooting page per diagnosis.
- [docs/alerts.md](docs/alerts.md): the alerts about customers' applications, and how they work.
- [docs/timeline.md](docs/timeline.md): the change timeline over the console's graphs, and how changes are recorded.
- [docs/diagnosis.md](docs/diagnosis.md): the common Kafka problems the console diagnoses, and how.
- [docs/runbook.md](docs/runbook.md): the operators' procedures, from provisioning to upgrades.
- [docs/site.md](docs/site.md): the landing site and the customer docs on it, its tests and its Lighthouse check.

## Roadmap

Each phase is a GitHub milestone; see the plan for the scope of each and the
[milestones overview](https://github.com/ReneP92/changeport/milestones?direction=asc&sort=due_date)
for progress.

| Milestone | Due |
| --- | --- |
| [Phase 0: Design partner and foundations](https://github.com/ReneP92/changeport/milestone/1) | Nov 6, 2026 |
| [Phase 1: Single-tenant data plane](https://github.com/ReneP92/changeport/milestone/2) | Dec 25, 2026 |
| [Phase 2: Observability](https://github.com/ReneP92/changeport/milestone/3) | Mar 5, 2027 |
| [Postgres CDC source](https://github.com/ReneP92/changeport/milestone/11), pulled forward from Phase 7 ([docs/cdc.md](docs/cdc.md)) | No date yet |
| [Snowflake destination](https://github.com/ReneP92/changeport/milestone/12), pulled forward from Phase 9 ([docs/snowflake.md](docs/snowflake.md)) | No date yet |
| [Phase 3: Guidance layer](https://github.com/ReneP92/changeport/milestone/4) | Apr 16, 2027 |
| [Phase 4: Replay, hardening and design-partner launch](https://github.com/ReneP92/changeport/milestone/5) | Jun 11, 2027 |
| [Phase 5: Grow to 50 customers](https://github.com/ReneP92/changeport/milestone/6) | Oct 15, 2027 |
| [Phase 6: Multi-tenancy and self-serve](https://github.com/ReneP92/changeport/milestone/7) | Dec 24, 2027 |
| [Phase 7: Managed Connect and Debezium](https://github.com/ReneP92/changeport/milestone/8) | Mar 3, 2028 |
| [Phase 8: Migration wizard](https://github.com/ReneP92/changeport/milestone/9) | Apr 14, 2028 |
| [Phase 9: CDC product](https://github.com/ReneP92/changeport/milestone/10) | Jul 14, 2028 |

## Repository layout

| Path | Contents |
| --- | --- |
| `cmd/console`, `internal/console` | The console: the API of `api/openapi.yaml` behind Clerk sign-in, serving the web app built into its image |
| `cmd/provisioner` | Creates and removes customer Kafka clusters: a CLI, and the controller that reconciles `Customer` resources |
| `api/openapi.yaml` | The console's API; `just generate` writes its Go server and TypeScript client from it |
| `api/v1alpha1` | Changeport's resources, such as `Customer` (`customers.changeport.io`) and `TrialRequest`; `just generate` writes their CRDs into `deploy/base/provisioner` |
| `internal/controller` | The `Customer` controller, which provisions, reports status and deprovisions through a finalizer |
| `internal/clusters` | The console's Kafka admin clients, one per customer cluster, connected on demand with certificates that follow Strimzi's renewals |
| `internal/metrics` | The console's named VictoriaMetrics queries, which always select the customer's tenant |
| `cmd/agent` | The Kafka agent next to every customer's cluster: turns on tiered storage for every topic that can use it, keeps the client metrics subscription in place and measures consumer lag in seconds |
| `internal/provisioning` | The per-customer template and the code that applies it through the Kubernetes API |
| `web` | The console's React app, built and tested with Bun (see [web/README.md](web/README.md)) |
| `site` | The landing site: plain HTML and Tailwind built by Vite, with one small script for its animations and demos (see [docs/site.md](docs/site.md)) |
| `terraform` | Base infrastructure per environment: VPC, EKS, S3, IAM, and ECR in prod (modules written; nothing applied yet; see [terraform/README.md](terraform/README.md)) |
| `deploy` | Kubernetes manifests: the kind cluster, and the platform components (Strimzi, cert-manager) with one overlay per environment |
| `images` | Container images we build: Strimzi's Kafka image plus the tiered storage plugin and client telemetry, Kafka Connect with Debezium's Postgres connector, the Kafka agent, the provisioner and the console. `.github/workflows/publish-images.yml` publishes them to ECR from main, and `cmd/eksimages` sets the digests the EKS platforms run |
| `hack` | Local development scripts behind the justfile |
| `tools` | Go module pinning the tools (kind, golangci-lint); `just tools` builds them into `bin/` |

## Local development

Every customer gets a Kafka cluster in its own namespace, generated from one
template by the provisioning service. Locally this runs on
[kind](https://kind.sigs.k8s.io/) with the
[Strimzi](https://strimzi.io/) operator, mirroring the EKS layout.

Prerequisites: Docker (see [A responsive laptop](#a-responsive-laptop) for
its CPU and memory), Go 1.26 and [just](https://just.systems/)
(`brew install just`), which runs every task here; `just` alone lists them.
The scripts download a pinned, checksum-verified kubectl into `bin/` and the
upstream install files pinned in `deploy/upstream-files.txt` (Strimzi,
cert-manager) into `deploy/base/*/upstream/`, and build kind from
`tools/go.mod`.

```bash
just dev-up
```

This builds the Kafka broker image (`images/kafka`, Strimzi's image plus the
Aiven tiered storage plugin and Strimzi's metrics reporter with client
telemetry; the first build takes about 10 minutes) and
creates the `changeport` kind cluster on Kubernetes 1.37: a control plane and
three workers, one per zone like the three availability zones on EKS, with
[cloud-provider-kind](https://github.com/kubernetes-sigs/cloud-provider-kind)
for load balancers. It then installs the platform components from
`deploy/overlays/kind` (Strimzi 1.3.0 watching all namespaces, cert-manager
with a local CA, Strimzi Drain Cleaner, SeaweedFS as the S3 store for tiered
storage, VictoriaMetrics for metrics with vmalert and Alertmanager for
alerts, which go to a local alert receiver, and a Postgres 17 in `source-postgres`
that stands in for a customer's database for the Postgres CDC source),
provisions the `demo` customer
(namespace `customer-demo`, a single-node KRaft cluster on Kafka 4.3.1) with
the provisioning service, and runs the smoke test. It is safe to run again. If
the cluster was created from an older `deploy/kind/cluster.yaml`, it says so;
recreate it with `just dev-down dev-up`.

Customers connect the way they will on EKS: to public names such as
`bootstrap.demo.kafka.changeport.test:9094`, over TLS with SCRAM, as their
`admin` user. On kind the names resolve to cloud-provider-kind's load
balancers on the `kind` Docker network, and the certificates come from a
local CA. The smoke test connects from a client container outside the
cluster: it creates a topic, produces a message and consumes it back, checks
that no credentials, a wrong password, plaintext and an address the
certificate does not name are refused, and checks the internal mTLS listener
the platform's agent uses.

To work with a customer's cluster yourself, open a shell with the Kafka tools
and the customer's `client.properties`:

```bash
just kafka-client demo
```

`go run ./cmd/provisioner credentials -context kind-changeport -customer demo`
prints the same `client.properties`.

Provision more customers from the same template, or run the end-to-end
check. Its core suite provisions a second customer, protected from deletion,
smoke tests both clusters, runs the metrics, deletion protection, agent, lag,
client telemetry, console, tiered storage, host access, connection guide,
Postgres and CDC runtime tests, and removes the second customer again; its failover suite freezes a zone and drains a
broker of a three-zone customer; its cdc suite takes a Postgres CDC source
from created through streaming and paused to deleted; its destinations
suite lands a source's tables in Snowflake and proves every row lands
exactly once while the sink, the Connect worker and a broker are killed
(it needs the Snowflake test account, see Snowflake below); its chaos suite
disrupts a three-broker customer at the worst moments; and its alerts suite
tunes a source's alerts and stalls it until they fire. CI runs them on
separate clusters at once; locally `just e2e` runs them one after the other:

```bash
just provision acme
```

```bash
just e2e
```

To run tests quickly while working on one part, run one suite, or one test
against the running cluster, such as the lag test; most tests have a
recipe of their own (`just` lists them). For the web app, `just web-dev`
serves it with hot reload against the console on kind:

```bash
just e2e core
```

```bash
just lag-test
```

The metrics test checks that VictoriaMetrics scrapes every customer's brokers
and that every series carries its tenant and the other labels in
[docs/metrics-labels.md](docs/metrics-labels.md):

```bash
just metrics-test
```

The alerting test freezes a broker of a three-broker customer and waits for
the page to reach the alert receiver, then for it to resolve
([docs/runbook.md](docs/runbook.md#alerting)); `just alerting-check`
validates the rules and Alertmanager's configuration:

```bash
just alerting-test
```

Kafka has no broker-wide default for tiered storage, so the Kafka agent
(`cmd/agent`) next to every customer's cluster turns it on for each new topic
that can use it, leaving compacted topics and a customer's explicit
`remote.storage.enable=false` alone. The agent test checks that:

```bash
just agent-test
```

The lag test produces messages at a known moment and checks the consumer lag
in seconds the agent reports, for a classic and a KIP-848 consumer group:

```bash
just lag-test
```

Clients push their own metrics to the brokers (KIP-714), and the agent keeps
the subscription that says which ones in place. The client telemetry test
runs a Java producer as the demo customer's admin and checks that its counts
reach VictoriaMetrics with the tenant, its Kafka user and client ID
(docs/metrics-labels.md):

```bash
just client-telemetry-test
```

The console reaches each customer's cluster as the Kafka user
`changeport-console` on the internal mTLS listener, and its service account
may read only the four Secrets it needs in each customer namespace. The
console access test checks both from the `changeport` namespace: the console
user may create, describe and delete topics and list consumer groups, but
producing and consuming are refused:

```bash
just console-access-test
```

The tiered storage test offloads a topic with small segments to the local
object store (SeaweedFS, standing in for S3), checks that the brokers delete
their local copies, and reads every message back from offset 0:

```bash
just tiered-storage-test
```

The failover test provisions a three-zone customer with the `dev-ha` profile
(three small brokers, replication factor 3, as durable as production) and
runs an idempotent producer and a consumer throughout two disruptions: one
zone's worker freezes for a minute, and a broker is evicted, which Strimzi
Drain Cleaner turns into a rolling restart by the Strimzi operator. Every
message must arrive exactly once, and the cluster must recover with all
partitions in sync:

```bash
just failover-test
```

Other targets:

```bash
just smoke-test acme
```

```bash
just deprovision acme
```

```bash
just dev-down
```

The scripts only ever use the `kind-changeport` kubectl context. To look
around yourself, use the pinned kubectl:

```bash
bin/kubectl-v1.37.1 --context kind-changeport get kafka -A
```

To see what the template produces for a customer without a cluster, pick a
size profile (`dev`, `dev-ha` or `production`) and a platform (`kind`,
`eks-dev` or `eks-prod`). On EKS, each customer also gets a NodePool and
NodeClass of their own, so their brokers run on dedicated nodes:

```bash
go run ./cmd/provisioner render -customer acme -profile production -platform eks-prod
```

Customers are Kubernetes resources: a cluster-scoped `Customer`, named by
the customer ID, with a display name, a profile, an optional Clerk
organization, deletion protection, and the end of its trial if it is on one.
The provisioning controller
(`provisioner controller`, in the `changeport` namespace) turns each one into
its cluster. It applies the template in order without blocking, reports how
far the cluster is in the conditions `CertificateIssued`, `KafkaReady`,
`UsersReady`, `AgentAvailable` and `Ready`, and on deletion removes the
cluster before the `Customer` goes, unless deletion protection is on. A
trial's customer gets `TrialEnding` too, and is deleted when its trial ends.
`just provision` and `just deprovision` create and delete Customers and wait
for the controller; `render` and `credentials` work without it.

```bash
kubectl get customers
```

Trial requests are resources too: a cluster-scoped `TrialRequest`, named by
its ID such as `tr-7f3k2q`, holds what someone asked for and, in its status,
the operator's decision. A request never changes once made, and a decision is
final.

```bash
kubectl get trialrequests
```

Deletion protection keeps a customer's data from going by mistake. The API
server refuses deleting a protected `Customer` or its namespace, and
`provisioner provision` protects new production customers unless told
otherwise (`-deletion-protection=false`). Turning protection off takes the
customer ID typed again. Deprovisioned customers' volumes and tiered storage
are kept for 30 days before the purge; [docs/runbook.md](docs/runbook.md)
has the procedures:

```bash
go run ./cmd/provisioner unprotect -customer acme -confirm acme
```

### A responsive laptop

The local setup runs a dozen JVMs and a Kubernetes control plane in Docker
Desktop's VM. Idle, it takes under a core; starting Kafka clusters, building
images and running the tests come in bursts, which should not take the
machine with them:

- **Docker Desktop's resources** (Settings, Resources): leave macOS a few
  processors, about two thirds for Docker (8 of 12), which `just dev-up`
  warns about. For memory, 11 GB on an 18 GB Mac keeps the rest for macOS:
  more makes macOS swap, which lags worse than a busy processor. That is
  enough for the demo customer and its sources, and for the console's
  signed-in tests (`just ui-e2e`) without the demo, which they need 16 GB next to. The full end-to-end
  suite (`just e2e`) needs 12 GB, as its customers' brokers come and go next
  to the demo's: give Docker that while it runs, or leave it to CI.
- **Lean JVMs:** on kind every JVM, the brokers, the entity operators, the
  Connect workers, the schema registries, Strimzi's operator and its drain
  cleaner, gets `-XX:ActiveProcessorCount=2 -XX:TieredStopAtLevel=1`
  (`provisioning.KindPlatform` and `deploy/overlays/kind`). Each kind node
  sees all of Docker's processors, and a JVM sizes its compiler and garbage
  collector threads to them: a broker starting peaked at 5 cores. Two
  processors and only the quick compiler halve that, and a customer is
  provisioned faster. EKS keeps the JVMs' own defaults.
- **Pausing:** `just dev-pause` freezes every container of the local setup,
  which then takes no CPU, and `just dev-resume` resumes it in seconds with
  everything as it was. Its memory stays taken. On resume, Strimzi's
  operator and cert-manager's CA injector restart once, as their leader
  leases lapsed meanwhile, and catch up within a minute.
- **Tests' leftovers:** a `go test` killed midway, by a timeout or ctrl-C,
  leaves its envtest API server and etcd running; `just test` stops those
  before it runs.

Docker Desktop lists the local setup's containers without grouping them, as
kind and cloud-provider-kind create theirs without a Compose project. This
lists them by role: the cluster's nodes, the customers' load balancers (one
per broker and one per bootstrap address), and the helpers:

```bash
just ps
```

After changing the provisioner, rebuild it and roll it out on kind:

```bash
just provisioner-reload
```

### Console

`just dev-up` also runs the console at <http://localhost:8088>. Customers
sign in with Clerk, where each Clerk organization is a customer and members
of the "Changeport staff" organization are operators. Give it the keys of
your Clerk development instance in a `.env` file, which git ignores:

```bash
cp .env.sample .env  # then fill it in
just console-config
```

The consoles on EKS take theirs the same way, with `just console-config dev`
and `CONFIRM=prod just console-config prod`
([terraform/README.md](terraform/README.md#console-modulesconsole)).

In the Clerk dashboard (Organizations, Settings), in every instance:

- Turn off **Allow user-created organizations**: organizations are
  customers, which only operators create, in the operator console or by
  approving a trial request. A user belongs to one organization, their
  company's, so the console offers no way to create or switch to another,
  and neither may Clerk.
- Make membership optional (turn off **Membership required**): someone who
  signs up at `/trial` has no organization until an operator approves their
  request, and with membership required Clerk stops them at "You must belong
  to an organization" before they reach the console.

Sign-up stays open. The signed-in tests check all three.

With the keys there, `just dev-up` also sets up two test users of your own,
which Clerk's development instances verify with the code 424242:

- `<you>+clerk_test@example.com`, an admin of the staff organization, lands on
  the operator console.
- `<you>-demo+clerk_test@example.com`, an admin of an organization of your
  own, "Demo (<you>)", linked to the demo customer, sees exactly what a
  customer's admin sees: the demo's overview, topics and consumer groups,
  and nothing of the operator console.

Neither may create organizations or has a password, which Clerk would ask
for instead of the code, and neither is a member of the other's
organization. It creates only what is missing; `<you>` is
`CHANGEPORT_DEV_USER` in `.env`, or else the start of your git email address.
The signed-in tests' cleanup only removes their own `e2e...` users and
organizations, so yours stay. To set them up again without the rest of
dev-up:

```bash
just dev-user
```

Without the keys the console fails closed: it says it is not configured and
refuses every API call, which is how CI runs it. The console only accepts
session tokens of that Clerk instance, issued to its own origins.

To work on the web app with hot reload, run the Vite dev server, which sends
`/api` to the console on kind, and open <http://localhost:5173>. After
changing the console's Go code, rebuild it and roll it out:

```bash
just web-dev
```

```bash
just console-reload
```

A customer whose cluster is ready sees its overview: what needs attention,
the brokers' health and the partitions' from the metrics store, the
cluster's throughput over the last hour to week, and the
topics with their retention, tiering, size and throughput, and how far
behind each consumer group is, in plain language ("3 minutes behind"), with
its lag over the last hour as the agent measures it. How to connect has a
page of its own, Connect, with a `client.properties` download for the
organization's admins (it holds the admin user's password) and the
connection guide's examples. The console reads the topics as the
`changeport-console` Kafka user, which cannot read or write messages.

The organization's admins also create and delete topics there, within the
guardrails of `internal/topics`, which the console serves to the web app at
`/api/customer/topic-policy`: a name that leaves the platform's prefixes
alone, partitions up to the profile's cap, a retention preset, and old
messages deleted (tiered from the start) or compacted. Deleting a topic takes
its name typed and names the consumer groups still reading it. The console
logs every change it makes for a user as an `audit=true` line with the Clerk
user and organization:

```bash
kubectl -n changeport logs deployment/changeport-console | grep audit=true
```

Operators, in the staff organization, see every customer at
<http://localhost:8088/operator> with how far its cluster is. To provision
one, they name it and choose a profile and whether deletion protection is
on; the console creates a Clerk organization of that name, invites its first
admin if asked, and creates a Customer with a new opaque ID such as
`c-7f3k2q`, whose page then follows the cluster getting ready. Deprovisioning
takes the customer ID typed and is refused while deletion protection is on;
the Clerk organization is kept, no longer linked to a cluster. The console
may create and delete Customers, and change only their trials, so it cannot
turn deletion protection off.

Someone new signs up at <http://localhost:8088/trial> and requests a trial
with their company, role, use case and rough throughput and retention
(`POST /api/trial-requests`); their email address is their verified one in
Clerk. A user has one pending request at a time and one trial ever, and
waits a week after a decline. Operators see the requests under Trial
requests and approve or decline them (`/api/operator/trial-requests`).
Approving provisions a customer as above, named after the company, on the
dev profile unless the operator picks another and without deletion
protection, with the requester added to its organization as an admin at
once, and the requester's page then opens their cluster; a decline gives the
reason the requester sees. Both are audited. The approved customer is on a
14-day trial (`spec.trial`): three days before the end the provisioning
controller warns it (the `TrialEnding` condition), and at the end deletes
the Customer, which deprovisions it as usual. Operators extend a trial or
convert the customer on its page; besides, the console may change only an
environment's name, the default and deletion protection, for an
organization's admins, which an admission policy enforces. Operators and requesters are
emailed at each step; on kind the email goes to Mailpit
(`kubectl -n mail port-forward svc/mailpit 8025:http`, then
<http://localhost:8025>), and [docs/runbook.md](docs/runbook.md#email) says
where it goes elsewhere.
[docs/console.md](docs/console.md#trials) shows the screens.

Applications on your machine connect to a customer's cluster with the
`client.properties` the console hands out, unchanged, as they would to
Changeport in the cloud. `just dev-up` starts a host gateway: a container on
the kind network with Kafka's port 9094 published on `127.0.0.1`, which
reads the name each client asks for in its TLS handshake and forwards the
connection, still encrypted end to end, to that broker's load balancer. It
also answers DNS for `*.kafka.changeport.test` with `127.0.0.1`. Point your
machine's DNS at it once (on macOS a resolver for `changeport.test`, which
covers every customer to come; on Linux the current customers' names in
`/etc/hosts`); it asks for your password:

```bash
just host-dns
```

The host access test produces and consumes as an application on your
machine would:

```bash
just host-access-test demo
```

Port 9094 of `127.0.0.1` must be free for the gateway, so stop any local
Kafka first.

The Kafka command-line tools also run from the kind network, in a container,
with a customer's `client.properties`:

```bash
hack/kafka-with.sh acme acme-client.properties kafka-topics.sh --list \
  --bootstrap-server bootstrap.acme.kafka.changeport.test:9094 --command-config /config/client.properties
```

The console test checks it as a browser reaches it: the web app and its
Content Security Policy, an API that refuses requests without a valid
session, and in Chromium either the "not configured" page or Clerk's sign-in
form:

```bash
just console-test
```

The signed-in tests use the Clerk instance of `.env`. A setup creates this
run's throwaway `+clerk_test` users, two customer organizations with a
customer each, and a staff member; the tests sign in through the form and
with Clerk's testing helpers, and check in the browser and the API that a
customer sees only their own cluster and never the operator console. On the
Connect page, an admin downloads `client.properties` and produces with it
from the kind network, and a member sees how to connect but not the password. An
admin creates a topic keeping an hour of messages, checks with the Kafka
tools that it is tiered, reads it with a consumer group, and deletes it
after the warning about that group; a member cannot change topics. A
consumer group left 100 messages behind shows as minutes behind, with its
lag over the last hour, next to one that is caught up. The staff member
provisions a customer with an invitation, waits for it to get ready, and
deprovisions it, and finds a protected customer refused. A
teardown removes the run's users, organizations and customers, and the next
run removes what a crashed run left behind after an hour:

```bash
just ui-e2e
```

### Snowflake

The Snowflake destination's tests
([milestone](https://github.com/ReneP92/changeport/milestone/12)) need a real
Snowflake account, as nothing emulates Snowflake for the Go driver. Changeport's
test account is `SYPDVTT-YQB46600`, Standard edition on AWS us-west-2; its
region does not matter, as CI's runners are not in AWS. It holds nothing but
the tests' objects, set up by `hack/snowflake-test-account.sql`, which an
account admin runs in a Snowsight worksheet:

- **A cap:** the resource monitor `CHANGEPORT_MONTHLY` stops the account at 20
  credits a month (about $40 to $60), warning the account admins at 75%.
- **A warehouse:** `CHANGEPORT_TEST_WH`, extra small, suspended after a minute
  without queries.
- **A role and a user:** the role `CHANGEPORT_TEST` owns the database
  `CHANGEPORT_TEST`, where each test run makes a schema of its own, as
  Snowflake cannot limit a role to databases of some names. It may also
  create users, roles and network policies, to play a customer running the
  setup SQL the console generates. The service user `CHANGEPORT_TEST_CI` signs
  in with a key pair only.

`just snowflake-test` runs the tests with the account, the user and the
private key from `.env` (see `.env.sample`); `just test` skips them, as they
use credits. CI's Go job runs them, and the destinations suite on kind
(`just e2e destinations`) and the console's destination test, for the
changes that can change their results, on pushes to main too, and every
job runs once a week, with the variables `SNOWFLAKE_ACCOUNT` and
`SNOWFLAKE_TEST_USER` and the secret `SNOWFLAKE_TEST_PRIVATE_KEY`. To rotate
the key, make a new pair, put the private key in `.env` and the secret, and
run the script again with the public key: it changes nothing else.

The account began as a 30-day trial on 27 November 2026: it needs a card by
about 27 December 2026, or it suspends and the tests fail.

### Local addresses

| Address | What it is | Runs with | Changes when |
|---|---|---|---|
| <http://localhost:8088> | The console as it runs on EKS: its Go backend and the web app built into one image, on kind | `just dev-up` | `just console-reload` rebuilds and rolls it out |
| <http://localhost:5173> | The console's web app from the working tree, Vite's dev server, which sends `/api` to the console at 8088 | `just web-dev` | A file under `web/` is saved |
| <http://localhost:5174> | The landing site and the customer docs from the working tree | `just site-dev` | A file under `site/` is saved |
| <http://localhost:4174> | The landing site as built into `site/dist` | `BUN_DIR=site hack/bun.sh run preview`, after `just site-build` | It is built again |
| `*.<customer>.kafka.changeport.test:9094` | Customers' Kafka clusters, through the host gateway | `just dev-up` | |

The console at 8088 is always needed: it is what signs in and answers the
API, also for 5173, and what the end-to-end tests use. The dev server at
5173 is only worth running while working on the web app, as it shows what
8088 will show after the next `just console-reload`. The addresses in dev
and prod are in
[terraform/README.md](terraform/README.md#addresses).

## Landing site

The public site at the domain's root, `https://changeport.app`: what
Changeport is, how a trial works, the call to action that leads to the
console's trial request, the privacy policy and the terms, and the customer
docs under `/docs/`. It is plain HTML and Tailwind in `site/`, built by
Vite into `site/dist`, a folder of static files ([docs/site.md](docs/site.md)).

```bash
just site-dev     # hot reload on http://localhost:5174
just site-check   # type-check, format-check, build, test, then Lighthouse
```

- **Hosting:** CloudFront serves it from a private S3 bucket,
  `changeport-prod-site`, in the prod AWS account, with its certificate
  validated and its records written in the domain's zone on Cloudflare, with
  Cloudflare's proxy off. All of it is `terraform/modules/static-site`, used
  by `terraform/environments/prod` only; dev has no landing site
  ([terraform/README.md](terraform/README.md#landing-site-modulesstatic-site-prod-only)).
- **Publishing:** `.github/workflows/publish-site.yml` checks the site on
  every push to main, builds it with the console at `console.<domain>`,
  and uploads main's newest commit to the bucket (`hack/publish-site.sh`),
  without waiting for the rest of CI, so a merge goes live a few minutes
  after it lands.
- **Not live yet:** the prod account is not applied (#10), so there is no
  bucket or distribution, and the workflow skips until the repository
  variables `SITE_DOMAIN`, `SITE_BUCKET`, `SITE_DISTRIBUTION_ID` and
  `SITE_PUBLISH_ROLE_ARN` are set from prod's `site_publishing` output.

## Checks

```bash
just lint test
just web-check web-e2e
just site-check
just check-text
```

The controller's tests run against a real API server with the Changeport,
Strimzi and cert-manager CRDs (envtest), which `just test` downloads into
`bin/`. After changing `api/`, run `just generate`; CI fails on stale
generated code.

CI runs the same Go lint and tests, the web app's checks and Playwright
tests, the landing site's tests and Lighthouse check, `just tf-fmt tf-validate tf-test`, `just shellcheck`, and `just check-text`,
which fails on any em dash in the repository, and the whole end-to-end suite
on a fresh kind cluster: `just dev-up e2e platform-check`, where `platform-check` also server-side dry-runs the EKS
overlays. When that job fails, it uploads
the output of `hack/diagnostics.sh` (pods, events, resources and logs) as the
`e2e-diagnostics-<suite>` artifact. A second kind job runs `just ui-e2e` against the
Clerk development instance, with the secret `CLERK_SECRET_KEY` and the
variables `CLERK_PUBLISHABLE_KEY` and `CHANGEPORT_STAFF_ORG_ID`; where the
secret is not available, such as in pull requests from forks, it skips with
a notice. CI also builds the Kafka, agent, provisioner and console images
for amd64 and arm64 and runs `just kafka-image-test`, which starts a broker
from the Kafka image with tiered storage configured. Run
`just` for every recipe.

A pull request runs only the jobs its files can affect, which
`hack/ci-changes.sh` decides: a change to the landing site runs the site's
checks, a change to one end-to-end suite's scripts runs that suite on kind,
and a change to Go runs nearly everything. A file it does not know counts
as the platform's, and a change to the workflow, `hack/ci-changes.sh`, the
`justfile` or `hack/lib.sh` runs everything but the jobs that use the
Snowflake test account's credits. Pushes to main run every job whatever
changed, but those, which run for the changes that need them; runs started
by hand and the weekly run run every job. To see what a branch would run:
`hack/ci-changes.sh main`.
