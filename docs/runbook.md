# Runbook

Procedures for operators of the Changeport platform. Every command runs
against the platform's Kubernetes cluster with the pinned kubectl and the
provisioner CLI (`go run ./cmd/provisioner`), as an operator with cluster
access. On EKS, sign in with `aws sso login` and use the context
`changeport-<env>` (`aws eks update-kubeconfig --name changeport-<env>
--alias changeport-<env>`); pass `-context changeport-prod` to the provisioner
CLI, or make it the current context.

Customer `c-7f3k2q` stands for any customer. Its Kafka cluster is named after
it and runs in the namespace `customer-c-7f3k2q`, with brokers
`c-7f3k2q-dual-role-<n>`.

- [Where to look](#where-to-look)
- [Provisioning a customer](#provisioning-a-customer)
- [Deletion protection](#deletion-protection)
- [Deprovisioning a customer](#deprovisioning-a-customer)
- [Purging a deprovisioned customer's data](#purging-a-deprovisioned-customers-data)
- [A broker is down](#a-broker-is-down)
- [An availability zone is down](#an-availability-zone-is-down)
- [Replacing a node](#replacing-a-node)
- [Certificates](#certificates)
- [Rotating a customer's password](#rotating-a-customers-password)
- [Upgrading Strimzi](#upgrading-strimzi)
- [Upgrading Kafka](#upgrading-kafka)
- [Upgrading Debezium](#upgrading-debezium)
- [Email](#email)
- [Alerting](#alerting)
- [Partitions are not in sync](#partitions-are-not-in-sync)
- [No active controller](#no-active-controller)
- [A customer is not ready](#a-customer-is-not-ready)
- [A trial is ending](#a-trial-is-ending)
- [A broker's volume fills up](#a-brokers-volume-fills-up)
- [Tiered storage falls behind](#tiered-storage-falls-behind)
- [The Kafka agent is not reconciling](#the-kafka-agent-is-not-reconciling)
- [Client telemetry reaches its limit](#client-telemetry-reaches-its-limit)
- [A scrape target is down](#a-scrape-target-is-down)
- [A Postgres source fails](#a-postgres-source-fails)
- [A source's database is unreachable](#a-sources-database-is-unreachable)
- [A hanging transaction](#a-hanging-transaction)
- [A replication slot left behind](#a-replication-slot-left-behind)
- [A lost replication slot](#a-lost-replication-slot)

## Where to look

**The fleet view** first: the operator console opens on it
(`/operator/fleet`), with every customer's cluster, the worst first, and
why (see [console.md](console.md#operators)):

- **Down:** clients cannot use the cluster or a part of it. The metrics
  show no active controller or broker, partitions offline, or partitions
  under their minimum in-sync replicas, which refuse `acks=all` writes; or
  a page about its health fires (`scope: cluster`), as the rules keep pages
  for what hurts customers now.
- **Degraded:** it works with less to spare than it should. It is not
  ready, as while Strimzi rolls a change through its brokers, which clients
  ride out (`CustomerNotReady` pages after 15 minutes); brokers are not all
  active, or some are fenced; two controllers are active at once;
  partitions are under-replicated; the fullest volume is 80% full; or a
  warning about its health fires.
- **Unknown:** no broker reports metrics. Its brokers are down, or not
  scraped ([A scrape target is down](#a-scrape-target-is-down)); its pages
  tell the two apart once they fire, and make it down.
- **Starting** and **being removed** follow its provisioning, unless the
  alerts about its health say worse, as for a cluster stuck being created.

Each cluster shows its brokers by the active controller's count, its
partitions, its fullest volume (not on kind, whose volumes report none),
the Kafka version Strimzi says it runs, the operators' alerts for it with
their runbook links, and how many of the customer's own alerts fire. The
platform's own alerts (`scope: platform`) show above the clusters. The
console reads it all at once for the whole fleet, and keeps it for 15
seconds.

**Alerts** come next. vmalert evaluates the rules of
`deploy/base/alerting/rules` and Alertmanager sends pages to PagerDuty and
Slack, and warnings to Slack ([Alerting](#alerting)). Each alert names the
customer (`tenant`), its cluster and the environment, and links its section:

| Alert | Severity | Section |
| --- | --- | --- |
| `KafkaOfflinePartitions`, `KafkaUnderMinISRPartitions` | page | [Partitions are not in sync](#partitions-are-not-in-sync) |
| `KafkaNoActiveController` | page | [No active controller](#no-active-controller) |
| `KafkaBrokersDown` | page | [A broker is down](#a-broker-is-down) |
| `CustomerNotReady` | page | [A customer is not ready](#a-customer-is-not-ready) |
| `TrialEndingUndecided` | warn | [A trial is ending](#a-trial-is-ending) |
| `KafkaUnderReplicatedPartitions` | warn | [Partitions are not in sync](#partitions-are-not-in-sync) |
| `KafkaVolumeNearlyFull` | warn | [A broker's volume fills up](#a-brokers-volume-fills-up) |
| `TieredStorageCopyErrors`, `TieredStorageCopyLagGrowing` | warn | [Tiered storage falls behind](#tiered-storage-falls-behind) |
| `ListenerCertificateExpiring` | warn | [Certificates](#certificates) |
| `KafkaAgentNotReconciling` | warn | [The Kafka agent is not reconciling](#the-kafka-agent-is-not-reconciling) |
| `ClientTelemetryNearLimit` | warn | [Client telemetry reaches its limit](#client-telemetry-reaches-its-limit) |
| `ScrapeTargetDown` | warn | [A scrape target is down](#a-scrape-target-is-down) |
| `PostgresSourceSlotLost` | page | [A lost replication slot](#a-lost-replication-slot) |
| `PostgresSourceFailed`, `PostgresSourceSlotNearLimit` | page | [A Postgres source fails](#a-postgres-source-fails) |
| `PostgresSourceTaskFailed`, `PostgresSourceBehind`, `PostgresSourceRetainedWALHigh`, `PostgresSourcePausedLong` | warn | [A Postgres source fails](#a-postgres-source-fails) |
| `PostgresSourceDatabaseUnreachable` | warn | [A source's database is unreachable](#a-sources-database-is-unreachable) |
| `PostgresSourceSlotNotDropped` | warn | [A replication slot left behind](#a-replication-slot-left-behind) |
| `KafkaConnectTransactionHanging` | page | [A hanging transaction](#a-hanging-transaction) |
| `KafkaConnectTransactionEnded`, `KafkaConnectTransactionsUnchecked` | warn | [A hanging transaction](#a-hanging-transaction) |
| `Watchdog` | none | [Alerting](#alerting) |

Alerts about customers' own applications, such as a consumer group that
falls behind, go to the customers instead, never to operators
([alerts.md](alerts.md)).

- **The operator console** (`/operator`) lists every customer with a dot per
  condition of its `Customer`: `CertificateIssued`, `KafkaReady`,
  `UsersReady`, `AgentAvailable` and `Ready`. A customer's page shows why a
  condition is not met.
- **The `Customer` resource** says the same from the command line:

  ```bash
  kubectl get customers
  kubectl get customer c-7f3k2q -o jsonpath='{range .status.conditions[*]}{.type}={.status} {.reason}: {.message}{"\n"}{end}'
  ```

- **The customer's cluster:** `kubectl -n customer-c-7f3k2q get kafka,kafkanodepool,kafkauser,pods,pvc`,
  and the brokers' logs with `kubectl -n customer-c-7f3k2q logs c-7f3k2q-dual-role-0`.
- **Metrics** in VictoriaMetrics, by the customer's `tenant` label
  ([metrics-labels.md](metrics-labels.md)): the console's health queries
  count under-replicated, under-min-ISR and offline partitions, active
  controllers, and active and fenced brokers. A healthy production cluster
  has no under-replicated or offline partitions, one active controller and
  three active brokers.
- **The provisioner's logs:** `kubectl -n changeport logs deploy/changeport-provisioner`.
- **The console's audit log:** every change a user makes through the
  console, and every topic tail, is a log line with `audit=true`, the
  customer's `tenant`, the Clerk `user` and `organization`:

  ```bash
  kubectl -n changeport logs deploy/changeport-console | grep 'audit=true' | grep 'tenant=c-7f3k2q'
  kubectl -n changeport logs deploy/changeport-console | grep 'msg="topic tail'
  ```

- **The change timeline** ([timeline.md](timeline.md)): what changed in the
  customer's cluster and when, as the console shows it over its graphs:
  topics created and reconfigured, rebalances, broker restarts with why,
  and throttling. Read it from VictoriaLogs directly:

  ```bash
  kubectl -n metrics port-forward svc/victoria-logs 9428
  curl -s localhost:9428/select/logsql/query -d 'query={tenant="c-7f3k2q"} _time:6h | sort by (_time) desc'
  ```

  A timeline that stays empty while the cluster changes points at the
  Kafka agent (`changeport_events_write_failures_total`, and its logs) or at
  VictoriaLogs (`kubectl -n metrics logs deploy/victoria-logs`).
- **A customer's Postgres sources** ([cdc.md](cdc.md)): each `PostgresSource`
  says in its status what it does or waits for, how far each table's copy
  is, and its slot's health, as the console's source page shows them:

  ```bash
  kubectl -n customer-c-7f3k2q get postgressources
  kubectl -n customer-c-7f3k2q get postgressource shop -o jsonpath='{.status.phase}: {.status.conditions[?(@.type=="Ready")].message}{"\n"}'
  kubectl -n customer-c-7f3k2q get postgressource shop -o jsonpath='{.status.slot}{"\n"}{.status.tables}{"\n"}'
  ```

  Its connector is the `KafkaConnector` `<source>-<id>`, and the Kafka Connect
  worker logs as `kubectl -n customer-c-7f3k2q logs changeport-connect-connect-0`.
  Their metrics (`changeport_source_*`, `debezium_streaming_*`,
  `kafka_connect_*`, by `tenant` and `source`) and the alerts on them, in
  `deploy/base/alerting/rules/postgres-sources.yaml`, link to the
  sections below.

## Provisioning a customer

Operators provision customers in the operator console, which also creates the
customer's Clerk organization and invites its first admin, or with the CLI:

```bash
provisioner provision -customer c-7f3k2q -profile production -display-name "Acme" -wait
```

Both create a `Customer` resource; the provisioning controller renders the
one template (`internal/provisioning/templates/customer-cluster.yaml.tmpl`)
for it and applies it. Profiles, which cannot change later:

| Profile | Brokers and zones | Replication | Broker | Disk per broker |
| --- | --- | --- | --- | --- |
| `dev` | 1 in 1 zone | 1 copy | 0.25 CPU, 1 GiB | 5 GiB |
| `dev-ha` | 3 in 3 zones | 3 copies, 2 in sync | 0.25 CPU, 1 GiB | 5 GiB |
| `production` | 3 in 3 zones | 3 copies, 2 in sync | 1.5 CPU, 5 GiB | 100 GiB |

New production customers are protected from deletion. `-wait` returns once
the customer is `Ready`; on EKS the customer's nodes start first. While it
waits, the conditions say what is pending: the listener certificate
(`CertificatePending`), the Kafka cluster, its users or the Kafka agent. A
certificate that stays pending usually means the DNS challenge: cert-manager
proves the names to Let's Encrypt with a record in the `kafka.*` hosted zone
(see [Certificates](#certificates)).

When the customer is `Ready`, its admins download `client.properties` in the
console (Connect, under the environment) and connect as [connecting.md](../site/content/docs/connecting.md)
describes. Operators can print the same file:

```bash
provisioner credentials -customer c-7f3k2q -platform eks-prod
```

### Trial requests

Someone who signed up requests a trial in the console, which keeps it as a
`TrialRequest`. Pending requests are the ones without a phase or with
`Pending`:

```bash
kubectl get trialrequests
kubectl get trialrequest tr-7f3k2q -o yaml   # company, role, use case, throughput, retention
```

Operators approve or decline them in the operator console, under Trial
requests. Approving creates the Clerk organization, makes the
requester its admin and creates the customer on the dev profile unless
another is given, without deletion protection; when a step fails, or another
operator decided first, it undoes everything and answers so. The request's
status then names the customer. A decline needs a reason, which the
requester sees; they may ask again a week later. Every decision is in the
audit log (`trial request approved`, `trial request declined`).

### Trials

An approved request's customer is on a 14-day trial: its Customer's
`spec.trial.endsAt` says when it ends, and `kubectl get customers` shows it
under Trial ends. Three days before the end, the provisioning controller
sets the Customer's `TrialEnding` condition to True and records the end it
warned the customer about (`status.trialWarnedFor`), once per end. At the
end, the controller deletes the Customer, which deprovisions it as
[Deprovisioning a customer](#deprovisioning-a-customer) describes, and keeps
its data for the usual 30 days.

Operators extend a trial, to a new end at most 90 days away, or convert the
customer, which ends its trial so that it stays, on the customer's page in
the operator console. Both are in the audit log (`trial extended`, `trial
converted`). A trial cannot have deletion protection; turn it on after
converting, if the customer needs it. The console may change only a
Customer's trial, and, for its organization's admins, its environment's
name, the default and deletion protection: the admission policy
`deploy/base/console/customer-trials.yaml` refuses the rest.

## Environments

An organization has a cluster per environment, such as production, staging and dev: each is a Customer of its own, with `spec.environment` naming it, sharing the organization's `spec.clerkOrganizationID`. Customers from before environments are production.

- **Customers manage them:** an organization's admins add, rename, protect and remove environments on the console's Environments page, and choose the default one (docs/console.md). The audit lines say who did what: `environment added`, `environment renamed`, `default environment set`, `deletion protection turned on` or `off`, and `environment removed`, with the environment's customer as the tenant.
- **The limit:** admins may have at most 5 environments per organization, which `-max-environments` on the console changes. Each is a dedicated cluster.
- **Adding one beyond it:** on a customer's page in the operator console, **Add environment** names it, unique in the organization, and picks its profile and deletion protection. The organization's members see it in the console's sidebar at once, starting until its cluster is ready. A trial is one environment: convert the customer first.
- **Removing the last one:** admins cannot remove their organization's last environment. Closing an account is deprovisioning its customer, as any other. The organization stays.
- **Deletion protection:** admins turn it off themselves, with the environment's name typed, which the console checks too. The admission policy `changeport-console-customers` lets the console change only a customer's trial, environment name, default and deletion protection.
- **Finding them:** `kubectl get customers -l changeport.io/clerk-organization=<org_...>` lists an organization's environments, with their names in the Environment column.

## Deletion protection

A customer with deletion protection (`spec.deletionProtection` on its
Customer) cannot be deleted by anyone: the API server's admission policies
(`deploy/base/provisioner/deletion-protection.yaml`) refuse deleting the
Customer and deleting its namespace, which carries the
`changeport.io/deletion-protection` label, and the provisioner CLI and the
console refuse deprovisioning it. New production customers are protected by
default, from the console and from `provisioner provision`.

Operators turn protection on and off with the provisioner CLI. An
organization's admins turn it on and off for their environments on the
console's Environments page, off only with the environment's name typed
(see [Environments](#environments)); the console changes nothing else of a
customer but its trial. A customer on a trial cannot be protected until it
is converted. With the CLI, turning protection off takes the customer ID
typed again:

```bash
provisioner protect -customer c-7f3k2q
provisioner unprotect -customer c-7f3k2q -confirm c-7f3k2q
```

Turning protection off takes the label off the customer's namespace once
the provisioning controller has reconciled the Customer, within seconds.

## Deprovisioning a customer

Operators deprovision a customer in the operator console, typing its ID, or
with the CLI:

```bash
provisioner deprovision -customer c-7f3k2q -wait
```

The provisioning controller then deletes the customer's namespace, with its
Kafka cluster, and on EKS its dedicated nodes. The customer's Clerk
organization is kept, no longer linked to a cluster. The customer's data is
not deleted at once:

- **Volumes.** The production storage class retains the brokers' EBS volumes
  when their claims go. Before deleting the namespace, the controller labels
  each volume of the customer's claims with `changeport.io/tenant=<id>` and
  annotates it with `changeport.io/deprovisioned-at`, the time of the
  deprovisioning. Other environments delete volumes with the namespace.
- **Tiered storage.** Topic history in S3, under the customer's prefix
  `customer-<id>/` in the platform's tiered storage bucket, stays.

A customer's Postgres sources go first: the controller deletes them, and
deletes the namespace only once each has dropped its replication slot in the
customer's database. Until then the `Customer`'s status names the source it
waits for; one whose database cannot be reached waits for its slot to be
dropped by hand ([A replication slot left behind](#a-replication-slot-left-behind)).

The data is kept for 30 days, so that a customer deprovisioned by mistake can
be restored, and then purged. Do not reuse a deprovisioned customer's ID
before the purge: a new cluster of the same ID would share its prefix.

## Purging a deprovisioned customer's data

After 30 days, purge the customer's data. Check first that the customer is
gone and has been for 30 days:

```bash
kubectl get customer c-7f3k2q   # NotFound
kubectl get pv -l changeport.io/tenant=c-7f3k2q \
  -o custom-columns='NAME:.metadata.name,DEPROVISIONED:.metadata.annotations.changeport\.io/deprovisioned-at,VOLUME:.spec.csi.volumeHandle,PHASE:.status.phase'
```

On EKS, delete each retained volume in AWS, then its PersistentVolume, and
the customer's tiered storage prefix (the bucket is
`changeport-<environment>-tiered-storage`):

```bash
aws ec2 delete-volume --volume-id <VOLUME>
kubectl delete pv <NAME>
aws s3 rm s3://changeport-prod-tiered-storage/customer-c-7f3k2q/ --recursive
```

The prod bucket is versioned: what `aws s3 rm` deletes stays as old versions
for 7 days, and then the bucket's lifecycle rule removes it for good.

On kind, the volumes went with the namespace, and the object store is
SeaweedFS; the deletion protection test (`just deletion-protection-test`)
runs this purge:

```bash
kubectl -n object-store exec deploy/seaweedfs -- \
  sh -c "echo 'fs.rm -r /buckets/changeport-tiered-storage/customer-c-7f3k2q' | weed shell"
```

## Undoing a move of a consumer group

Admins move consumer groups in the console ([console.md](console.md#moving-a-consumer-group)),
and a move cannot be undone there: a group moved by mistake reads messages
again or skips them once its consumers start. While they are still stopped,
the group can go back to where it was. Every move's audit line holds the
group's offsets before it, as `topic,partition,offset;...`:

```bash
kubectl -n changeport logs deploy/changeport-console --since=24h |
  grep 'msg="consumer group moved"' | grep 'tenant=c-7f3k2q' | grep 'group=billing'
```

Write the line's `offsets_before` one entry a line into `offsets.csv`, then,
with the customer's consumers of the group stopped, move it back as the
customer's own user, with the `client.properties` the console's Connect page
downloads (on kind, `just kafka-client c-7f3k2q` opens a shell with it at
`/config/client.properties`):

```bash
kafka-consumer-groups.sh --bootstrap-server bootstrap.c-7f3k2q.kafka.<domain>:9094 --command-config client.properties \
  --group billing --reset-offsets --from-file offsets.csv --dry-run
# Then again with --execute in place of --dry-run.
```

Kafka refuses while the group has members, as the console does. Messages
the group had read again or skipped once its consumers started cannot be
taken back; the timeline shows when they started.

## A broker is down

**Signs:** `KafkaBrokersDown` pages once a production or `dev-ha` cluster has
had fewer active brokers than its three for five minutes; `KafkaReady` turns
false; the cluster's under-replicated partitions rise; a broker pod is not
ready or restarts.

If every broker pod runs and is ready, the broker is not down but cut off
from the others: see [A broker is cut off from the others](#a-broker-is-cut-off-from-the-others).

On a production or `dev-ha` cluster, one broker down does not stop the
customer: every partition has three copies, two of which must be in sync, so
the other two brokers take over its partitions' leadership and keep
accepting writes. A `dev` cluster has one broker and is down until it is
back.

1. Find the broker and why it is down:

   ```bash
   kubectl -n customer-c-7f3k2q get pods -o wide
   kubectl -n customer-c-7f3k2q describe pod c-7f3k2q-dual-role-1
   kubectl -n customer-c-7f3k2q logs c-7f3k2q-dual-role-1 --previous
   ```

2. Act on the cause:
   - **Pending:** its node is gone or full. A broker's volume lives in one
     zone, so the pod can only run there; EKS Auto Mode starts a node for
     it in that zone. Wait for the node, and if none comes, see
     [Replacing a node](#replacing-a-node).
   - **Crash loop, disk full:** the broker keeps a day of each topic locally
     and the rest in tiered storage. Check that tiered storage keeps up (the
     `remotecopylag` metrics, and the brokers' logs for S3 errors) before
     anything else. Do not delete data from the volume.
   - **Crash loop, other errors:** read the log; Strimzi restarts the pod.
3. Never delete a broker's PersistentVolumeClaim: it holds the broker's data
   and its KRaft metadata.
4. Once the broker is back, check that it caught up: no under-replicated
   partitions, and `KafkaReady` true again.

## A broker is cut off from the others

**Signs:** `KafkaBrokersDown` pages while the broker's pod runs and is ready;
the cluster's under-replicated partitions rise; the active controller counts
a fenced broker; customers' clients stall on some partitions, with
timeouts, while the others work.

A broker that loses the network to the other brokers, but not to clients,
is fenced by the controllers within about a minute, and the partitions it
led get new leaders on the others. It does not know: it keeps serving as
the leader it last was. Clients that ask it stall on those partitions,
producers with timeouts and consumers with nothing new, until they refresh
their metadata from another broker, which can take up to
`metadata.max.age.ms` (5 minutes by default). Nothing is lost: what it
accepted without its followers was never acknowledged with `acks=all`.

1. Confirm it is cut off rather than down: its pod is ready, but the active
   controller counts a fenced broker. In VictoriaMetrics, the active
   controller's count (the others keep what they last knew, the cut-off one
   too):

   ```promql
   sum(kafka_controller_kafkacontroller_fencedbrokercount{tenant="c-7f3k2q"}
     * on (tenant, node_id) kafka_controller_kafkacontroller_activecontrollercount{tenant="c-7f3k2q"})
   ```

   Find which broker: each node reports the active brokers it knows, and
   the cut-off one, which hears from nobody, still reports more than the
   others do:

   ```promql
   kafka_controller_kafkacontroller_activebrokercount{tenant="c-7f3k2q"}
   ```

2. Restart the broker, so that clients stop asking it and it catches up
   once the network is back: `kubectl -n customer-c-7f3k2q delete pod
   c-7f3k2q-dual-role-1`.
3. Find the network fault between its node and the others' (security
   groups, network policies, the node's network); on EKS, AWS Health for
   the zone.

The chaos test cuts a broker off on kind and checks that every message
arrives exactly once once it is back ([Chaos tests](#chaos-tests)).

## An availability zone is down

**Signs:** the brokers, nodes and load balancer targets of one zone stop
answering; several customers' clusters lose one broker each at once.

Production and `dev-ha` clusters are built to ride it out: one broker per
zone, every partition with a copy in each zone (Kafka's rack awareness), and
two copies in sync needed for writes. With one zone gone, the other two
brokers lead every partition, producers with Kafka's default retries resend
what was in flight without losing or duplicating messages, and consumers
carry on. The failover test (`hack/failover-test.sh`) checks exactly this on
kind, by freezing one zone's node under load for a minute.

1. Confirm it is the zone, not one node: the AWS Health Dashboard, and
   `kubectl get nodes -L topology.k8s.aws/zone-id`.
2. Check the clusters keep writing: no offline partitions and no
   under-min-ISR partitions on any customer. Under-replicated partitions are
   expected until the zone is back.
3. Leave the brokers of the lost zone where they are. Their volumes cannot
   move to another zone, and the spread constraint keeps a third broker from
   starting in one of the remaining zones; they come back with the zone.
4. Customers whose clients set a small `retries`, against
   [connecting.md](../site/content/docs/connecting.md), see failed sends; point them to the
   guide.
5. When the zone is back, the brokers rejoin and catch up. Check that every
   cluster is `Ready` with no under-replicated partitions.

`dev` clusters run in one zone and are down for as long as it is.

## Replacing a node

Each customer's brokers run on nodes of their own, from the customer's EKS
Auto Mode NodePool `customer-c-7f3k2q`, one broker per node. Auto Mode
replaces those nodes itself:

- when they reach the end of their life (`expireAfter`, 21 days);
- when they drift from the NodeClass, only between 06:00 and 10:00 UTC; and
- one node per customer at a time.

Replacing a node evicts its broker. Strimzi Drain Cleaner refuses that
eviction and asks the Strimzi operator to restart the broker instead, which
it does only when every partition keeps enough copies in sync without it, so
a replacement never stops writes. The failover
test checks this path too. A node waits up to 24 hours for its broker to
move (`terminationGracePeriod`).

To replace a node by hand, for example one that misbehaves, delete its
NodeClaim and let Auto Mode do the rest:

```bash
kubectl get nodeclaims -l karpenter.sh/nodepool=customer-c-7f3k2q
kubectl delete nodeclaim <name>
```

Then watch the broker restart on the new node and the cluster return to
`Ready`. Do not delete the broker's pod or volume yourself, and replace one
node at a time.

## Certificates

Three kinds of certificate are involved; all renew themselves.

- **The customers' listener certificate** (`external-listener` in the
  customer's namespace, Secret `external-listener-tls`): issued by
  cert-manager from Let's Encrypt in prod (`letsencrypt-staging` in dev,
  the local CA on kind) for `*.c-7f3k2q.<Kafka domain>`. cert-manager renews
  it when a third of its lifetime is left, and the Strimzi operator rolls the
  brokers onto the new one, one at a time. Clients trust Let's Encrypt, so
  nothing changes for them. If renewal fails, the `Certificate` says why:

  ```bash
  kubectl -n customer-c-7f3k2q describe certificate external-listener
  kubectl -n customer-c-7f3k2q get certificaterequests,orders,challenges
  ```

  The usual cause is the DNS challenge: cert-manager's Pod Identity role
  may only change the `kafka.*` hosted zones.
  `ListenerCertificateExpiring` warns when one has less than 14 days left,
  which means renewal has been failing for weeks: cert-manager exports when
  each certificate expires, and VictoriaMetrics scrapes it.
- **Strimzi's cluster and clients CAs**, inside each customer's cluster, for
  the brokers' internal listener and the platform's mTLS users
  (`changeport-agent`, `changeport-console`): Strimzi's defaults, renewed
  automatically with rolling restarts before they expire. Customers never
  see them. The console re-reads its user certificate and the cluster CA
  every five minutes, and the agent re-reads its certificate on every
  connection; after a cluster CA renewal, the agent fails its health check
  within five minutes and Kubernetes restarts it with the new CA.
- **The local CA on kind**, valid for ten years.

The `letsencrypt` and `letsencrypt-staging` ClusterIssuers, and external-dns,
come with the domain and the EKS environments (CHA-8, CHA-24).

## Email

The console and the provisioner email about trials (`internal/mail`), each
message in plain language as text with a small HTML version: operators hear
of every new trial request, and requesters of the decision, of their
trial ending in three days and of its end. Where email goes is set in the
ConfigMap `changeport-mail` in the `changeport` namespace:

| Key | What |
| --- | --- |
| `CHANGEPORT_MAIL` | `smtp://host:port`, or `ses` for Amazon SES in the environment's region; empty for no email |
| `CHANGEPORT_MAIL_FROM` | The address email comes from, and replies go to |
| `CHANGEPORT_OPERATOR_EMAILS` | Who hears of new trial requests, comma-separated |
| `CHANGEPORT_CONSOLE_URL` | Where the provisioner's emails link |
| `CHANGEPORT_SUPPORT_EMAIL` | The address the console's help menu offers customers for support; without it, it offers none |
| `CHANGEPORT_DOCS_URL` | Where the customer docs are, such as `https://<domain>/docs`, which the console's diagnoses, alerts and warnings and customers' alert notifications link; without it, nothing links them ([site.md](site.md#the-customer-docs)) |

Without the ConfigMap no email is sent, and the logs say so (`mail is off`).
A send is tried four times; every attempt that succeeds or finally fails is
in the audit log by template and recipients only, never what it said:

```bash
kubectl -n changeport logs deployment/changeport-console | grep -E 'mail (sent|not sent)'
kubectl -n changeport logs deployment/changeport-provisioner | grep -E 'mail (sent|not sent)'
```

A trial's warning is recorded only once it was sent, so the provisioner
tries a failed one again; the console's emails follow what users did, which
stands even when the email fails. On kind, email goes to Mailpit, which
keeps it:

```bash
kubectl -n mail port-forward svc/mailpit 8025:http   # then open http://localhost:8025
```

The AWS environments send through Amazon SES, once the domain,
`changeport.app`, has its SES identity, whose records go in its zone on
Cloudflare (terraform/README.md, Domain and DNS).

## Alerting

vmalert (`deploy/base/alerting`) evaluates the rules of
`deploy/base/alerting/rules` every 30 seconds against VictoriaMetrics, and
writes their state back to it, so that a restart resumes the alerts that
were pending. Every alert says whom it is for: `audience: operator`, or
`audience: customer` for the alerts about customers' own applications
([alerts.md](alerts.md)). The operators' alerts about a cluster's health
say `scope: cluster`, which the fleet view counts in the cluster's state,
and those about the platform itself `scope: platform`; `internal/alerts`
checks both. Alertmanager routes what fires:

- **Pages** (`audience: operator`, `severity: page`), for what hurts
  customers now, go to PagerDuty and to Slack.
- **Warnings** (`audience: operator`, `severity: warn`), to act on within
  hours, go to Slack.
- **Customers' alerts** go to the receivers each customer chose, if any,
  and show in the console; nothing else of theirs goes anywhere.
- **The Watchdog** always fires, every minute, to a dead man's switch,
  which raises its own alarm once it stops hearing from it: vmalert,
  Alertmanager or VictoriaMetrics is down, or the network to the receivers.
- A page about a cluster silences the warnings it explains: its
  under-replicated partitions and its scrape targets down.

The receivers' secrets are the Secret `alertmanager-receivers` in the
`metrics` namespace, out of the repository. Write it from `.env`
(`ALERTMANAGER_DEV_SLACK_API_URL`, `ALERTMANAGER_DEV_PAGERDUTY_ROUTING_KEY`
and `ALERTMANAGER_DEV_WATCHDOG_URL`, and the same with `PROD`; see
`.env.sample`) with:

```bash
just alerting-config dev
CONFIRM=prod just alerting-config prod
```

Alertmanager reads them each time it sends, so nothing restarts.

Alertmanager runs the configuration the provisioner writes, the Secret
`alertmanager-generated` in `metrics`: the ConfigMap `alertmanager-config`
(`deploy/base/alerting/alertmanager.yaml`, the operators' routes) with a
route per customer that has receivers. Its `config-reloader` sidecar reloads
Alertmanager within about a minute of a change, once Kubernetes has updated
the mounted files. Should the provisioner be down, Alertmanager keeps the
configuration it has; until the provisioner has written one, it runs the
ConfigMap. To see what it runs:

```bash
kubectl -n metrics get secret alertmanager-generated -o jsonpath='{.data.alertmanager\.yaml}' | base64 -d
kubectl -n metrics logs deploy/alertmanager -c config-reloader
```

The configuration holds the customers' receivers' secrets, which is why it
is a Secret: only the provisioner and Alertmanager read it. Alertmanager's
NetworkPolicy lets it reach only DNS and the internet, whatever a customer's
webhook points at.

On kind, everything goes to the alert receiver of
`deploy/overlays/kind/alert-receiver.yaml`, which prints each alert:
`kubectl -n metrics logs deploy/alert-receiver`. To see what fires, or to
silence an alert during planned work:

```bash
kubectl -n metrics port-forward svc/alertmanager 9093   # http://localhost:9093
kubectl -n metrics port-forward svc/vmalert 8880        # http://localhost:8880
```

`hack/alerting-test.sh` (in the `failover` suite) freezes a broker of a
three-broker customer on kind and waits for the page, then for it to
resolve; `just alerting-check` validates the rules and Alertmanager's
configuration.

## Chaos tests

`hack/chaos-test.sh` (the `chaos` suite of `hack/e2e.sh`, its own CI job)
disrupts a three-broker customer on kind under load, with every message
checked to arrive exactly once, and checks what the entries here say:

| Disruption | What the test checks | Entry |
| --- | --- | --- |
| The active KRaft controller crashes | Another controller takes over within a minute; clients keep working; `KafkaNoActiveController` does not fire | [No active controller](#no-active-controller) |
| The active controller's broker is cut off from the others for 90 seconds, not from clients, while Strimzi checks the cluster | Strimzi restarts no other broker; the console's health counts 2 active brokers and 1 fenced; `KafkaBrokersDown` matches; clients may stall on its partitions; it catches up once back | [A broker is cut off from the others](#a-broker-is-cut-off-from-the-others) |
| The Kafka agent is down while a topic is created | It tiers the topic once it is back | [The Kafka agent is not reconciling](#the-kafka-agent-is-not-reconciling) |
| The provisioning controller restarts while it creates and while it deletes a customer | Both finish | [A customer is not ready](#a-customer-is-not-ready) |
| The Strimzi operator restarts during a rolling restart | It finishes the roll | [Upgrading Strimzi](#upgrading-strimzi) |
| Tiered storage's object store is down | `TieredStorageCopyErrors` matches; clients work on; the brokers copy what they kept once it is back | [Tiered storage falls behind](#tiered-storage-falls-behind) |

Alerts are checked as matching (pending or firing in vmalert) rather than
waited on for their full duration; `hack/alerting-test.sh` checks the whole
way to a page once. After each disruption of the customer's cluster its
alerts must be quiet again. Not tested yet: a full volume, as kind's volumes
enforce no size and report no stats, which waits for the EKS dev
environment (CHA-25); an object store that is slow rather than down; and the
diagnoses, which are about customers' clients rather than the cluster,
during a disruption.

## Partitions are not in sync

Alerts: `KafkaOfflinePartitions` and `KafkaUnderMinISRPartitions` page,
`KafkaUnderReplicatedPartitions` warns.

- **Offline partitions** have no leader: nobody can write or read them.
  All their replicas' brokers are down, or their only in-sync replica's.
- **Under min.insync.replicas,** fewer replicas are in sync than the topic
  needs: producers with `acks=all` fail. On a production cluster, two of
  three brokers are down or behind.
- **Under-replicated** partitions have a follower that is behind, usually
  while a broker restarts or catches up after one was down.

1. Find which brokers are down or behind: [A broker is down](#a-broker-is-down),
   and [An availability zone is down](#an-availability-zone-is-down) when
   all of a zone's are.
2. Brokers that run but stay behind: check their volumes
   ([A broker's volume fills up](#a-brokers-volume-fills-up)), their CPU
   (`kubectl -n customer-c-7f3k2q top pods`) and the network between zones.
3. Do not move partitions by hand while brokers come back: they catch up by
   themselves.

## No active controller

Alert: `KafkaNoActiveController`.

The cluster's KRaft controllers have no leader, or no broker reports
metrics at all. Without an active controller, nothing changes in the
cluster: no topics, no new leaders, and brokers that restart cannot rejoin.
A production cluster's three nodes are each a controller, so this takes two
of them down.

1. Check the pods and the Kafka resource:

   ```bash
   kubectl -n customer-c-7f3k2q get pods -o wide
   kubectl -n customer-c-7f3k2q get kafka c-7f3k2q -o jsonpath='{.status.conditions}'
   ```

2. Pods that run but report nothing: check that VictoriaMetrics scrapes
   them ([A scrape target is down](#a-scrape-target-is-down)).
3. Otherwise bring the nodes back as in [A broker is down](#a-broker-is-down);
   the controllers elect a leader once a majority is back.

## A customer is not ready

Alert: `CustomerNotReady`.

The provisioning controller has not seen the customer's cluster ready for a
quarter of an hour: it is stuck being created, or one of its parts broke.
The `Customer`'s Ready condition names the part it waits for, as the
operator console shows it ([Where to look](#where-to-look)):

- `CertificatePending`: see [Certificates](#certificates).
- `KafkaPending`: the brokers; see [A broker is down](#a-broker-is-down).
- `UsersPending`: the Strimzi User Operator; its logs are in the entity
  operator pod.
- `AgentPending`: [The Kafka agent is not reconciling](#the-kafka-agent-is-not-reconciling).
- `ProvisioningFailed` or `InvalidSpec`: the provisioner's logs.

## A trial is ending

Alert: `TrialEndingUndecided`.

The customer's trial ends in under two days, and nobody has extended it or
converted the customer; the customer was warned when three days were left.
At the end the provisioning controller deletes the Customer, which
deprovisions its cluster ([Trials](#trials)). Decide on the customer's page
in the operator console: extend the trial, or convert the customer. If it
should end, let it; the alert stops with the Customer.

## A broker's volume fills up

Alert: `KafkaVolumeNearlyFull`, from the kubelets' volume stats.

A broker keeps only recent data locally, a day per topic, and the rest in
tiered storage, so a volume that fills up usually means tiered storage
does not keep up, or a customer writes far more than their plan.

1. Check tiered storage first ([Tiered storage falls behind](#tiered-storage-falls-behind)).
2. Check what grew: the console's topic sizes, or
   `kafka_log_log_size` by topic in VictoriaMetrics.
3. Grow the volume if the customer outgrew it: production volumes can grow,
   not shrink. Never delete data from a broker's volume by hand.

## Tiered storage falls behind

Alerts: `TieredStorageCopyErrors`, `TieredStorageCopyLagGrowing`.

The brokers copy each closed segment to the platform's tiered storage
bucket, under the customer's prefix, and keep it locally until it is
copied. Copies that fail or fall behind fill the brokers' volumes.

1. Read the brokers' logs for the copy errors:

   ```bash
   kubectl -n customer-c-7f3k2q logs c-7f3k2q-dual-role-0 | grep -i -E 'remote|s3|RemoteLogManager'
   ```

2. Access denied: the brokers' Pod Identity association or role
   (`provisioner` associates them; the tiered storage isolation test checks
   the policy). Throttled or slow: S3 or the network.
3. Once copies succeed, the lag shrinks by itself.

## The Kafka agent is not reconciling

Alert: `KafkaAgentNotReconciling`.

The agent next to each cluster turns tiered storage on for new topics,
keeps client telemetry set up and measures consumer lag. While it does not
reconcile, new topics stay on the brokers only and lag goes stale.

```bash
kubectl -n customer-c-7f3k2q get pods -l app.kubernetes.io/name=changeport-agent
kubectl -n customer-c-7f3k2q logs deploy/changeport-agent
```

Usually it cannot reach or authenticate to the brokers, for example after a
cluster CA renewal before its restart ([Certificates](#certificates)), or
the cluster is down.

## Client telemetry reaches its limit

Alert: `ClientTelemetryNearLimit`.

The metrics customers' clients push (KIP-714) have a limit per broker,
2,000 series in 24 hours ([metrics-labels.md](metrics-labels.md)), so that a
customer with many short-lived clients cannot overload the metrics store.
Past it, new clients' series are dropped; the brokers' own are not. Only the
customer's clients count: the platform's, which connect with certificates,
are dropped at the scrape.

Usually a customer runs many clients that restart often, each with a new
instance ID. Tell them, and raise the job's `series_limit` in
`deploy/base/victoria-metrics/scrape.yaml` if their usage is legitimate.

## A scrape target is down

Alert: `ScrapeTargetDown`.

VictoriaMetrics cannot scrape a broker, an agent, a Kafka Connect worker,
the provisioner, cert-manager or a kubelet for 10 minutes, so its metrics
and the alerts on them are missing.

1. Is the pod down? Then it is the problem itself, such as
   [A broker is down](#a-broker-is-down).
2. Otherwise check what VictoriaMetrics says about the target:

   ```bash
   kubectl -n metrics port-forward svc/victoria-metrics 8428   # http://localhost:8428/targets
   ```

   A NetworkPolicy that blocks the metrics port, or a changed port, are the
   usual causes.

## Rotating a customer's password

Each customer connects as its Kafka user `admin`, with a password the Strimzi
User Operator generated and keeps in the Secret `admin` of the customer's
namespace. Rotate it when the customer asks or the password may have leaked.

The new password takes effect at once and the old one stops working at once,
so clients that still use it fail to connect until they have the new one.
Agree a time with the customer first.

1. Delete the Secret; the User Operator generates a new password within
   seconds:

   ```bash
   kubectl -n customer-c-7f3k2q delete secret admin
   kubectl -n customer-c-7f3k2q get secret admin
   ```

2. The customer downloads `client.properties` again in the console, or you
   send them `provisioner credentials -customer c-7f3k2q -platform eks-prod`
   through a secure channel, and they roll it out to their applications.

There is no overlap between the old and the new password. For rotations
without downtime, customers would need a second user to switch to, which
the platform does not offer yet.

The platform's own users (`changeport-agent`, `changeport-console`) use
certificates that Strimzi renews; they need no rotation.

## Upgrading Strimzi

The Strimzi version is pinned in five places, which change together:

- `deploy/upstream-files.txt`: the operator's manifest, by checksum;
- `hack/lib.sh` (`KIND_PRELOAD_IMAGES`): its image, for kind;
- `images/kafka/Dockerfile` (`STRIMZI_KAFKA_IMAGE`): the Kafka image of the
  new Strimzi release, which the Changeport Kafka image builds on, by
  digest;
- `images/connect/Dockerfile` (`STRIMZI_KAFKA_IMAGE`): the same image, which
  the Kafka Connect image builds on; and
- `internal/provisioning` if the new release changes the supported Kafka
  versions (see [Upgrading Kafka](#upgrading-kafka)).

1. Read the release's upgrade notes, change the pins, and run the whole
   suite on kind: `just dev-up e2e`. It must pass as it did before.
2. Merge. The image workflow publishes the new Kafka and Connect images and
   proposes them for EKS in a pull request; merge that too.
3. Apply to dev, then to prod:

   ```bash
   just platform-apply dev
   CONFIRM=prod just platform-apply prod
   ```

   The new operator rolls every customer's brokers onto its images, one
   broker at a time per cluster. Watch each cluster return to `Ready`
   before moving on to prod.

## Upgrading Kafka

`internal/provisioning` pins the Kafka version (`KafkaVersion`) and the KRaft
metadata version (`MetadataVersion`), and the Strimzi Kafka image in
`images/kafka/Dockerfile` must be the one for that version. The provisioning
controller re-applies the template to every customer within ten minutes of
a change, and Strimzi rolls each cluster's brokers one at a time.

The metadata version can never go back down, so upgrade in two steps:

1. **The Kafka version alone.** Change `KafkaVersion` and the Kafka image,
   keep `MetadataVersion`, run `just dev-up e2e`, merge, and merge the image
   pull request. Once the new provisioner runs on EKS, every cluster rolls
   onto the new version; wait until all are `Ready`, and the fleet view
   shows none running another version than the platform's. Until the next step,
   this can be undone by changing the version back.
2. **The metadata version**, once the new version has run for a while:
   change `MetadataVersion`, test, merge and deploy the same way. From now
   on the clusters cannot go back to the earlier version.

## Upgrading Debezium

`images/connect/Dockerfile` pins Debezium's Postgres connector
(`DEBEZIUM_VERSION`) and Apicurio's converter (`APICURIO_VERSION`), each
archive by its SHA-256. Every source topic's envelope refers to Debezium's
own records, `io.debezium.connector.postgresql.Source` and `event.block`,
one registry subject each per customer ([cdc.md](cdc.md#schema-changes)).
Only a new Connect image changes them, and then for every source of every
customer at once. The registry's compatibility stays `NONE`, so nothing
stops a change customers' consumers can't read but the check below.

1. **Read the release notes** of each Debezium version since the current
   one: changes to the `source` block, to the connector options the
   template sets (`internal/provisioning/templates`), and the Kafka version
   the release is built against, which must be the one Strimzi runs here
   (the Dockerfile's comment says which; see
   [Upgrading Kafka](#upgrading-kafka)).
2. **Change the pins:** the version, and the SHA-256 of the archive. Maven
   Central publishes its SHA-1 only: download the archive, check its SHA-1,
   and take its SHA-256 with `shasum -a 256`. Do the same for the two
   `-sources.jar` archives that our patch of Debezium changes
   ([cdc.md](cdc.md#large-values-that-postgres-does-not-send)). Then
   `just connect-image connect-image-test`. The build fails if
   `images/connect/debezium/unavailable-values.patch` no longer applies: look
   at whether the new version names the values Postgres does not send and
   keeps a copied row's. If it does, drop the patch or the part it covers;
   otherwise make the same changes to the new sources. `just cdc-test` shows
   whether both still work. If Apicurio's converter has time limits of its own
   by then ([cdc.md](cdc.md#schema-registry)), drop our resolver.
3. **Run the check:** `just dev-up debezium-upgrade-test`. It builds the
   Connect image of `origin/main` on the new Strimzi Kafka image, so that
   only Debezium and Apicurio differ, streams a source of the demo customer
   on it, rolls the Connect workers onto the new image, and streams on. The
   source's table has a column of each common Postgres type. It fails
   unless the schemas each image wrote a row with stay compatible both ways
   and mean the same: the envelope and Debezium's records, each column's
   type as Debezium maps it, and the key, which must not change at all, as
   a new key moves every row to another partition. It prints what changed
   in plain words, such as a field the `source` block gains. CI runs it for
   every change to `images/connect`.
   If it fails, don't upgrade: find what changed in the release notes, and
   wait for a release that keeps it compatible, or ask Debezium.
4. **Tell customers** what it printed, before the rollout: email it to the
   admins of every customer with a Postgres source. A field added to the
   `source` block needs nothing from them, but apps that check fields
   strictly see it.
5. **Merge and deploy.** The image workflow publishes the new Connect image
   and proposes it for EKS; merge that too, then apply to dev, then prod.
   The provisioner gives every customer the new image, and Strimzi restarts
   each customer's one Connect worker, pausing its sources for a minute or
   two; they resume from their offsets, missing and repeating nothing. Watch
   each source return to Streaming.

## A Postgres source fails

Alerts: `PostgresSourceFailed`, `PostgresSourceTaskFailed`,
`PostgresSourceRetainedWALHigh`, `PostgresSourceSlotFilling`,
`PostgresSourceSlotNearLimit`, `PostgresSourcePausedLong`. The customers set
the thresholds of their own (`PostgresSourceRetainedWALHigh`,
`PostgresSourceSlotFilling` and `PostgresSourceBehind`) on the console's
Alerts page; the operators' are fixed.

A source that does not stream keeps its replication slot, and the slot keeps
every change since in the customer's database: its WAL grows on the
database's disk until the source runs again, or, with
`max_slot_wal_keep_size`, until the database invalidates the slot. So a
failed or long-paused source is urgent for the customer even when nobody
reads its topics.

1. **Read what the source says.** Its status explains the common failures
   in plain language, as the console's source page shows it ([Where to
   look](#where-to-look)). The usual causes, and what fixes them:

   | The status says | Fix |
   | --- | --- |
   | The password is wrong, or the role does not exist | The customer gives the source a new password in the console (New password), which it uses once it logs in |
   | The database refused the connection, or does not answer | [A source's database is unreachable](#a-sources-database-is-unreachable) |
   | The publication does not exist, or does not publish a table | The customer runs the SQL the console shows for the source's tables again |
   | The certificate is not trusted, or is for another name | The customer's database changed certificates or its name. An operator sets the new CA or host in the source's `spec.connection` (`kubectl -n customer-c-7f3k2q edit postgressource shop`); the controller hands the CA to the connector, which uses it when it connects again |
   | The database lost the replication slot | [A lost replication slot](#a-lost-replication-slot) |

   Otherwise the connector's own error is in the `KafkaConnector`'s status
   and the Kafka Connect worker's log.

2. **Let it restart, or restart it.** Strimzi restarts a failed connector
   by itself, more and more slowly. Once the cause is fixed, restart it at
   once with:

   ```bash
   kubectl -n customer-c-7f3k2q annotate kafkaconnector shop-x1y2z3 strimzi.io/restart=true
   ```

3. **A source that runs but falls behind**: see
   [A Postgres source falls behind](#a-postgres-source-falls-behind).

4. **WAL close to the limit** (`PostgresSourceSlotNearLimit`, and the
   customer's `PostgresSourceSlotFilling` before it): the database
   invalidates the slot once it keeps `max_slot_wal_keep_size` of WAL, after
   which the source needs a new slot and copies its tables again. Fix the
   cause within the hour, or ask the customer to raise the limit for now.
   Without a limit (`PostgresSourceRetainedWALHigh`), the WAL fills the
   database's disk instead; the customer should set one.

## A Postgres source falls behind

Alerts: `PostgresSourceConnectorBehind` (an hour behind, for operators),
`PostgresSourceBehind` (the customer's threshold).

The source runs, but has not read everything its database wrote: the
database writes changes faster than the connector reads them, and its slot
keeps the difference as WAL. `PostgresSourceBehind` alone, without
`PostgresSourceConnectorBehind`, may also be a source that reads nothing:
its status then says since when (`status.slot.behindSince`), and Debezium's
metrics are missing; see [A Postgres source stalls](#a-postgres-source-stalls).

1. A large batch in the customer's database is the usual cause, and the
   source catches up once it is done; `debezium_streaming_millisecondsbehindsource`
   falls again.
2. Otherwise check the Kafka Connect worker
   (`kubectl -n customer-c-7f3k2q top pod changeport-connect-connect-0`): a
   worker at its CPU or memory limit needs more. Then the brokers' health;
   `debezium_streaming_queueremainingcapacity` near 0 means Kafka is the
   bottleneck.

## A Postgres source stalls

Alerts: `PostgresSourceConnectorStalled` (for operators),
`PostgresSourceStalled` (for the customer).

For about 35 minutes the source has written nothing to Kafka, not even the
heartbeat it writes every 10 seconds, while its slot keeps more and more WAL,
and nothing reports a failure: Connect says the connector and its task
run, and the source's phase stays Streaming. Debezium's own metrics go with
its task; the slot's readings come from the source controller, through the
database, and go on, so `PostgresSourceBehind` fires long before, unless the
customer turned it off.

1. **Read the connector's log.** A connector that cannot reach its database
   retries without end, which the worker's log shows:

   ```bash
   kubectl -n customer-c-7f3k2q logs changeport-connect-connect-0 --since=1h | grep shop- | grep -E 'ERROR|WARN|Retry'
   ```

2. **The database refuses its replication connection** (`must be superuser
   or replication role`, `no pg_hba.conf entry`, a timeout): the role lost
   its `REPLICATION` attribute, or a firewall or `pg_hba.conf` change lets
   the controller's queries in but no longer the replication connection.
   Ask the customer to check them; the source reads again once it connects,
   on its next try.
3. **Nothing in the log:** restart the connector, and if it stays stalled,
   the worker:

   ```bash
   kubectl -n customer-c-7f3k2q annotate kafkaconnector shop-x1y2z3 strimzi.io/restart=true
   kubectl -n customer-c-7f3k2q delete pod changeport-connect-connect-0
   ```

## A hanging transaction

Alerts: `KafkaConnectTransactionHanging` (page),
`KafkaConnectTransactionEnded` and `KafkaConnectTransactionsUnchecked`
(warn).

A transaction hangs when a partition it wrote to never gets the marker
that ends it, while its coordinator has it ended, as after a broker crash
lost the marker ([cdc.md](cdc.md#hanging-transactions)). Kafka never ends
it by itself. On Kafka Connect's offsets topic it keeps the worker from
starting any connector: the sources stay Pending ("The connector is
starting.") or stop streaming, and the worker's thread dump shows
`KafkaOffsetBackingStore.start` waiting in `KafkaBasedLog.readToLogEnd`. On
a source's topic, read_committed consumers, the Snowflake sink among them,
read nothing past it.

The transactions controller ends such a transaction on any topic Kafka
Connect writes about 2 minutes after it hangs, records it on the timeline,
and counts it. It leaves two kinds to an operator, which page: one on a
source's topic or notifications whose coordinator no longer says how it
ended, and one of a producer no coordinator lists.

1. **`KafkaConnectTransactionEnded`: find out how the marker was lost.**
   The customer's sources stalled for those minutes and recovered by
   themselves. The timeline says which partition and producer; look at the
   brokers' restarts just before it (a crash, a volume problem) in their
   logs, and keep what you find, as a lost marker is a Kafka bug or a lost
   write worth reporting upstream.
2. **`KafkaConnectTransactionHanging` or `KafkaConnectTransactionsUnchecked`:
   read why the controller does not.** Its log names the customer, and the
   error or the transaction it leaves to you ("needs an operator"):

   ```bash
   kubectl -n changeport logs deploy/changeport-provisioner --since=1h | grep -i transaction
   ```

   A KafkaUser `changeport-transactions` that is not Ready, or a broker
   that does not answer, are the usual causes of errors; the controller
   ends the transaction once they are fixed. A transaction it leaves to
   you needs step 3.
3. **End it by hand**, if the controller still cannot, with
   `kafka-transactions.sh` as `changeport-transactions`, from the Connect
   worker's pod. `describe-producers` shows the partition the controller's
   log names, with the start offset of the transaction open there
   (`find-hanging` only lists transactions open for 15 minutes); `abort`
   ends it:

   ```bash
   ns=customer-c-7f3k2q
   kubectl -n $ns get secret changeport-transactions -o jsonpath='{.data.user\.p12}' | base64 -d |
     kubectl -n $ns exec -i changeport-connect-connect-0 -- bash -c 'cat > /tmp/transactions.p12'
   kubectl -n $ns exec changeport-connect-connect-0 -- bash -c "cat > /tmp/transactions.properties <<PROPS
   security.protocol=SSL
   ssl.keystore.type=PKCS12
   ssl.keystore.location=/tmp/transactions.p12
   ssl.keystore.password=$(kubectl -n $ns get secret changeport-transactions -o jsonpath='{.data.user\.password}' | base64 -d)
   ssl.truststore.type=PKCS12
   ssl.truststore.location=/mnt/cluster-ca/ca.p12
   ssl.truststore.password=\$(cat /mnt/cluster-ca/ca.password)
   PROPS"
   kafka() { kubectl -n $ns exec changeport-connect-connect-0 -- /opt/kafka/bin/kafka-transactions.sh \
     --bootstrap-server ${ns#customer-}-kafka-bootstrap:9093 --command-config /tmp/transactions.properties "$@"; }
   kafka describe-producers --topic shop.public.orders --partition 0
   kafka abort --topic shop.public.orders --partition 0 --start-offset 262598
   ```

   Aborting a transaction its coordinator committed drops its records from
   that partition: on the offsets topic, the task then reads from the
   offsets before it and writes its records again. On a source's topic,
   the source skips them, as its offsets went on, and on its
   notifications, a snapshot may never be seen to complete. After aborting
   one there, copy the source's tables again, so that the rows it skipped
   come back as their current values, and a new snapshot reports its
   progress:

   ```bash
   kubectl -n $ns annotate postgressource shop changeport.io/resnapshot="$(date -u +%FT%TZ)" --overwrite
   ```

## A source's database is unreachable

Alert: `PostgresSourceDatabaseUnreachable`.

The source controller reads each source's slot every 15 seconds; when it cannot
reach the database, it keeps the last reading, and nobody sees the WAL grow.
The connector usually fails too.

1. Find what the controller and the connector say:

   ```bash
   kubectl -n changeport logs deploy/changeport-provisioner | grep 'source=shop'
   kubectl -n customer-c-7f3k2q get postgressource shop -o jsonpath='{.status.conditions[?(@.type=="Ready")].message}{"\n"}'
   ```

2. The usual causes, all on the customer's side: the database is down, its
   firewall or security group no longer lets Changeport's addresses in (the
   console lists them; they are the NAT gateways' `nat_public_ips`), its
   `pg_hba.conf` no longer lets the role in over TLS, or its host name
   changed. Ask the customer to check them in that order.
3. Meanwhile the customer can watch their slot themselves:

   ```sql
   SELECT slot_name, active, wal_status,
          pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained
   FROM pg_replication_slots WHERE slot_name LIKE 'changeport\_%';
   ```

## A replication slot left behind

Alert: `PostgresSourceSlotNotDropped`.

Changeport drops a source's slot when the source is deleted, as the source's
role. A slot left behind keeps WAL in the customer's database for ever, so
it must go.

- **A deleted source waits for its slot** (`Deleting` for 30 minutes): the
  database cannot be reached, and the source's status, like its page in the
  console, shows the SQL that drops the slot. Once the customer has run it,
  they confirm with "I dropped the slot" in the console, and the source goes;
  an operator can confirm for them, once they have said so:

  ```bash
  kubectl -n customer-c-7f3k2q annotate postgressource shop changeport.io/slot-dropped=true
  ```

  A deprovisioned customer's namespace waits for its sources the same way.
- **A slot without a source,** such as one a customer confirmed without
  dropping: Changeport no longer knows of it. Slots and roles are named
  `changeport_<source>_<id>`, as the console shows each source's role. Ask
  the customer to list them with the query in [A source's database is
  unreachable](#a-sources-database-is-unreachable), and to drop each
  inactive one that belongs to no source in the console:

  ```sql
  SELECT pg_drop_replication_slot('changeport_shop_x1y2z3');
  ```

## A lost replication slot

Alerts: `PostgresSourceSlotLost`, then `PostgresSourceFailed`.

The database invalidated the source's slot, as it held back more WAL than
`max_slot_wal_keep_size` allows: the source was paused, failed or behind for
too long. Debezium cannot read the changes since, so the source needs a new
slot and a new copy of its tables. Tell the customer what that means: every
row arrives again, and rows deleted while the slot was lost were never
deleted from the topics, so consumers that keep a copy of the tables keep
those rows. Find and fix why the source fell behind first ([A Postgres
source fails](#a-postgres-source-fails)).

`hack/cdc-recovery-test.sh` (in the `cdc` suite) loses a slot on kind and
recovers it with these steps:

1. Pause the source, in the console or with:

   ```bash
   kubectl -n customer-c-7f3k2q patch postgressource shop --type merge -p '{"spec":{"state":"Stopped"}}'
   kubectl -n customer-c-7f3k2q get postgressource shop -o jsonpath='{.status.conditions[?(@.type=="Ready")].reason}{"\n"}'   # Stopped
   ```

   Wait for the reason `Stopped`; the console's badge then says Paused rather
   than Pausing. `Stopping` means the connector still holds the slot, and the
   database refuses to drop a slot in use.

2. The customer drops the lost slot:

   ```sql
   SELECT pg_drop_replication_slot('changeport_shop_x1y2z3');
   ```

3. Reset the stopped connector's offsets, so that it starts afresh from a new
   slot. Strimzi takes the annotation off once it is done:

   ```bash
   kubectl -n customer-c-7f3k2q annotate kafkaconnector shop-x1y2z3 strimzi.io/connector-offsets=reset
   kubectl -n customer-c-7f3k2q get kafkaconnector shop-x1y2z3 -o jsonpath='{.metadata.annotations}{"\n"}'
   ```

4. Ask for a new copy of every table; each new value of the annotation asks
   once:

   ```bash
   kubectl -n customer-c-7f3k2q annotate postgressource shop changeport.io/resnapshot="$(date -u +%FT%TZ)" --overwrite
   ```

5. Resume the source, in the console or by patching its state back to
   `Running`. The connector creates a new slot and streams from now on, and
   the source copies its tables one at a time, as its page shows.


## A Snowflake sink is down

Alert: `SnowflakeSinkDown`.

The customer has a destination the sink should land
(`changeport_destination_lands` is 1), but no pod of the sink has answered
VictoriaMetrics for 15 minutes. Nothing lands meanwhile; the changes wait in
Kafka for as long as their topics keep them, after which a table needs a
resync ([snowflake.md](snowflake.md#resyncing-a-table)).

1. **Find the pod**, and why it does not run:

   ```bash
   kubectl -n customer-c-7f3k2q get deploy,pods -l app.kubernetes.io/name=changeport-sink
   kubectl -n customer-c-7f3k2q describe pod -l app.kubernetes.io/name=changeport-sink
   ```

2. **No pod:** the provisioner renders the sink only while the customer has
   destinations; its log says why it could not apply the template
   ([Where to look](#where-to-look)).
3. **A pod that cannot be scheduled or pull its image:** the events of
   `describe` say which; the image is in the `changeport/sink` repository
   of the environment's ECR.
4. **A pod that starts and dies:** see
   [A Snowflake sink restarts](#a-snowflake-sink-restarts).

## A Snowflake sink restarts

Alert: `SnowflakeSinkRestarting`.

The sink restarted three times or more in an hour. Each restart begins every
destination's catch-up again, which lands nothing twice but repeats the
work, and the tables catch up later.

1. **Read why the last one ended:**

   ```bash
   kubectl -n customer-c-7f3k2q logs deploy/changeport-sink --previous | tail -50
   kubectl -n customer-c-7f3k2q get pod -l app.kubernetes.io/name=changeport-sink -o jsonpath='{.items[0].status.containerStatuses[0].lastState}{"\n"}'
   ```

2. **`OOMKilled`:** two tables catch up at once, each holding a batch of up
   to 64 MiB of changes, which takes several times that while it loads.
   Rows of very wide tables or large values take more; raise the sink's
   memory limit in the template for the customer.
3. **Its liveness check failed:** the sink reads the destinations every 15
   seconds, and is unhealthy when it has not for 150, as when it cannot
   reach the Kubernetes API. Its log says what failed.
4. **A panic:** the log has the stack; it is a bug to fix in `cmd/sink` or
   `internal/sink`.

## A Snowflake sink keeps failing

Alert: `SnowflakeSinkFailing`.

For longer than the destination's pace and 30 minutes, at least two
catch-ups in a row, a table's catch-ups have failed on errors the sink tries
again, rather than on anything the customer can fix (those stop the tables,
with what to do in their status, and fire the customer's
`SnowflakeTableStopped`). `changeport_sink_failures_total` counts them by
kind, and `changeport_sink_failing_since_timestamp_seconds` says since when.

1. **Read the errors:**

   ```bash
   kubectl -n customer-c-7f3k2q logs deploy/changeport-sink --since=30m | grep -E 'failed|WARN'
   ```

2. **Snowflake:** a statement that keeps failing on Snowflake's side, or a
   lock held by another session. The sink aborts the open transactions of
   the destination's user when it starts, which a killed sink can leave
   behind; restarting the sink does that again. Snowflake's status page
   says whether the region has trouble.
3. **Kafka or the schema registry:** the topic or the registry does not
   answer; check the customer's brokers and the registry pod.
4. **The network:** the sink's NetworkPolicy lets it reach Snowflake on 443
   and the OCSP responders on 80; a timeout to either shows in the log.

## A Snowflake destination falls behind

Alert: `SnowflakeDestinationFarBehind` (two hours past its pace, for
operators), `SnowflakeTableBehind` (the customer's threshold), and
`SnowflakeStreamBehind` (the customer's, for a streaming destination).

A table that is not stopped has not caught up with its topic for two hours
longer than the destination's pace, and changes wait for it, or what waits
is not known: the sink cannot keep up with its changes, or is stuck without
failing. If `changeport_consumergroup_lag_messages` of group
`changeport.sink.<destination>` has no recent measurement, check the
customer's Kafka agent too.

`SnowflakeStreamBehind` fires within 3 minutes, before any operators'
alert. Its `reason` says where to look: `destination` is this section, and
`source` is a Postgres source that is behind, failed, or
[whose database is unreachable](#a-sources-database-is-unreachable).

1. **See which table**, and how far behind each is, on the destination's
   page in the console, or in `changeport_sink_caught_up_timestamp_seconds`.
2. **Batches that take long:** `changeport_sink_batch_duration_seconds` by
   table. A suspended or small warehouse, or one busy with the customer's
   own queries, makes each MERGE slow; the customer can give the
   destination a larger warehouse. Two tables catch up at once, so one
   large table can hold the others up while it loads.
3. **Nothing moves, and nothing fails:** the sink may be stuck on a lock.
   Restart it, which aborts the open transactions of the destination's
   user:

   ```bash
   kubectl -n customer-c-7f3k2q rollout restart deploy/changeport-sink
   ```

## A Snowflake table's row counts differ

Alert: `SnowflakeRowsLostOrExtra` (for operators), and
`SnowflakeRowCountsDiffer` (the customer's, which fires at the same time).

The sink counted a table in Postgres and in Snowflake twice, and both times
Snowflake had fewer or more rows ([snowflake.md](snowflake.md#row-counts)).
No change of the table's partitions explains it. Either Changeport lost rows
or landed them twice, or somebody changed the warehouse table by hand. The
customer has been told, so answer them first, and do not ask them to resync
before the cause is known, unless they need the rows now: the copy the sink
saved keeps the evidence either way.

1. **See what differs:** the table's status has both counts, when they were
   taken, the ranges of keys that differ, and the copy's name.

   ```bash
   kubectl -n customer-c-7f3k2q get snowflakedestination warehouse -o json |
     jq '.status.tables[] | select(.rowCheck.result == "Differs") | {schema, name, rowCheck}'
   ```

2. **Did somebody change the table?** Ask the customer for the statements on
   it that Changeport's user did not run, from Snowflake's
   `ACCOUNT_USAGE.QUERY_HISTORY` (up to 45 minutes late), such as a `DELETE`,
   an `INSERT` or a restored table. That is the only cause that is not ours.
3. **Which rows:** in the ranges, compare the keys in Postgres with those in
   the saved copy. Only the customer can run that; rows too many have
   `_CHANGEPORT_OFFSET` and `_CHANGEPORT_SYNCED_AT`, which say which
   change landed them, and when.
4. **Follow one missing key** through the topic, which keeps its changes for
   the source's retention: is its change there
   ([cdc.md](cdc.md))? If it is, the sink lost it; if not, the source did.
   The sink's log says what it did at that time, with `destination` and
   `table`.
5. **Repair:** a resync from the destination's page replaces the table with
   what Postgres has, and the check after it ends both alerts. The copy
   stays for 14 days after the difference was found. Download what you need
   of it before then.

A difference of a whole partition's rows that alerted all the same is one
whose partition was dropped after the source copied the table and before the
destination was added: nothing had noted its partitions yet. A resync ends it.
