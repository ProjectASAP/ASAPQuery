---
status: accepted
area: data-plane
tracking_issue: 1318
---

# What AsapDB answers right after it starts

## TLDR

Right after AsapDB starts, it has only part of the samples that a query needs. Today, it
computes an answer from that part and returns it as a normal answer, also when the rest
was lost in a restart. Such an answer is wrong, and nothing says so.

In the end state, AsapDB answers from part of the samples only at its very first start,
and only when it runs alone. After a restart it refuses the query. When AsapDB runs in
front of an existing database, such as Prometheus, it passes the query on to that
database.

| | AsapDB alone | In front of an existing database |
|---|---|---|
| **First start** | Answer from the samples so far | Forward |
| **Restart** | Refuse, with the reason | Forward |

The rule applies to queries that AsapDB computes from raw samples, which are the samples
as they arrived. It applies only until AsapDB has all samples that the query needs.

## Glossary

- **Sample:** one value of one metric at one time.
- **Raw samples:** the samples as they arrived. AsapDB keeps them in memory only, so a
  restart loses them.
- **View:** a stored, partly computed result for a fixed period, such as one minute.
  Views are kept on disk.
- **Plan:** the saved decision on how to answer the workload's queries. Some queries
  read views, others read raw samples.
- **Query range:** the time range that a query reads for one value. `rate(x[1m])` reads
  one minute.
- **Range query:** a request for many values, one for each step of a graph.
- **Existing database:** the database that AsapDB is placed in front of. AsapDB forwards
  to it what the plan does not answer.
- **Allowed lateness:** how long AsapDB waits for samples that arrive late
  (`ingest.allowed_lateness_ms`, 15 s by default).

## Problem

After a restart, AsapDB returns wrong values without a sign that they are wrong.

For example, AsapDB ran in front of Prometheus and answered
`sum by (job) (rate(http_requests_total[1m]))`. The right value for one job was 260 the
whole time. After a restart, AsapDB first returned nothing for that job, and then 49, 92,
135, 179 and 222 ([#1321](https://github.com/ProjectASAP/AsapDB/pull/1321)). Prometheus
had the right value, and AsapDB did not ask it.

Refusing every query until its samples are complete is not the answer either. When
AsapDB starts for the first time and runs alone, it lost nothing, and no other system has
a better answer. A new user would wait more than a minute for a first result. Prometheus
gives one as soon as it has two samples.

## Goals

- After a restart that AsapDB can recognize, a query over raw samples does not silently
  return a value that is wrong because of the restart. One case remains, in which senders
  send old samples again; see [Related cases](#related-cases).
- When an existing database can give the right answer, the user gets that answer.
- At the first start of AsapDB alone, a query over raw samples gets its first answer as
  early as in Prometheus. The limit is a range query that reaches far back; see
  [Open questions](#open-questions).

Not a goal: keeping raw samples on disk. See [Alternatives](#alternatives).

## Design

### When the samples are complete

The samples are complete from the time of the first received sample plus the allowed
lateness. The first sample can be of any metric. A query has all its samples when its
query range starts at or after that time.

The allowed lateness is added because a sample may arrive that much later than it was
taken. Other senders may therefore have sent samples of the same time earlier, before
AsapDB was up.

For example, the first sample after a restart is from 12:00:00. `rate(x[1m])` then has
all its samples for times from 12:01:15 on.

Before any sample has arrived, no query has all its samples.

### Why the four cases differ

1. **First start, AsapDB alone: answer.** AsapDB never had older samples, so it lost
   none. Prometheus does the same after its own first start. The first values can be too
   low in both.
2. **Restart, AsapDB alone: refuse.** The samples from before the restart are gone, so
   the value would be wrong. The error says from which time on the samples are complete,
   or that no sample has arrived yet.
3. **Restart, existing database: forward.** The database has the samples that AsapDB
   lost.
4. **First start, existing database: forward.** The database has often run for a long
   time. Its answer uses all samples, and AsapDB's would not.

### How AsapDB knows that it restarted

AsapDB restarted if an earlier server used its data directory. Two files that the server
already writes there show it, so no new file is needed:

- **`views/started`** exists after any start that opened the views on disk, also when the
  plan has no views. To be safe, any other file in `views/` counts too: it may
  hold views of an earlier server.
- **`plan-inputs.json`** exists after any start that planned a workload. AsapDB must look
  for it before it plans, because planning writes it.

The two files also cover a crash and a changed workload. Some starts are judged
differently than a user may expect:

- A second start counts as a restart even if the first one received no samples. The user
  then waits although nothing was lost.
- A start that failed while planning does not count as an earlier start.
- AsapDB cannot recognize a restart when its data directory is gone, or when it uses none
  (`asapdb serve --plan` with `storage.persist_views: false`). It then follows the row
  "first start".

### When the user declares the first sample

`ingest.first_sample_timestamp_ms` states that AsapDB receives the data from its very
first sample on. The samples are then complete from the start, so the plan answers at
once, also in front of an existing database.

After a restart that AsapDB recognizes, the setting no longer makes the samples count as
complete, because samples were lost. Today that holds only when views are kept on disk.
When AsapDB cannot recognize the restart, the user must remove the setting before it.

### First answers may stay in the result cache

Answers from the first start can stay in the result cache. These answers do not become
wrong later. AsapDB caches an answer only when the allowed lateness has passed for its
time, and it drops raw samples that arrive after that. Computing the answer again would
give the same value.

In a test, AsapDB and Prometheus 3.5 started for the first time together and received the
same samples. A graph of the last minute of `sum by (job) (rate(http_requests_total[1m]))`
was asked every 10 s for 140 s. Every point and every value was the same.

## Related cases

- **Senders ran long before AsapDB's first start.** The first values are too low, as they
  are in Prometheus after its own first start.
- **A new metric appears later.** AsapDB answers at once, as Prometheus does.
- **A container without a volume is created again.** Its data directory is gone, so this
  looks like a first start, and the first values can be too low without a message. The
  deployment guide must say that the data directory needs a volume. The Compose file in
  `deployment/` has one.
- **A file is loaded a second time into the same data directory.** The second start is a
  restart, so queries over the beginning of the file are refused. AsapDB cannot know that
  the file holds all the data. To load the file again, use a new data directory.
- **A query reads a view.** AsapDB does not store the period in which it started. The
  query is refused or forwarded until the first whole period has ended and the allowed
  lateness has passed. Two queries of one workload can therefore give their first answers
  at different times.
- **The first stored view can miss samples.** Views do not add the allowed lateness when
  they decide which period is the first whole one. If samples were lost within that time,
  the first value can be too low. This RFC does not change it.
- **Senders send old samples again after a restart.** One sender may send ten old minutes
  again while another lost its own. The first received sample is then old, and AsapDB does
  not notice the loss. [#1061](https://github.com/ProjectASAP/AsapDB/issues/1061) covers
  late samples in general.

## Open questions

1. **After a restart of AsapDB alone, should a graph show the steps that are complete?**
   With the rule above, AsapDB refuses a range query when one of its steps misses samples.
   A graph of the last hour is then refused for more than an hour after each restart.

   Recommendation: yes, as a separate change. Leave out the steps that miss samples, and
   say so in the `warnings` field of the response, which Prometheus' API has.
2. **At the first start, should AsapDB answer a range query that reaches back further than
   it keeps raw samples?** AsapDB keeps raw samples only as long as the plan needs them.
   It refuses a request that reaches back further, unless the result cache has the older
   steps, even when no older sample ever existed.
   A graph of the last hour can therefore be refused right after the first start, where
   Prometheus shows the points that exist.

   Recommendation: yes, as a separate change, because it concerns the rule for deleted
   samples and not the rule for a restart.

## Alternatives

- **Always answer from what has arrived.** Values after a restart are wrong, without a
  message.
- **Always refuse until the samples are complete.** A new user waits more than a minute,
  although nothing was lost.
- **Answer, and mark the answer as incomplete.** Graphs and alerts would still use the
  wrong value.
- **Keep raw samples on disk.** This would solve the restart, but every sample would be
  written to disk. It is a larger, separate decision.
- **Take each metric's own first sample as the start.** The first minute of every new
  metric would be refused.

## Implementation

[#1321](https://github.com/ProjectASAP/AsapDB/pull/1321) implements this RFC.
