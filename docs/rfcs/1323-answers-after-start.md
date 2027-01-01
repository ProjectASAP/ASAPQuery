---
status: accepted
area: data-plane
tracking_issue: 1318
---

# What AsapDB answers right after it starts

## TLDR

Right after AsapDB starts, it has received only part of the samples that a query
reads. AsapDB should answer from that part only when no better answer exists and no
samples were lost: at the first start, without an existing database. After a restart,
it should refuse the query, because the samples from before the restart are gone. With
an existing database, it should always forward the query.

| | Without an existing database | With an existing database |
|---|---|---|
| **First start** | Answer from the samples received so far | Forward |
| **Restart** | Refuse, with the reason | Forward |

The rule applies only to queries that read raw samples, and only until the samples are
complete. After that, the plan answers.

## Glossary

- **Sample:** one value of one metric at one time.
- **Window:** the time range that a query reads. `rate(x[1m])` reads one minute.
- **Raw samples:** the samples as they arrived. AsapDB keeps them in memory only, so a
  restart loses them.
- **View:** a stored, partly computed result for one window. Views are kept on disk.
- **Plan:** the saved decision on how to answer the workload's queries. Some queries
  read views, others read raw samples.
- **Existing database:** the database that AsapDB is placed in front of, such as
  Prometheus. AsapDB forwards to it the queries that the plan does not answer.
- **Allowed lateness:** how long AsapDB waits for samples that arrive late
  (`ingest.allowed_lateness_ms`, 15 s by default).

## Problem

AsapDB answers a query that reads raw samples from whatever has arrived, and marks the
answer as a normal one. After a restart, such an answer is wrong.

For example, AsapDB ran in front of Prometheus and answered
`sum by (job) (rate(http_requests_total[1m]))`. The right value was 260 the whole time.
After a restart, AsapDB first returned nothing, and then 49, 92, 135, 179 and 222.
Nobody could see that these values were wrong, and Prometheus, which had the right
value, was not asked.

Refusing every incomplete window is not the answer either. At the very first start
without an existing database, nothing was lost and nobody has a better answer. A new
user would wait more than a minute for a first result, where Prometheus gives one as
soon as it has two samples.

## Goals

- After a restart that AsapDB can recognize, it never silently returns a value that is
  wrong because samples were lost.
- When an existing database can give the right answer, the user gets that answer.
- At the first start without an existing database, a query that reads raw samples gets
  its first answer as early as in Prometheus.

Not a goal: keeping raw samples on disk. See [Alternatives](#alternatives).

## Design

### When samples are complete

Samples count as complete from the time of the first received sample plus the allowed
lateness. The first sample can be of any metric. A query is complete when its whole
window lies after that time.

The allowed lateness is added because a sample may arrive that much later than it was
taken. Samples taken just after the first received one may therefore have been sent,
and lost, before the start.

For example, the first sample after a restart is from 12:00:00. `rate(x[1m])` is then
complete for times from 12:01:15 on.

### Why the four cases differ

1. **First start, without an existing database: answer.** There are no older samples to
   lose. Prometheus does the same after its own first start. The values of the first
   window can be too low, as they can in Prometheus.
2. **Restart, without an existing database: refuse.** The samples from before the
   restart are missing, so the value would be wrong. The error says from which time on
   the samples are complete.
3. **Restart, with an existing database: forward.** The database has the samples that
   AsapDB lost.
4. **First start, with an existing database: forward.** The database has often run for a
   long time. Its answer covers the whole window, and AsapDB's would not.

### How AsapDB knows that it restarted

AsapDB restarted if an earlier server used its data directory. Two files that AsapDB
already writes there show it, so no new file is needed:

- `views/started`, written at every start that keeps views on disk, also when the plan
  has no views.
- `plan.json`, the saved plan, if it was there before this start.

Together they also cover a crash and a changed workload. Three consequences:

- A first start that received no samples, followed by a second one, counts as a restart.
  The user then waits for a full window although nothing was lost.
- A start that failed before planning finished does not count.
- AsapDB cannot recognize a restart when the data directory is gone, or when it uses no
  data directory (`asapdb serve --plan` with `storage.persist_views: false`). It then
  treats the restart as a first start.

### First answers may stay in the result cache

Answers from the first window can stay in the result cache. They do
not go stale there. AsapDB caches an answer only when the allowed lateness has passed for
its time, and drops raw samples that arrive later. Computing the answer again would give
the same value.

A comparison with Prometheus 3.5 supports the rule. Both systems started for the first
time together and received the same samples. A one-minute range of
`sum by (job) (rate(http_requests_total[1m]))` was asked every 10 s for 140 s. Every
point and every value was the same.

## Related cases

| Case | What happens | In Prometheus |
|---|---|---|
| Senders ran long before AsapDB's first start | Answered; the first window is too low | The same |
| A new metric appears later | Answered at once | The same |
| A container without a volume restarts | Treated as a first start | The same: its data is gone too |
| The query reads a view | Refused or forwarded until its first whole window ends | No views |
| Samples stop arriving while AsapDB runs | Not changed by this RFC | Not compared |
| Senders resend old samples after a restart | A loss can go unnoticed | Not compared |

Three of these cases need attention:

- **A container without a volume.** Every restart looks like a first start, so answers
  can be too low for the length of the window, without a message. The deployment guide
  must say that the data directory needs a volume. The Compose file in `deployment/`
  has one.
- **Queries that read views.** A view stores only whole windows. Two queries of one
  workload can therefore give their first answers at different times: one that reads
  raw samples answers at once, and one that reads a view answers after the first whole
  window.
- **Senders that resend.** After a restart, one sender may send ten old minutes again
  while another lost its own. The first received sample is then old, and the loss is
  not noticed. [#1061](https://github.com/ProjectASAP/AsapDB/issues/1061) covers late
  samples in general.

`ingest.first_sample_timestamp_ms` keeps its meaning: a user who sets it states that
AsapDB receives the data from its very first sample on. After a
restart it has no effect when views are kept on disk. With `storage.persist_views: false`,
the user must remove it before a restart, as the configuration guide already says.

## Open question

**Should AsapDB refuse a long range at the first start, although no sample was deleted?**
AsapDB keeps raw samples only as long as the plan needs them. It refuses a range that
starts before the oldest sample it would keep, even when there never were older samples.
A one-hour dashboard over raw samples is therefore refused right after the first start,
where Prometheus shows the points that exist.

Recommendation: no, but decide it separately. It changes the rule for deleted samples,
not the rule for a restart. Until then, "answer" in the table holds only for ranges that
AsapDB keeps.

## Alternatives

| Alternative | Why not |
|---|---|
| Always answer from what has arrived | Wrong values after a restart, without a message |
| Always refuse an incomplete window | A new user waits over a minute, for nothing that was lost |
| Answer, and mark the answer as incomplete | Grafana and alerts would still use the value |
| Keep raw samples on disk | Solves the restart, but costs disk writes for every sample; a larger, separate decision |
| Count each metric's own first sample as the start | The first window of every new metric would be refused |

## Implementation

[#1321](https://github.com/ProjectASAP/AsapDB/pull/1321) implements this RFC. It
currently applies the restart rule to every start, and will be changed to follow the
table above.
