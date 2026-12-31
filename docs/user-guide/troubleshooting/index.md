# Troubleshooting and FAQ

Find your symptom, then the fix.

## By symptom

- [Slow queries](slow-queries.md): my query is not faster.
- [Answer error too large](answer-error-too-large.md): is the answer exact, and how far off can it be?
- [Wrong or missing results](wrong-or-missing-results.md): data is not arriving, or answers are empty or partial.
- [Query not supported](query-not-supported.md): a query is refused, always forwarded, or does not plan.

Each page ends with what to change, or how to file an issue with a repro bundle.

## Repro bundle

When the symptom pages above do not fix the problem, file an issue with what a contributor needs to reproduce it.

Open an issue at <https://github.com/ProjectASAP/AsapDB/issues> with:

- the workload file and the plan file (`plan.json`), and
  `asapdb plan --cost-report report.json` for the same workload;
- the server's full command line and its configuration file
  (`asapdb check` with the same flags checks them);
- the output of `asapdb status` and a copy of `/metrics`;
- the query, the time range, and the response with its headers
  (`curl -sG -i …`);
- for wrong answers, the answer you expected and where it came from.

## FAQ

**The server refuses to start with my plan.** The plan file is damaged
or of another AsapDB version, or, without an `existing_database`, it has a query
the server cannot run. The error says which.

**After a restart, old windows are missing.** Raw samples and open windows
are not persisted, and view files written for another plan or format are
set aside (`asap_view_files_set_aside_total`).

**Answers are partial for a while after a pause in the stream.** While no
sample arrives, event time is taken to advance with the wall clock, so a
window closes once no sample has come for `ingest.allowed_lateness_ms` plus 1 s.
A stream whose event time runs slower than the wall clock, with gaps longer
than that, gets windows closed early: they are answered from part of their
samples until the late ones merge in. A larger `ingest.allowed_lateness_ms`
avoids it.

**Can I change the workload while the server runs?** Not in v1: change the
file and restart. A server started with `--workload` plans again.
