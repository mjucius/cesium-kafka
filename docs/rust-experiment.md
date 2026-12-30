# The Rust experiment, and what it changed here

In December 2026 cesium-kafka was rewritten in Rust as an experiment:
[cesium-kafka-rust](https://github.com/mjucius/cesium-kafka-rust). The question was what a Rust
version could do that the Java version can't. The answer turned out to be less memory, less CPU and
faster intake. Most of the gap in dispatch speed and punctuality, though, had nothing to do with the
language. It came from settings and design choices in the Java version, and release 2.2.0 changes them.

This version, in Java, remains the supported product. The Rust version is an experiment.

## What was built

The Rust version is a full equivalent: the same guarantees, topics, headers, tracker format,
configuration file and metrics. Either version can take over from the other in the middle of its work,
and a test does that in both directions. It uses librdkafka, the C client for Kafka, where this
version uses the Java client. That matters when you read the numbers, because they compare the
two client libraries as much as the two languages.

## What the first comparison showed

Both versions ran with their default settings on the same virtual machine: two cores and a 2 GB memory
limit for cesium, two cores for one Kafka broker and the load generator, 8 partitions, and records of
200 bytes. "Java" is the code just before 2.2.0.

| | Java | Rust |
|---|---|---|
| Take in delayed records, per second | 170,000 to 215,000 | 468,000 to 551,000 |
| Relay immediate records, per second | 157,000 to 165,000 | 258,000 to 268,000 |
| Dispatch 1 million due records, in source order, per second | 67,000 to 69,000 | 132,000 to 145,000 |
| Dispatch 1 million due records, scattered over the source, per second | 3,200 | 73,000 |
| Lateness at 1,000 records per second, 99th percentile | 7.5 s | 0.07 s |
| First delivery after a crash and an immediate restart | 33 s | 1.3 to 2.3 s |
| Peak memory while dispatching 1 million | 840 MB | 225 MB |
| Waiting messages accepted in 2 GB | 5 million | 33 million |

Lateness of several seconds at only 1,000 records per second, and 33 seconds after a crash, are not
what a slower language looks like. Neither is a factor of 23 in one kind of dispatch and 2 in another.
Those rows pointed to waiting, so the next step was to find out what Java was waiting for.

## What was behind the gap

**A fetch that waits for new data.** Payloads stay in the source topic and are read back when they are
due. After each read, the Kafka client asks the broker for whatever comes next. If nothing is there,
the broker holds that request for `fetch.max.wait.ms`, 500 ms by default, and the next batch has to
wait for it. With many small batches this adds up to seconds.

**A poll that sleeps too long.** The dispatch loop sleeps in a poll until the next message is due, for
up to 30 s. Partitions that were assigned during that sleep were not recovered until it ended, and their
assignment did not end it. This was almost all of the 33 s after a crash.

**One partition at a time.** Dispatch read the payloads of one source partition after another, one
batch at a time. If the messages due now are scattered over a large backlog, every batch reads through
much of the same part of the source again.

**Planning from old information.** At high rates, dispatch planned its next batch before it had read
everything that was new in the tracker. Batches stayed small, and once it was behind, it stayed
behind although it had CPU time to spare.

**A bug that both versions had to answer.** Reimplementing the error handling raised the question of what
happens if the destination rejects a timestamp, which `route.relay.timestamp: SOURCE` makes possible. In
Java it was retried forever and blocked its partition.

## What 2.2.0 does about it

| Finding | Change |
|---|---|
| Waiting fetch | The consumer that reads payloads sets `fetch.max.wait.ms` to 10 ms. |
| Sleeping poll | The dispatch loop sleeps for at most 500 ms at a time. |
| One partition at a time | All partitions are read at once, and reading continues where it stopped. Under a backlog, up to 8 batches are planned together and sent in source order, so one pass over the source serves all of them. |
| Old information | Dispatch reads the tracker until it has caught up before it plans more. |
| Rejected timestamps | They follow `route.relay.on-unrelayable`, like other records that can't be relayed. |

The first, second and fifth change were one step, the other two a second one. The same benchmark ran
after each step. All versions took turns on the same machine at a time when it was faster than in the
first comparison, so compare within this table only.

| | Before | After step 1 | 2.2.0 | Rust |
|---|---|---|---|---|
| Dispatch 1 million, in source order, per second | 90,000 | 110,000 | 166,000 | 167,000 |
| Dispatch 300,000, scattered, per second | 14,700 | 80,000 | 116,000 | 127,000 |
| Dispatch 1 million, scattered, per second | 3,200 (first comparison) | 25,000 | 89,000 | 87,000 |
| Lateness at 1,000/s, 99th percentile | 7.5 s | 0.17 s | 0.05 s | 0.07 s |
| Lateness at 20,000/s | 29.7 s | 0.28 s | 0.23 s | 0.24 s |
| Lateness at 50,000/s | 16.4 s | 11.1 s | 0.61 s | 0.62 s |
| Lateness at 100,000/s | 11.8 s | 11.8 s | 10.2 s | 11.5 s |
| First delivery after a crash and restart | 32.5 s | 2.8 s | 3.4 s | 1.0 s |
| Take in delayed records, per second | 265,000 | 283,000 | 286,000 | 655,000 |
| Relay immediate records, per second | 225,000 | 219,000 | 235,000 | 379,000 |
| CPU time per record, dispatch in source order | 21 µs | 21 µs | 17 µs | 7 µs |
| Peak memory, dispatch in source order | 834 MB | 801 MB | 842 MB | 209 MB |

In dispatch speed and punctuality the two are now equal within the accuracy of this test. Neither keeps
up with 100,000 records per second on two cores. Intake was not changed, and its differences between
the Java columns are noise.

Two costs come with it. Overdue messages can go out slightly out of due order, though never early.
And at 1,000 records per second, 2.2.0 uses 0.81 cores where the step before it used 0.59.

## What Rust still does better

* **Memory.** It needs about a quarter of Java's memory under load and holds more than six times as many
  waiting messages in 2 GB. Part of that is caution on Java's side: it reserves 64 bytes per message
  and uses 40 to 46. Rust reserves 32 and uses about 17.
* **Intake.** It takes in delayed records at 2.3 times the rate. Larger ingest batches narrow this
  gap: raising `max.poll.records` to 25,000 and lowering `linger.ms` to 5, among other settings, took
  Java from about 195,000 to 355,000 per second. They are not the default because the same set
  of settings made delivery much later at 50,000 records per second and above.
* **CPU.** It uses less than half the CPU time per record.
* **Size and start.** Its image is 50 MB instead of 525 MB, and it is ready in under half a second
  instead of three.

## Which one to use

Use this one. It has the longer record, its releases are supported, and it no longer pays for the
language in dispatch speed or punctuality. The Rust version is worth a look if memory is what limits you
and you can live with an experiment. Because both use the same topics and configuration, trying it
and going back takes a restart. Its repository describes
[how to move](https://github.com/mjucius/cesium-kafka-rust/blob/main/docs/migration.md) and has
[all measurements](https://github.com/mjucius/cesium-kafka-rust/blob/main/docs/performance.md),
including the benchmark itself.

All of these numbers come from one virtual machine with one unreplicated broker. The ratios should
carry over better than the absolute values. For sizing, see [Performance](performance.md).
