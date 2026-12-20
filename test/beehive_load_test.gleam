import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/otp/static_supervisor as supervisor
import gleam/result
import gleam/string
import gleam/time/duration
import gleam/time/timestamp
import gleeunit/should
import hive
import hive/event
import hive/queue
import logging

pub type Work {
  Work(
    id: Int,
    duration: Int,
    sent_at: timestamp.Timestamp,
    reply_to: process.Subject(Processed),
  )
}

/// The reply of a worker, with the time (in µs) between the message being sent and it being processed.
pub type Processed {
  Processed(id: Int, latency: Int)
}

fn handle_message(state: Nil, message: Work) {
  process.sleep(message.duration)
  process.send(
    message.reply_to,
    Processed(id: message.id, latency: elapsed_since(message.sent_at)),
  )
  hive.continue(state)
}

/// Floods a pool from many concurrent producers and checks that every accepted message is processed
/// exactly once, every other message is rejected with `CapacityExceeded`, and the pool never goes
/// over its capacity.
pub fn load_test() {
  let pool_name = process.new_name("pool")
  let event_subject = process.new_subject()

  let size = 10
  let queue_size = 200
  let producers = 20
  let per_producer = 50
  // Time (in ms) each producer waits between two sends, so the workers get to drain the queue
  let send_interval = 1

  let pool_spec =
    hive.new(Nil)
    |> hive.with_size(size)
    |> hive.with_name(pool_name)
    |> hive.on_message(handle_message)
    |> hive.with_event_receiver(event_subject)
    |> hive.with_queue(
      queue.new()
      |> queue.with_size(queue_size)
      |> queue.with_strategy(queue.FirstInFirstOut),
    )
    |> hive.supervised()

  let assert Ok(_) =
    supervisor.new(supervisor.OneForOne)
    |> supervisor.add(pool_spec)
    |> supervisor.start

  let pool = process.named_subject(pool_name)

  let processed = process.new_subject()
  let results = process.new_subject()

  // Every producer sends its messages as fast as it can, with ids unique across producers
  indices(producers)
  |> list.each(fn(producer) {
    process.spawn(fn() {
      let sends =
        indices(per_producer)
        |> list.filter_map(fn(n) {
          process.sleep(send_interval)
          let id = producer * per_producer + n
          let sent_at = timestamp.system_time()
          let result = hive.send(pool, Work(id, 5, sent_at, processed), 5000)
          let ack_latency = elapsed_since(sent_at)
          case result {
            Ok(Nil) -> Ok(#(Ok(id), ack_latency))
            Error(hive.CapacityExceeded) -> Ok(#(Error(Nil), ack_latency))
            Error(error) ->
              panic as { "unexpected error: " <> string.inspect(error) }
          }
        })
      process.send(results, sends)
    })
  })

  let sends =
    indices(producers)
    |> list.flat_map(fn(_) {
      process.receive(results, 10_000)
      |> should.be_ok()
    })
  let accepted = list.filter_map(sends, fn(send) { send.0 })
  // Accepted sends may have to start a worker or queue the message, rejected ones are answered
  // right away, so their latencies are looked at separately
  let #(accepted_sends, rejected_sends) =
    list.partition(sends, fn(send) { result.is_ok(send.0) })
  let accepted_ack_latencies = list.map(accepted_sends, fn(send) { send.1 })
  let rejected_ack_latencies = list.map(rejected_sends, fn(send) { send.1 })

  let total = producers * per_producer
  let accepted_count = list.length(accepted)

  // Something must have been accepted, and the load must be large enough to cause rejections
  { accepted_count > 0 } |> should.be_true()
  { accepted_count < total } |> should.be_true()

  // Every accepted message is processed exactly once
  let replies =
    indices(accepted_count)
    |> list.map(fn(_) {
      process.receive(processed, 5000)
      |> should.be_ok()
    })
  list.map(replies, fn(reply) { reply.id })
  |> list.sort(int.compare)
  |> should.equal(list.sort(accepted, int.compare))

  // No message is processed more than once
  process.receive(processed, 100)
  |> should.be_error()

  // Latencies are logged and must stay within generous bounds (to account for slow CI machines)
  let accepted_ack = summarise("ack of accepted sends", accepted_ack_latencies)
  let rejected_ack = summarise("ack of rejected sends", rejected_ack_latencies)
  let end_to_end =
    summarise(
      "end-to-end (send -> processed)",
      list.map(replies, fn(reply) { reply.latency }),
    )
  { accepted_ack.p99 < 500_000 } |> should.be_true()
  { rejected_ack.p99 < 500_000 } |> should.be_true()
  { end_to_end.p99 < 1_000_000 } |> should.be_true()
  { end_to_end.max < 2_000_000 } |> should.be_true()

  // The events must be consistent: the number of busy workers (count - free) must always match
  // the assigned and unassigned events seen so far, and the pool must be idle in the end
  let events = drain_events(event_subject, [])
  let #(busy, assigned) =
    list.fold(events, #(0, 0), fn(acc, evt) {
      let #(busy, assigned) = acc
      let #(busy, assigned) = case evt {
        event.WorkerAssigned(..) -> #(busy + 1, assigned + 1)
        event.WorkerUnassigned(..) -> #(busy - 1, assigned)
        _ -> #(busy, assigned)
      }
      let #(count, free, capacity) = case evt {
        event.WorkerCreated(count:, free:, capacity:)
        | event.WorkerStopped(count:, free:, capacity:)
        | event.WorkerAssigned(count:, free:, capacity:)
        | event.WorkerUnassigned(count:, free:, capacity:) -> #(
          count,
          free,
          capacity,
        )
      }
      capacity |> should.equal(size)
      { count >= 0 && count <= capacity } |> should.be_true()
      { free >= 0 && free <= count } |> should.be_true()
      { count - free } |> should.equal(busy)
      #(busy, assigned)
    })
  busy |> should.equal(0)
  assigned |> should.equal(accepted_count)

  let assert [last, ..] = list.reverse(events)
  case last {
    event.WorkerUnassigned(count:, free:, ..) -> count |> should.equal(free)
    _ -> panic as "the last event should be a worker being unassigned"
  }
}

fn drain_events(
  subject: process.Subject(event.EventMessage),
  acc: List(event.EventMessage),
) -> List(event.EventMessage) {
  case process.receive(subject, 100) {
    Ok(evt) -> drain_events(subject, [evt, ..acc])
    Error(_) -> list.reverse(acc)
  }
}

fn indices(count: Int) -> List(Int) {
  int.range(from: 0, to: count, with: [], run: list.prepend)
  |> list.reverse
}

type Summary {
  Summary(min: Int, p50: Int, p95: Int, p99: Int, max: Int)
}

/// Logs the latency distribution (in µs) and returns it.
fn summarise(name: String, latencies: List(Int)) -> Summary {
  let sorted = list.sort(latencies, int.compare)
  let summary =
    Summary(
      min: percentile(sorted, 0),
      p50: percentile(sorted, 50),
      p95: percentile(sorted, 95),
      p99: percentile(sorted, 99),
      max: percentile(sorted, 100),
    )
  logging.log(
    logging.Info,
    "Latency "
      <> name
      <> " over "
      <> int.to_string(list.length(sorted))
      <> " messages (µs): min="
      <> int.to_string(summary.min)
      <> " p50="
      <> int.to_string(summary.p50)
      <> " p95="
      <> int.to_string(summary.p95)
      <> " p99="
      <> int.to_string(summary.p99)
      <> " max="
      <> int.to_string(summary.max),
  )
  summary
}

/// The nearest-rank percentile of an already sorted list.
fn percentile(sorted: List(Int), percent: Int) -> Int {
  let length = list.length(sorted)
  let rank = int.max({ length * percent + 99 } / 100, 1)
  let assert Ok(value) = sorted |> list.drop(rank - 1) |> list.first
  value
}

/// The time (in µs) elapsed since the given timestamp.
fn elapsed_since(start: timestamp.Timestamp) -> Int {
  let #(seconds, nanoseconds) =
    timestamp.difference(start, timestamp.system_time())
    |> duration.to_seconds_and_nanoseconds
  seconds * 1_000_000 + nanoseconds / 1000
}
