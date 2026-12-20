import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/otp/static_supervisor as supervisor
import gleam/string
import gleeunit/should
import hive
import hive/event
import hive/queue

pub type Work {
  Work(id: Int, duration: Int, reply_to: process.Subject(Int))
}

fn handle_message(state: Nil, message: Work) {
  process.sleep(message.duration)
  process.send(message.reply_to, message.id)
  hive.continue(state)
}

/// Floods a pool from many concurrent producers and checks that every accepted message is processed
/// exactly once, every other message is rejected with `CapacityExceeded`, and the pool never goes
/// over its capacity.
pub fn load_test() {
  let pool_name = process.new_name("pool")
  let event_subject = process.new_subject()

  let size = 10
  let queue_size = 50
  let producers = 20
  let per_producer = 50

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
      let accepted =
        indices(per_producer)
        |> list.filter_map(fn(n) {
          let id = producer * per_producer + n
          case hive.send(pool, Work(id, 5, processed), 5000) {
            Ok(Nil) -> Ok(id)
            Error(hive.CapacityExceeded) -> Error(Nil)
            Error(error) ->
              panic as { "unexpected error: " <> string.inspect(error) }
          }
        })
      process.send(results, accepted)
    })
  })

  let accepted =
    indices(producers)
    |> list.flat_map(fn(_) {
      process.receive(results, 10_000)
      |> should.be_ok()
    })

  let total = producers * per_producer
  let accepted_count = list.length(accepted)

  // Something must have been accepted, and the load must be large enough to cause rejections
  { accepted_count > 0 } |> should.be_true()
  { accepted_count < total } |> should.be_true()

  // Every accepted message is processed exactly once
  let processed_ids =
    indices(accepted_count)
    |> list.map(fn(_) {
      process.receive(processed, 5000)
      |> should.be_ok()
    })
  list.sort(processed_ids, int.compare)
  |> should.equal(list.sort(accepted, int.compare))

  // No message is processed more than once
  process.receive(processed, 100)
  |> should.be_error()

  // The pool never exceeds its capacity, nor reports an impossible number of free workers
  drain_events(event_subject, [])
  |> list.each(fn(evt) {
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
  })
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
