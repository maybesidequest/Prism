defmodule Prism.GlobalRate do
  @moduledoc """
  Caps how many Discord requests per second leave this node
  (`Prism.Config.global_max_rps/0`).

  The congestion window limits how many requests are in flight, not how many
  start each second. With per-channel delivery far more requests can start at
  once than Prism has ever sent, and staging leaves through the same IP, so this
  keeps the request rate under a known number while it is raised step by step.

  Each caller books the next free slot with one atomic compare-and-swap and then
  sleeps until it, so callers are served in the order they asked and nothing
  waits on a single process. A burst of up to a tenth of a second's worth of
  requests goes out at once.

  Call sends (`acquire_priority/0`) do not queue behind that. They wait only for
  their own slot, booked at the same rate so calls alone stay under the cap,
  and they also book a slot in the shared queue without waiting for it. Hub
  sends booked after that start one slot later, so over time the total stays at
  the cap. In the short run, hub sends that already hold a slot still go at
  their time, so while hubs have a backlog the rate can pass the cap by at most
  the call rate.
  """

  @key {__MODULE__, :slot}
  # Counter slots: next free request time, longest wait and number of waits
  # since the metrics line last read them.
  @slot 1
  @max_wait 2
  @waits 3
  # The same three for call sends.
  @priority_slot 4
  @priority_max_wait 5
  @priority_waits 6

  @doc "Creates the shared slot counter. Safe to call more than once."
  def init do
    case :persistent_term.get(@key, nil) do
      nil ->
        ref = :atomics.new(6, signed: true)
        # Monotonic time can be negative, so the counter must not start at 0.
        now = System.monotonic_time(:microsecond)
        :atomics.put(ref, @slot, now)
        :atomics.put(ref, @priority_slot, now)
        :persistent_term.put(@key, ref)

      _ref ->
        :ok
    end

    :ok
  end

  @doc """
  Waits until this request may start. Returns at once when there is no cap.
  """
  @spec acquire() :: :ok
  def acquire, do: acquire(Prism.Config.global_max_rps())

  @doc false
  @spec acquire(non_neg_integer()) :: :ok
  def acquire(rps) when is_integer(rps) and rps > 0 do
    case wait_us(rps, System.monotonic_time(:microsecond)) do
      0 ->
        :ok

      us ->
        record_wait(us)
        Process.sleep(ceil_ms(us))
    end

    :ok
  end

  def acquire(_rps), do: :ok

  @doc """
  Waits until this call send may start, without queueing behind hub sends.
  Returns at once when there is no cap.
  """
  @spec acquire_priority() :: :ok
  def acquire_priority, do: acquire_priority(Prism.Config.global_max_rps())

  @doc false
  @spec acquire_priority(non_neg_integer()) :: :ok
  def acquire_priority(rps) when is_integer(rps) and rps > 0 do
    case priority_wait_us(rps, System.monotonic_time(:microsecond)) do
      0 ->
        :ok

      us ->
        record_wait(us, @priority_waits, @priority_max_wait)
        Process.sleep(ceil_ms(us))
    end

    :ok
  end

  def acquire_priority(_rps), do: :ok

  @doc false
  # Tests only: forget earlier bookings as of `now_us`.
  def reset(now_us) do
    ref = counter()
    :atomics.put(ref, @slot, now_us)
    :atomics.put(ref, @priority_slot, now_us)
  end

  @doc """
  Returns `{waits, longest_wait_ms}` since the last call and starts counting
  again. Requests sent without waiting are not counted.
  """
  @spec take_wait_stats() :: {non_neg_integer(), non_neg_integer()}
  def take_wait_stats, do: take_stats(@waits, @max_wait)

  @doc "The same as `take_wait_stats/0`, for call sends."
  @spec take_priority_wait_stats() :: {non_neg_integer(), non_neg_integer()}
  def take_priority_wait_stats, do: take_stats(@priority_waits, @priority_max_wait)

  defp take_stats(waits_slot, max_slot) do
    ref = counter()
    waits = :atomics.exchange(ref, waits_slot, 0)
    max_us = :atomics.exchange(ref, max_slot, 0)
    {waits, ceil_ms(max_us)}
  end

  defp record_wait(us, waits_slot \\ @waits, max_slot \\ @max_wait) do
    ref = counter()
    :atomics.add(ref, waits_slot, 1)
    raise_max(ref, max_slot, us)
  end

  defp raise_max(ref, max_slot, us) do
    current = :atomics.get(ref, max_slot)

    if us > current and :atomics.compare_exchange(ref, max_slot, current, us) != :ok do
      raise_max(ref, max_slot, us)
    else
      :ok
    end
  end

  # GCRA: the counter holds the theoretical arrival time of the next request.
  # Booking a slot moves it on by one interval; the caller waits until its slot,
  # less the burst allowance.
  @doc false
  def wait_us(rps, now_us) do
    {interval, tolerance} = spacing(rps)
    book(counter(), @slot, interval, tolerance, now_us)
  end

  # A call send waits for its own slot only, but still takes one in the shared
  # queue so hub sends make room for it.
  @doc false
  def priority_wait_us(rps, now_us) do
    ref = counter()
    {interval, tolerance} = spacing(rps)
    book(ref, @slot, interval, tolerance, now_us)
    book(ref, @priority_slot, interval, tolerance, now_us)
  end

  defp spacing(rps) do
    interval = max(div(1_000_000, rps), 1)
    burst = max(div(rps, 10), 1)
    {interval, interval * (burst - 1)}
  end

  defp book(ref, slot, interval, tolerance, now_us) do
    tat = :atomics.get(ref, slot)
    start = max(tat, now_us)
    new_tat = start + interval

    case :atomics.compare_exchange(ref, slot, tat, new_tat) do
      :ok -> max(start - tolerance - now_us, 0)
      _changed -> book(ref, slot, interval, tolerance, now_us)
    end
  end

  defp counter do
    case :persistent_term.get(@key, nil) do
      nil ->
        init()
        :persistent_term.get(@key)

      ref ->
        ref
    end
  end

  defp ceil_ms(us), do: div(us + 999, 1000)
end
