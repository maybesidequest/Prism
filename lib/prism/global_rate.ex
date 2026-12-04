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
  """

  @key {__MODULE__, :slot}
  # Counter slots: next free request time, longest wait and number of waits
  # since the metrics line last read them.
  @slot 1
  @max_wait 2
  @waits 3

  @doc "Creates the shared slot counter. Safe to call more than once."
  def init do
    case :persistent_term.get(@key, nil) do
      nil ->
        ref = :atomics.new(3, signed: true)
        # Monotonic time can be negative, so the counter must not start at 0.
        :atomics.put(ref, @slot, System.monotonic_time(:microsecond))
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

  @doc false
  # Tests only: forget earlier bookings as of `now_us`.
  def reset(now_us), do: :atomics.put(counter(), @slot, now_us)

  @doc """
  Returns `{waits, longest_wait_ms}` since the last call and starts counting
  again. Requests sent without waiting are not counted.
  """
  @spec take_wait_stats() :: {non_neg_integer(), non_neg_integer()}
  def take_wait_stats do
    ref = counter()
    waits = :atomics.exchange(ref, @waits, 0)
    max_us = :atomics.exchange(ref, @max_wait, 0)
    {waits, ceil_ms(max_us)}
  end

  defp record_wait(us) do
    ref = counter()
    :atomics.add(ref, @waits, 1)
    raise_max(ref, us)
  end

  defp raise_max(ref, us) do
    current = :atomics.get(ref, @max_wait)

    if us > current and :atomics.compare_exchange(ref, @max_wait, current, us) != :ok do
      raise_max(ref, us)
    else
      :ok
    end
  end

  # GCRA: the counter holds the theoretical arrival time of the next request.
  # Booking a slot moves it on by one interval; the caller waits until its slot,
  # less the burst allowance.
  @doc false
  def wait_us(rps, now_us) do
    ref = counter()
    interval = max(div(1_000_000, rps), 1)
    burst = max(div(rps, 10), 1)
    tolerance = interval * (burst - 1)
    book(ref, interval, tolerance, now_us)
  end

  defp book(ref, interval, tolerance, now_us) do
    tat = :atomics.get(ref, @slot)
    start = max(tat, now_us)
    new_tat = start + interval

    case :atomics.compare_exchange(ref, @slot, tat, new_tat) do
      :ok -> max(start - tolerance - now_us, 0)
      _changed -> book(ref, interval, tolerance, now_us)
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
