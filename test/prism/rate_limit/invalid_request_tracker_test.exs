defmodule Prism.RateLimit.InvalidRequestTrackerTest do
  use ExUnit.Case, async: false

  alias Prism.RateLimit.InvalidRequestTracker

  import Prism.TestWait, only: [flush: 1]

  @table :prism_invalid_tracker

  setup do
    # Let casts from earlier tests land before clearing the table.
    flush(InvalidRequestTracker)
    :ets.delete_all_objects(@table)
    :ok
  end

  describe "count_in_window/0" do
    test "starts at 0 after cleanup" do
      assert InvalidRequestTracker.count_in_window() == 0
    end
  end

  describe "record_invalid/0 via GenServer cast" do
    test "single record_invalid is reflected in count" do
      InvalidRequestTracker.record_invalid()
      flush(InvalidRequestTracker)
      assert InvalidRequestTracker.count_in_window() >= 1
    end
  end

  describe "approaching_limit?/0" do
    test "returns false when count is well below threshold" do
      assert InvalidRequestTracker.approaching_limit?() == false
    end
  end

  describe "ETS-based counting (bypass GenServer for timing)" do
    test "multiple recent entries are all counted in window" do
      now = System.monotonic_time(:millisecond)
      for i <- 1..5, do: :ets.insert(@table, {now + i})
      assert InvalidRequestTracker.count_in_window() == 5
    end

    test "old entries are pruned leaving only recent ones" do
      old_time = System.monotonic_time(:millisecond) - 700_000
      for i <- 1..5, do: :ets.insert(@table, {old_time + i})
      :ets.insert(@table, {System.monotonic_time(:millisecond)})

      pid = Process.whereis(InvalidRequestTracker)
      assert pid != nil
      send(pid, :prune)
      flush(pid)

      assert InvalidRequestTracker.count_in_window() == 1
    end

    test "approaching_limit returns true at threshold" do
      now = System.monotonic_time(:millisecond)
      for i <- 1..9500, do: :ets.insert(@table, {now + i})
      assert InvalidRequestTracker.approaching_limit?() == true
    end
  end

  describe "backoff_ms/0" do
    test "returns 0 when below threshold" do
      now = System.monotonic_time(:millisecond)
      for i <- 1..5, do: :ets.insert(@table, {now + i})
      assert InvalidRequestTracker.backoff_ms() == 0
    end

    test "clamps to 5_000ms minimum when oldest in-window entry is nearly expired" do
      now = System.monotonic_time(:millisecond)
      window_ms = Prism.Config.invalid_request_window_ms()
      oldest = now - window_ms + 1_000
      for i <- 0..9499, do: :ets.insert(@table, {oldest + i})

      assert InvalidRequestTracker.backoff_ms() == 5_000
    end

    test "clamps to 60_000ms maximum when oldest in-window entry is fresh" do
      now = System.monotonic_time(:millisecond)
      for i <- 0..9499, do: :ets.insert(@table, {now + i})

      assert InvalidRequestTracker.backoff_ms() == 60_000
    end

    test "returns remaining window time ignoring stale entries" do
      now = System.monotonic_time(:millisecond)
      window_ms = Prism.Config.invalid_request_window_ms()
      stale = now - window_ms - 60_000
      for i <- 0..4, do: :ets.insert(@table, {stale + i})

      oldest_in_window = now - window_ms + 25_000
      for i <- 0..9499, do: :ets.insert(@table, {oldest_in_window + i})

      backoff = InvalidRequestTracker.backoff_ms()
      assert backoff >= 20_000
      assert backoff <= 25_000
    end

    test "Prism.RateLimit.backoff_ms/0 returns max of backpressure and invalid request backoff" do
      prev_until = :persistent_term.get(:prism_backoff_until, 0)
      prev_at = :persistent_term.get(:prism_blocked_at, 0)

      on_exit(fn ->
        :persistent_term.put(:prism_backoff_until, prev_until)
        :persistent_term.put(:prism_blocked_at, prev_at)
      end)

      :persistent_term.put(:prism_backoff_until, 0)
      :persistent_term.put(:prism_blocked_at, 0)

      now = System.monotonic_time(:millisecond)
      for i <- 0..9499, do: :ets.insert(@table, {now + i})

      assert Prism.RateLimit.backoff_ms() == 60_000

      :persistent_term.put(:prism_backoff_until, now + 90_000)
      :persistent_term.put(:prism_blocked_at, now)

      backoff = Prism.RateLimit.backoff_ms()
      assert backoff > 60_000
      assert backoff <= 90_100
    end
  end
end
