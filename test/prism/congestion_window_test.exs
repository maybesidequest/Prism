defmodule Prism.CongestionWindowTest do
  use ExUnit.Case
  alias Prism.CongestionWindow

  setup do
    # Temporarily enable congestion control for tests
    old_enabled = Application.get_env(:prism, :congestion_control_enabled)
    Application.put_env(:prism, :congestion_control_enabled, true)

    # Reset any state
    if Process.whereis(Prism.CongestionWindow) do
      GenServer.stop(Prism.CongestionWindow)
    end

    # Delete ETS tables if they exist
    for table <- [:prism_4xx_budget, :prism_cwnd_state] do
      if :ets.info(table) != :undefined do
        :ets.delete(table)
      end
    end

    # Erase persistent term atomics ref (plus any legacy keys from older code)
    :persistent_term.erase(:prism_cwnd_atomics)

    {:ok, _pid} = start_supervised(Prism.CongestionWindow)

    on_exit(fn ->
      if old_enabled != nil do
        Application.put_env(:prism, :congestion_control_enabled, old_enabled)
      else
        Application.delete_env(:prism, :congestion_control_enabled)
      end
    end)

    :ok
  end

  test "initialization matches config" do
    assert CongestionWindow.window_size() == 100
    assert CongestionWindow.phase() == :slow_start
    assert CongestionWindow.w_max() == 100.0
    assert CongestionWindow.in_flight() == 0
  end

  test "acquire/release increments and decrements in-flight" do
    assert :ok = CongestionWindow.acquire()
    assert CongestionWindow.in_flight() == 1

    assert :ok = CongestionWindow.release()
    assert CongestionWindow.in_flight() == 0
  end

  test "acquire returns backoff when over limit" do
    # Acquire 100 times (cwnd_initial is 100)
    for _ <- 1..100 do
      assert :ok = CongestionWindow.acquire()
    end

    # 101st should backoff
    assert {:backoff, delay} = CongestionWindow.acquire()
    assert is_integer(delay)
    assert delay > 0
  end

  test "record_global_429 reduces cwnd to 70%" do
    # Send a global 429
    CongestionWindow.record_global_429()

    # Need to wait for cast to process
    :sys.get_state(Prism.CongestionWindow)

    assert CongestionWindow.phase() == :concave
    assert CongestionWindow.w_max() == 100.0
    # 100 * 0.7 = 70
    assert CongestionWindow.window_size() == 70
  end

  test "record_cloudflare_429 reduces cwnd to 30%" do
    CongestionWindow.record_cloudflare_429()
    :sys.get_state(Prism.CongestionWindow)

    assert CongestionWindow.phase() == :concave
    assert CongestionWindow.w_max() == 100.0
    assert CongestionWindow.window_size() == 30
  end

  test "4xx budget throttles proportional to budget" do
    # Budget is 200. Max is 2000, Min is 10.
    # Safe is 0.3 (60 errors). Critical is 0.8 (160 errors).

    # Record 70 errors (utilization = 70/200 = 0.35)
    # t = (0.35 - 0.30) / (0.80 - 0.30) = 0.05 / 0.50 = 0.1
    # expected safety_cwnd = 2000 * 0.9 + 10 * 0.1 = 1800 + 1 = 1801

    for _ <- 1..70, do: CongestionWindow.record_4xx()

    # Trigger a probe to recompute safety budget
    send(Prism.CongestionWindow, :probe)
    :sys.get_state(Prism.CongestionWindow)

    # Cubic is in slow start (cwnd=200 after probe), so effective should be 200
    assert CongestionWindow.safety_window() == 1801.0
    # Since 200 < 1801
    assert CongestionWindow.window_size() == 200
  end

  test "4xx budget clamps to cwnd_min at critical threshold" do
    # Record 160+ errors (utilization >= 0.8)
    for _ <- 1..165, do: CongestionWindow.record_4xx()

    send(Prism.CongestionWindow, :probe)
    :sys.get_state(Prism.CongestionWindow)

    assert CongestionWindow.safety_window() == 10.0
    assert CongestionWindow.window_size() == 10
  end

  describe "per-webhook cap on the 4xx budget" do
    test "errors from a few webhooks leave the window open" do
      # 165 errors would clamp the window, but 3 webhooks add at most 10 each.
      for i <- 1..165, do: CongestionWindow.record_4xx("hot_#{rem(i, 3)}")

      assert CongestionWindow.count_4xx_in_window() == 30

      send(Prism.CongestionWindow, :probe)
      :sys.get_state(Prism.CongestionWindow)

      assert CongestionWindow.safety_window() == 2000.0
    end

    test "the same number of errors across many webhooks still throttles" do
      for i <- 1..165, do: CongestionWindow.record_4xx("dead_#{i}")

      send(Prism.CongestionWindow, :probe)
      :sys.get_state(Prism.CongestionWindow)

      assert CongestionWindow.safety_window() == 10.0
    end

    test "IP-level errors always count in full" do
      for _ <- 1..25, do: CongestionWindow.record_4xx()
      for _ <- 1..25, do: CongestionWindow.record_4xx("one_webhook")

      assert CongestionWindow.count_4xx_in_window() == 35
    end

    test "a cap of 0 counts every error" do
      previous = Application.fetch_env(:prism, :cwnd_4xx_per_webhook_cap)
      Application.put_env(:prism, :cwnd_4xx_per_webhook_cap, 0)

      on_exit(fn ->
        case previous do
          {:ok, value} -> Application.put_env(:prism, :cwnd_4xx_per_webhook_cap, value)
          :error -> Application.delete_env(:prism, :cwnd_4xx_per_webhook_cap)
        end
      end)

      for _ <- 1..25, do: CongestionWindow.record_4xx("one_webhook")

      assert CongestionWindow.count_4xx_in_window() == 25
    end
  end

  test "record_success, probe, and decrease do not write to persistent_term" do
    before_terms = :persistent_term.get()
    before_info = :persistent_term.info()

    for rtt <- [50, 75, 120, 200, 90] do
      CongestionWindow.record_success(rtt)
    end

    for _ <- 1..5, do: CongestionWindow.record_4xx("w_#{System.unique_integer([:positive])}")
    send(Prism.CongestionWindow, :probe)
    CongestionWindow.record_global_429()
    send(Prism.CongestionWindow, :probe)
    :sys.get_state(Prism.CongestionWindow)

    assert :persistent_term.get() == before_terms
    assert :persistent_term.info() == before_info

    # Verify no legacy per-metric keys exist in persistent_term
    term_keys = Map.new(before_terms) |> Map.keys()
    assert :prism_cwnd_atomics in term_keys
    refute :prism_cwnd_effective in term_keys
    refute :prism_cwnd_cubic in term_keys
    refute :prism_cwnd_safety in term_keys
    refute :prism_cwnd_phase in term_keys
    refute :prism_cwnd_w_max in term_keys
    refute :prism_cwnd_4xx_count in term_keys
    refute :prism_cwnd_estimated_rtt in term_keys

    # Verify state actually updated in ETS and atomics
    refute CongestionWindow.estimated_rtt() == 100.0
    assert CongestionWindow.budget_count() == 5
    assert CongestionWindow.window_size() < 200
    assert CongestionWindow.cubic_window() < 200.0
    assert CongestionWindow.phase() in [:concave, :convex, :tcp_friendly]
  end

  test "observability readers return safe defaults when tables and atomics are absent" do
    stop_supervised!(Prism.CongestionWindow)
    :persistent_term.erase(:prism_cwnd_atomics)

    for table <- [:prism_4xx_budget, :prism_cwnd_state] do
      if :ets.info(table) != :undefined, do: :ets.delete(table)
    end

    assert CongestionWindow.window_size() == Prism.Config.cwnd_initial()
    assert CongestionWindow.cubic_window() == Prism.Config.cwnd_initial() * 1.0
    assert CongestionWindow.safety_window() == Prism.Config.cwnd_max() * 1.0
    assert CongestionWindow.phase() == :slow_start
    assert CongestionWindow.w_max() == Prism.Config.cwnd_initial() * 1.0
    assert CongestionWindow.budget_count() == 0
    assert CongestionWindow.estimated_rtt() == 100.0
    assert CongestionWindow.in_flight() == 0
    assert CongestionWindow.acquire() == :ok
    assert CongestionWindow.release() == :ok
  end
end
