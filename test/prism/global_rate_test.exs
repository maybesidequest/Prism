defmodule Prism.GlobalRateTest do
  # Shares one node-wide counter.
  use ExUnit.Case, async: false

  alias Prism.GlobalRate

  setup do
    GlobalRate.init()
    :ok
  end

  test "a tenth of a second's worth goes at once, then requests are spaced evenly" do
    now = System.monotonic_time(:microsecond)
    GlobalRate.reset(now)

    waits = for _ <- 1..13, do: GlobalRate.wait_us(100, now)

    assert Enum.take(waits, 10) == List.duplicate(0, 10)
    assert Enum.drop(waits, 10) == [10_000, 20_000, 30_000]
  end

  test "callers from many processes each get their own slot" do
    now = System.monotonic_time(:microsecond)
    GlobalRate.reset(now)

    waits =
      1..50
      |> Task.async_stream(fn _ -> GlobalRate.wait_us(10, now) end, max_concurrency: 50)
      |> Enum.map(fn {:ok, wait} -> wait end)
      |> Enum.sort()

    assert waits == Enum.map(0..49, &(&1 * 100_000))
  end

  test "waits are counted for the metrics line, then counting starts again" do
    GlobalRate.reset(System.monotonic_time(:microsecond))
    GlobalRate.take_wait_stats()

    # 20/s with a burst of 2: the third request waits about 50ms.
    for _ <- 1..3, do: GlobalRate.acquire(20)

    assert {1, longest_ms} = GlobalRate.take_wait_stats()
    assert longest_ms in 40..60
    assert GlobalRate.take_wait_stats() == {0, 0}
  end

  test "no cap means no wait" do
    assert GlobalRate.acquire(0) == :ok
    assert GlobalRate.acquire_priority(0) == :ok
  end

  test "a call send does not wait behind hub sends, and hub sends make room for it" do
    now = System.monotonic_time(:microsecond)
    GlobalRate.reset(now)

    # 100/s with a burst of 10: the 51st hub request waits 410ms.
    for _ <- 1..50, do: GlobalRate.wait_us(100, now)

    assert GlobalRate.priority_wait_us(100, now) == 0
    # The call took a shared slot, so the next hub request starts one slot later.
    assert GlobalRate.wait_us(100, now) == 420_000
  end

  test "calls on their own are spaced at the cap" do
    now = System.monotonic_time(:microsecond)
    GlobalRate.reset(now)

    waits = for _ <- 1..13, do: GlobalRate.priority_wait_us(100, now)

    assert Enum.take(waits, 10) == List.duplicate(0, 10)
    assert Enum.drop(waits, 10) == [10_000, 20_000, 30_000]
  end

  test "call waits are counted apart from hub waits" do
    GlobalRate.reset(System.monotonic_time(:microsecond))
    GlobalRate.take_wait_stats()
    GlobalRate.take_priority_wait_stats()

    for _ <- 1..3, do: GlobalRate.acquire_priority(20)

    assert {1, longest_ms} = GlobalRate.take_priority_wait_stats()
    assert longest_ms in 40..60
    assert GlobalRate.take_wait_stats() == {0, 0}
  end

  test "channels mode gets a cap unless one is set" do
    previous =
      Map.new([:delivery_mode, :global_max_rps], &{&1, Application.fetch_env(:prism, &1)})

    on_exit(fn ->
      Enum.each(previous, fn
        {key, {:ok, value}} -> Application.put_env(:prism, key, value)
        {key, :error} -> Application.delete_env(:prism, key)
      end)
    end)

    Application.delete_env(:prism, :global_max_rps)
    Application.put_env(:prism, :delivery_mode, "batch")
    assert Prism.Config.global_max_rps() == 0

    Application.put_env(:prism, :delivery_mode, "channels")
    assert Prism.Config.global_max_rps() == 150

    Application.put_env(:prism, :global_max_rps, 400)
    assert Prism.Config.global_max_rps() == 400

    Application.put_env(:prism, :global_max_rps, 0)
    assert Prism.Config.global_max_rps() == 0
  end
end
