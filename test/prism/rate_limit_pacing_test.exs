defmodule Prism.RateLimitPacingTest do
  @moduledoc """
  Sends queued on one webhook's rate limit must go out as the limit allows,
  not all together when it resets.
  """
  use ExUnit.Case, async: false

  alias Prism.RateLimit.Bucket
  alias Prism.StressHelpers

  setup_all do
    MockDiscordServer.ensure_tables()
    {:ok, bandit} = MockDiscordServer.start_bandit(4002)

    on_exit(fn ->
      ThousandIsland.stop(bandit)
      Process.sleep(50)
    end)

    :ok
  end

  setup do
    settings = %{
      backpressure_enabled: false,
      congestion_control_enabled: false,
      global_max_rps: 0
    }

    previous = Map.new(settings, fn {key, _} -> {key, Application.fetch_env(:prism, key)} end)

    on_exit(fn ->
      Enum.each(previous, fn
        {key, {:ok, value}} -> Application.put_env(:prism, key, value)
        {key, :error} -> Application.delete_env(:prism, key)
      end)
    end)

    Enum.each(settings, fn {key, value} -> Application.put_env(:prism, key, value) end)
    MockDiscordServer.reset()
    Prism.Helpers.redix_command(["DEL", Bucket.global_key()])
    StressHelpers.reset_rate_limit_state()

    :ok
  end

  test "sends waiting for a reset go out one window at a time" do
    webhook = uid()

    # Every answer uses up the bucket until 200ms later, so each window has
    # room for exactly one request.
    MockDiscordServer.stub(webhook, %{
      status: 200,
      headers: [
        {"x-ratelimit-limit", "5"},
        {"x-ratelimit-remaining", "0"},
        {"x-ratelimit-reset-after", "0.2"}
      ],
      body: Jason.encode!(%{id: "msg"})
    })

    started = System.monotonic_time(:millisecond)
    :ok = Bucket.update(webhook, "post", 5, 0, started + 300)

    results =
      1..6
      |> Task.async_stream(fn _ -> StressHelpers.call_process_target(webhook) end,
        max_concurrency: 6,
        timeout: 10_000
      )
      |> Enum.map(fn {:ok, result} -> result end)

    assert Enum.all?(results, &match?({:ok, "msg"}, &1))

    times =
      MockDiscordServer.requests()
      |> Enum.filter(&(&1.webhook_id == webhook))
      |> Enum.map(& &1.received_at_ms)

    assert length(times) == 6
    assert hd(times) - started >= 290

    # Before, all six woke at the reset and arrived together.
    gaps = times |> Enum.chunk_every(2, 1, :discard) |> Enum.map(fn [a, b] -> b - a end)
    assert Enum.all?(gaps, &(&1 >= 150)), "requests arrived #{inspect(gaps)}ms apart"
  end

  test "a send with room in the bucket does not wait" do
    webhook = uid()
    MockDiscordServer.stub_ok(webhook)
    :ok = Bucket.update(webhook, "post", 5, 4, System.monotonic_time(:millisecond) + 2_000)

    {elapsed_us, result} = :timer.tc(fn -> StressHelpers.call_process_target(webhook) end)

    assert {:ok, "mock_msg_123"} = result
    assert elapsed_us < 100_000
  end

  defp uid, do: Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
end
