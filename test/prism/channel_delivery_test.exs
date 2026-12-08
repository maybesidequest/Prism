defmodule Prism.ChannelDeliveryTest.TestAck do
  @moduledoc false
  # Stands in for BroadwayKafka's acknowledger: reports each acknowledged offset.
  def ack(test_pid, successful, failed) do
    for %{acknowledger: {_, _, %{offset: offset}}} <- successful ++ failed,
        do: send(test_pid, {:acked, offset})

    :ok
  end
end

defmodule Prism.ChannelDeliveryTest.CaptureTransport do
  @moduledoc false
  @behaviour Prism.EventBus.Transport.Behaviour

  def publish(stream, payload, _maxlen, headers) do
    send(
      Application.fetch_env!(:prism, :channel_capture_pid),
      {:published, stream, payload, headers}
    )

    :ok
  end

  def create_consumer_group(_stream, _consumer_group), do: :ok
  def read_batch(_stream, _consumer_group, _consumer_name, _block_ms, _batch_size), do: {:ok, []}
  def ack(_stream, _consumer_group, _ids), do: :ok
  def claim_stale(_stream, _consumer_group, _consumer_name, _idle_ms, _count), do: []
  def system_name, do: "capture"
end

defmodule Prism.ChannelDeliveryTest do
  @moduledoc """
  Runs real jobs through the consumer in channels mode against the mock Discord
  server.
  """
  use ExUnit.Case, async: false

  alias Prism.ChannelDeliveryTest.TestAck
  alias Prism.TestWait

  @slow_ms 1_200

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
      event_bus_transport_backend: Prism.ChannelDeliveryTest.CaptureTransport,
      channel_capture_pid: self(),
      delivery_mode: "channels",
      preflight_batching_enabled: true,
      backpressure_enabled: false,
      global_max_rps: 0,
      channel_max_inflight_jobs_per_partition: 100,
      channel_max_inflight_jobs: 1_000,
      channel_max_inflight_call_jobs: 200,
      calls_lane_enabled: true,
      congestion_control_enabled: false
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

    # Other test files leave simulated Discord rate limits behind (a global 429,
    # a Cloudflare block), which would make sends here wait.
    Prism.Helpers.redix_command(["DEL", Prism.RateLimit.Bucket.global_key()])
    Prism.StressHelpers.reset_rate_limit_state()

    :ok
  end

  test "a slow channel does not hold up a newer message to other channels" do
    slow = webhook(delay_ms: @slow_ms)
    fast = webhook()
    first = job([target(slow)])
    second = job([target(fast)])

    {elapsed_us, _} =
      :timer.tc(fn ->
        submit(first, 1)
        submit(second, 2)
      end)

    # The processor only hands the jobs over; it never waits for Discord.
    assert elapsed_us < 500_000

    assert await_callback(second.batch_id, 800)["message_ids"] |> webhook_ids() == [fast]
    assert_receive {:acked, 2}, 800
    refute_received {:acked, 1}

    assert await_callback(first.batch_id, 3_000)["message_ids"] |> webhook_ids() == [slow]
    assert_receive {:acked, 1}, 1_000
  end

  test "messages to one channel keep their order when the first is slow" do
    # Two webhooks in the same channel, so the first send can be slow and the
    # second fast.
    channel = "shared-" <> uid()
    slow = webhook(delay_ms: @slow_ms)
    fast = webhook()
    first = job([target(slow, channel)])
    second = job([target(fast, channel)])

    submit(first, 1)
    submit(second, 2)

    await_callback(first.batch_id, 3_000)
    await_callback(second.batch_id, 3_000)

    [slow_request, fast_request] = requests_for([slow, fast])
    assert slow_request.webhook_id == slow
    assert fast_request.webhook_id == fast
    assert fast_request.received_at_ms - slow_request.received_at_ms >= @slow_ms - 50
  end

  test "a job is acknowledged only once every target is finished" do
    slow = webhook(delay_ms: @slow_ms)
    fast = webhook()
    job = job([target(slow), target(fast)])

    returned = submit(job, 5)

    assert returned.acknowledger == Broadway.NoopAcknowledger.init()
    refute_receive {:acked, 5}, @slow_ms - 200
    assert_receive {:acked, 5}, 2_000

    callback = await_callback(job.batch_id, 1_000)
    assert callback["message_ids"] |> webhook_ids() == Enum.sort([slow, fast])
  end

  test "a partition stops reading once it has its limit of unfinished jobs" do
    Application.put_env(:prism, :channel_max_inflight_jobs_per_partition, 1)
    slow = webhook(delay_ms: @slow_ms)
    fast = webhook()

    submit(job([target(slow)]), 1)
    {elapsed_us, _} = :timer.tc(fn -> submit(job([target(fast)]), 2) end)
    assert elapsed_us >= (@slow_ms - 300) * 1_000

    # Another partition is not held back.
    {other_us, _} = :timer.tc(fn -> submit(job([target(webhook(delay_ms: @slow_ms))]), 3, 9) end)
    assert other_us < 300_000

    assert_receive {:acked, 2}, 2_000
    assert_receive {:acked, 3}, 3_000
  end

  test "a job whose targets are all done already is acknowledged without sending" do
    done = webhook()
    job = job([target(done)])
    submit(job, 1)
    await_callback(job.batch_id, 2_000)
    assert_receive {:acked, 1}, 1_000
    MockDiscordServer.clear_requests()

    # Replayed after a restart: the checkpoint written after the send skips it.
    submit(job, 1)
    callback = await_callback(job.batch_id, 2_000)
    assert callback["message_ids"] |> webhook_ids() == [done]
    assert_receive {:acked, 1}, 1_000
    assert requests_for([done]) == []
  end

  test "a rate-limited target is postponed when its turn comes and reported as pending" do
    ready = webhook()
    blocked = webhook()
    block(blocked)
    job = job([target(ready), target(blocked)])

    submit(job, 1)

    callback = await_callback(job.batch_id, 2_000)
    assert webhook_ids(callback["message_ids"]) == [ready]
    assert callback["failures"] == []
    assert [%{"webhook_id" => ^blocked, "reason" => "rate_limited"}] = callback["pending"]
    assert Enum.map(requests_for([ready, blocked]), & &1.webhook_id) == [ready]
    assert_receive {:acked, 1}, 1_000
    assert drop_queued_retry(job.batch_id)
  end

  test "a send that crashes is reported as failed and the job still finishes" do
    channel = "shared-" <> uid()
    slow = webhook(delay_ms: @slow_ms)
    waiting = webhook()
    other = webhook()

    submit(job([target(slow, channel)]), 1)
    second = job([target(waiting, channel), target(other)])
    submit(second, 2)

    # The send waiting for the shared channel loses its sequencer and crashes.
    Process.sleep(200)
    Process.exit(Process.whereis(Prism.ChannelSequencer), :kill)

    callback = await_callback(second.batch_id, 2_000)
    assert webhook_ids(callback["message_ids"]) == [other]
    assert [%{"webhook_id" => ^waiting}] = callback["failures"]
    assert_receive {:acked, 2}, 1_000
    assert_receive {:acked, 1}, 2_000

    TestWait.eventually(fn ->
      assert Prism.ChannelDelivery.inflight({"prism.stream.jobs", 7}) == 0
      assert is_pid(Process.whereis(Prism.ChannelSequencer))
    end)
  end

  test "a slow job is logged with its time from origin to last send" do
    Application.put_env(:prism, :slow_delivery_warn_ms, 500)
    on_exit(fn -> Application.delete_env(:prism, :slow_delivery_warn_ms) end)
    channel = "shared-" <> uid()
    job = job([target(webhook(delay_ms: @slow_ms), channel)])
    behind = job([target(webhook(), channel)])

    log =
      ExUnit.CaptureLog.capture_log(fn ->
        submit(job, 1)
        submit(behind, 2)
        assert_receive {:acked, 2}, 3_000
      end)

    assert log =~ ~r/Slow delivery for batch #{job.batch_id}: \d+ms from origin to last send/

    assert log =~
             ~r/Slow delivery for batch #{behind.batch_id}: .*longest channel wait (1[0-9]{3})ms.*mode channels/
  end

  describe "calls lane" do
    test "each lane delivers only its own jobs" do
      call_hook = webhook()
      hub_hook = webhook()
      call = job([target(call_hook)])
      hub = job([target(hub_hook)])

      # Each lane hands the other's job back untouched, to be acknowledged unread.
      skipped_call = submit(call, 1, 7, key: "LOBBY:call-1", lane: :jobs)
      skipped_hub = submit(hub, 2, 7, key: "HUB:hub-1", lane: :calls)
      assert skipped_call.acknowledger == {TestAck, self(), %{offset: 1}}
      assert skipped_hub.acknowledger == {TestAck, self(), %{offset: 2}}
      Process.sleep(200)
      assert requests_for([call_hook, hub_hook]) == []

      submit(call, 1, 7, key: "LOBBY:call-1", lane: :calls)
      submit(hub, 2, 7, key: "HUB:hub-1", lane: :jobs)
      assert await_callback(call.batch_id, 2_000)["message_ids"] |> webhook_ids() == [call_hook]
      assert await_callback(hub.batch_id, 2_000)["message_ids"] |> webhook_ids() == [hub_hook]
    end

    test "a call is read and sent while hub jobs have used up their room" do
      Application.put_env(:prism, :channel_max_inflight_jobs, 1)
      submit(job([target(webhook(delay_ms: @slow_ms))]), 1, 7, key: "HUB:big")

      call_hook = webhook()
      call = job([target(call_hook)])

      {call_us, _} =
        :timer.tc(fn -> submit(call, 2, 9, key: "LOBBY:call-2", lane: :calls) end)

      assert call_us < 300_000
      assert await_callback(call.batch_id, 800)["message_ids"] |> webhook_ids() == [call_hook]
      assert_receive {:acked, 2}, 500
      refute_received {:acked, 1}

      # Another hub job still waits for the hub lane's room.
      {hub_us, _} = :timer.tc(fn -> submit(job([target(webhook())]), 3, 11, key: "HUB:other") end)
      assert hub_us >= (@slow_ms - 400) * 1_000
      assert_receive {:acked, 3}, 2_000
    end

    test "a call send does not queue behind hub sends for the rate cap" do
      Application.put_env(:prism, :global_max_rps, 10)
      now = System.monotonic_time(:microsecond)
      Prism.GlobalRate.reset(now)
      # Hub sends already hold the next 1.5 seconds of slots.
      for _ <- 1..15, do: Prism.GlobalRate.wait_us(10, now)

      call_hook = webhook()
      hub_hook = webhook()
      call = job([target(call_hook)])
      hub = job([target(hub_hook)])

      submit(hub, 1, 7, key: "HUB:busy")
      submit(call, 2, 9, key: "LOBBY:call-3", lane: :calls)

      assert await_callback(call.batch_id, 700)["message_ids"] |> webhook_ids() == [call_hook]
      assert requests_for([hub_hook]) == []
      assert_receive {:acked, 1}, 2_500
    end

    test "with the calls lane off, the jobs lane delivers call jobs" do
      Application.put_env(:prism, :calls_lane_enabled, false)
      call_hook = webhook()
      call = job([target(call_hook)])

      submit(call, 1, 7, key: "LOBBY:call-4")

      assert await_callback(call.batch_id, 2_000)["message_ids"] |> webhook_ids() == [call_hook]
    end
  end

  # ── Helpers ──────────────────────────────────────────────────────────

  # Random rather than System.unique_integer/1: that restarts with every test
  # run, and Redis keeps the last run's checkpoints, which would skip sends.
  defp uid, do: Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)

  # Only this test's requests: another file's leftover sends can still land.
  defp requests_for(webhook_ids),
    do: Enum.filter(MockDiscordServer.requests(), &(&1.webhook_id in webhook_ids))

  # An exhausted bucket that resets well past the defer threshold.
  defp block(webhook_id) do
    reset_at = System.monotonic_time(:millisecond) + 60_000
    :ok = Prism.RateLimit.Bucket.update(webhook_id, "post", 5, 0, reset_at)
  end

  defp drop_queued_retry(batch_id) do
    zset = Prism.Config.delayed_zset_key()
    {:ok, members} = Prism.Helpers.redix_command(["ZRANGE", zset, "0", "-1"])
    member = Enum.find(members, &(Jason.decode!(&1)["batch_id"] == batch_id))
    member && Prism.Helpers.redix_command(["ZREM", zset, member])
  end

  defp webhook(opts \\ []) do
    id = uid()

    MockDiscordServer.stub(id, %{
      status: 200,
      headers: [
        {"x-ratelimit-limit", "50"},
        {"x-ratelimit-remaining", "49"},
        {"x-ratelimit-reset-after", "1.0"}
      ],
      body: Jason.encode!(%{id: "copy-" <> id}),
      delay_ms: Keyword.get(opts, :delay_ms)
    })

    on_exit(fn ->
      Prism.Helpers.redix_command([
        "DEL",
        Prism.RateLimit.Bucket.bucket_key(id, "post")
      ])
    end)

    id
  end

  defp target(webhook_id, channel_id \\ nil) do
    %Prism.PrismTarget{
      webhook_id: webhook_id,
      webhook_token: "token",
      channel_id: channel_id || "channel-" <> webhook_id,
      guild_id: "guild-" <> webhook_id
    }
  end

  defp job(targets) do
    struct!(Prism.PrismStreamPayload,
      batch_id: "batch-" <> uid(),
      action: "execute",
      action_id: "019f603b-227b-78b2-909e-47717b9b5765",
      message_id: "source-" <> uid(),
      payload: Jason.encode!(%{"content" => "hello"}),
      targets: targets,
      shard_index: 0,
      shard_count: 1
    )
  end

  # `key:` is the Kafka key Polarizer sets (`HUB:<id>` or `LOBBY:<id>`) and
  # `lane:` the pipeline reading it.
  defp submit(payload, offset, partition \\ 7, opts \\ []) do
    {:ok, iodata, _size} = Prism.PrismStreamPayload.encode(payload)
    metadata = %{topic: "prism.stream.jobs", partition: partition, offset: offset}

    message = %Broadway.Message{
      data: IO.iodata_to_binary(iodata),
      metadata: if(opts[:key], do: Map.put(metadata, :key, opts[:key]), else: metadata),
      acknowledger: {TestAck, self(), %{offset: offset}}
    }

    Prism.FanoutBroadway.handle_message(:default, message, %{
      lane: Keyword.get(opts, :lane, :jobs)
    })
  end

  # Batch callbacks are plain JSON; other events on this transport are protobuf
  # or carry no message_ids. Callbacks for other batches are kept for later.
  defp await_callback(batch_id, timeout) do
    seen = Process.get(:seen_callbacks, %{})

    case Map.pop(seen, batch_id) do
      {nil, _} ->
        receive do
          {:published, _stream, published, _headers} ->
            case Jason.decode(published) do
              {:ok, %{"batch_id" => id, "message_ids" => _} = callback} ->
                Process.put(:seen_callbacks, Map.put(seen, id, callback))

              _ ->
                :ok
            end

            await_callback(batch_id, timeout)
        after
          timeout -> flunk("no batch callback for #{batch_id} within #{timeout}ms")
        end

      {callback, rest} ->
        Process.put(:seen_callbacks, rest)
        callback
    end
  end

  defp webhook_ids(entries), do: entries |> Enum.map(& &1["webhook_id"]) |> Enum.sort()
end
