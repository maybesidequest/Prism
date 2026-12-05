defmodule Prism.ShardCallbackTest.CaptureTransport do
  @behaviour Prism.EventBus.Transport.Behaviour

  def publish(stream, payload, _maxlen, headers) do
    send(
      Application.fetch_env!(:prism, :shard_capture_pid),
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

defmodule Prism.ShardCallbackTest do
  @moduledoc """
  The bot rejects a callback that does not cover every target of its batch
  unless the callback carries `shard_count`. These tests run real jobs through
  the consumer and check what the bot receives.
  """
  use ExUnit.Case, async: false

  alias Prism.RateLimit.Bucket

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
    keys = [
      :event_bus_transport_backend,
      :shard_capture_pid,
      :preflight_batching_enabled,
      :backpressure_enabled
    ]

    previous = Map.new(keys, &{&1, Application.fetch_env(:prism, &1)})

    Application.put_env(
      :prism,
      :event_bus_transport_backend,
      Prism.ShardCallbackTest.CaptureTransport
    )

    Application.put_env(:prism, :shard_capture_pid, self())
    Application.put_env(:prism, :preflight_batching_enabled, true)
    # Other test files leave the worker marked unhealthy, which would requeue
    # these jobs instead of sending them.
    Application.put_env(:prism, :backpressure_enabled, false)
    MockDiscordServer.reset()
    # A global rate limit left by another test file would hold every send.
    Prism.Helpers.redix_command(["DEL", Bucket.global_key()])

    on_exit(fn ->
      Enum.each(previous, fn
        {key, {:ok, value}} -> Application.put_env(:prism, key, value)
        {key, :error} -> Application.delete_env(:prism, key)
      end)
    end)

    :ok
  end

  test "a shard of a split batch names itself, even with nothing postponed" do
    [first, second] = webhooks(2)

    callback = deliver(job([first, second], shard_index: 1, shard_count: 3))

    assert callback["shard_index"] == 1
    assert callback["shard_count"] == 3
    assert callback["pending"] == []
    assert reported(callback, "message_ids") == Enum.sort([first, second])
  end

  test "a postponed target in a split batch is listed as pending" do
    [ready, blocked] = webhooks(2)
    block(blocked)

    callback = deliver(job([ready, blocked], shard_index: 0, shard_count: 2))

    assert callback["shard_count"] == 2
    assert reported(callback, "message_ids") == [ready]
    assert reported(callback, "failures") == []

    assert [
             %{
               "webhook_id" => ^blocked,
               "channel_id" => channel_id,
               "guild_id" => guild_id,
               "reason" => "rate_limited"
             }
           ] = callback["pending"]

    assert channel_id == "channel-" <> blocked
    assert guild_id == "guild-" <> blocked
  end

  # The preflight sees only a short global wait, so the send waits for it, then
  # finds its own webhook blocked for a minute and is postponed at send time.
  test "a target postponed after waiting for its turn is listed as pending" do
    [ready, blocked] = webhooks(2)
    block(blocked)
    reset_at = System.monotonic_time(:millisecond) + 300
    :ok = Bucket.update_global(50, 0, reset_at)
    on_exit(fn -> Prism.Helpers.redix_command(["DEL", Bucket.global_key()]) end)

    callback = deliver(job([ready, blocked], shard_index: 0, shard_count: 2))

    assert reported(callback, "message_ids") == [ready]
    assert reported(callback, "failures") == []
    assert reported(callback, "pending") == [blocked]
  end

  test "a shard whose targets are all postponed still reports" do
    [blocked] = webhooks(1)
    block(blocked)

    callback = deliver(job([blocked], shard_index: 1, shard_count: 2))

    assert callback["message_ids"] == []
    assert callback["failures"] == []
    assert reported(callback, "pending") == [blocked]
  end

  test "an unsplit batch with nothing postponed keeps the whole-batch callback" do
    [only] = webhooks(1)

    callback = deliver(job([only], shard_index: 0, shard_count: 1))

    assert reported(callback, "message_ids") == [only]
    refute Map.has_key?(callback, "shard_index")
    refute Map.has_key?(callback, "shard_count")
    refute Map.has_key?(callback, "pending")
  end

  test "an unsplit batch with a postponed target reports it as pending" do
    [ready, blocked] = webhooks(2)
    block(blocked)

    callback = deliver(job([ready, blocked], shard_index: 0, shard_count: 1))

    assert callback["shard_index"] == 0
    assert callback["shard_count"] == 1
    assert reported(callback, "message_ids") == [ready]
    assert reported(callback, "pending") == [blocked]
  end

  test "a job from a producer without shard_count gets the old callback" do
    [ready, blocked] = webhooks(2)
    block(blocked)

    callback = deliver(job([ready, blocked], shard_index: 0))

    assert reported(callback, "message_ids") == [ready]
    refute Map.has_key?(callback, "shard_index")
    refute Map.has_key?(callback, "shard_count")
    refute Map.has_key?(callback, "pending")
  end

  # Postponing a send is only safe to report as pending if the copy still goes
  # out later and gets its own report.
  test "a postponed copy is sent later and reported on its own" do
    [blocked] = webhooks(1)
    block(blocked)
    job = job([blocked], shard_index: 1, shard_count: 2)
    [target] = job.targets
    overrides = Jason.encode!(%{"username" => "Relay"})
    job = %{job | targets: [%{target | overrides: overrides}]}

    deliver(job)
    assert MockDiscordServer.requests() == []

    retry = queued_retry(job.batch_id)
    Prism.Helpers.redix_command(["DEL", Bucket.bucket_key(blocked, "post")])
    now = System.system_time(:millisecond)
    Prism.DiscordWorker.process_retry(retry, now, now)

    report = await_callback(job.batch_id)
    assert report["status"] == "partial_retry"
    assert report["parent_message_id"] == job.message_id
    assert reported(report, "failures") == []

    copy = "copy-" <> blocked
    channel = "channel-" <> blocked

    assert [%{"webhook_id" => ^blocked, "message_id" => ^copy, "channel_id" => ^channel}] =
             report["message_ids"]

    assert [%{body: %{"content" => "hello", "username" => "Relay"}}] =
             MockDiscordServer.requests()
  end

  # Ids are unique per run so rate-limit and checkpoint keys never collide.
  defp webhooks(count),
    do: Enum.map(1..count, fn _ -> "#{System.unique_integer([:positive])}" end)

  # An exhausted bucket that resets well past the defer threshold.
  defp block(webhook_id) do
    reset_at = System.monotonic_time(:millisecond) + 60_000
    :ok = Bucket.update(webhook_id, "post", 5, 0, reset_at)
    on_exit(fn -> Prism.Helpers.redix_command(["DEL", Bucket.bucket_key(webhook_id, "post")]) end)
  end

  defp job(webhook_ids, fields) do
    targets =
      Enum.map(webhook_ids, fn id ->
        MockDiscordServer.stub_ok(id, "copy-" <> id)

        %Prism.PrismTarget{
          webhook_id: id,
          webhook_token: "token",
          channel_id: "channel-" <> id,
          guild_id: "guild-" <> id
        }
      end)

    struct!(
      Prism.PrismStreamPayload,
      [
        batch_id: "batch-#{System.unique_integer([:positive])}",
        action: "execute",
        action_id: "019f603b-227b-78b2-909e-47717b9b5765",
        message_id: "source-#{System.unique_integer([:positive])}",
        payload: Jason.encode!(%{"content" => "hello"}),
        targets: targets
      ] ++ fields
    )
  end

  defp deliver(payload) do
    {:ok, iodata, _size} = Prism.PrismStreamPayload.encode(payload)

    message = %Broadway.Message{
      data: IO.iodata_to_binary(iodata),
      metadata: %{},
      acknowledger: {Broadway.NoopAcknowledger, nil, nil}
    }

    Prism.FanoutBroadway.handle_message(:default, message, %{})

    await_callback(payload.batch_id)
  end

  defp queued_retry(batch_id) do
    zset = Prism.Config.delayed_zset_key()
    {:ok, members} = Prism.Helpers.redix_command(["ZRANGE", zset, "0", "-1"])
    member = Enum.find(members, &(Jason.decode!(&1)["batch_id"] == batch_id))
    assert member, "no queued retry for #{batch_id}"
    Prism.Helpers.redix_command(["ZREM", zset, member])
    Jason.decode!(member)
  end

  defp await_callback(batch_id) do
    receive do
      {:published, _stream, published, _headers} ->
        # The batch callback is plain JSON; the other events on this transport
        # are protobuf or carry no message_ids.
        case Jason.decode(published) do
          {:ok, %{"batch_id" => ^batch_id, "message_ids" => _} = callback} -> callback
          _ -> await_callback(batch_id)
        end
    after
      5_000 -> flunk("no batch callback for #{batch_id}")
    end
  end

  defp reported(callback, field),
    do: callback[field] |> Enum.map(& &1["webhook_id"]) |> Enum.sort()
end
