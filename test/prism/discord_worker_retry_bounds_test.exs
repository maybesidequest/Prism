defmodule Prism.DiscordWorkerRetryBoundsTest.CaptureTransport do
  @behaviour Prism.EventBus.Transport.Behaviour

  def publish(stream, payload, _maxlen, headers) do
    send(
      Application.fetch_env!(:prism, :retry_bounds_capture_pid),
      {:published, stream, payload, headers}
    )

    :ok
  end

  def create_consumer_group(_stream, _consumer_group), do: :ok
  def read_batch(_stream, _consumer_group, _consumer_name, _block_ms, _batch_size), do: {:ok, []}
  def ack(_stream, _consumer_group, _ids), do: :ok
  def claim_stale(_stream, _consumer_group, _consumer_name, _idle_ms, _count), do: []
  def system_name, do: "retry_bounds_capture"
end

defmodule Prism.DiscordWorkerRetryBoundsTest do
  use ExUnit.Case, async: false

  alias Prism.DiscordWorker
  alias Prism.DiscordWorker.Retry
  alias Prism.RateLimit.Bucket

  @moduletag :capture_log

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
      :retry_bounds_capture_pid,
      :preflight_batching_enabled,
      :backpressure_enabled,
      :rate_limit_max_retries,
      :congestion_max_retries,
      :retry_max_age_ms,
      :congestion_control_enabled,
      :cancel_checker_enabled
    ]

    previous = Map.new(keys, &{&1, Application.fetch_env(:prism, &1)})

    Application.put_env(
      :prism,
      :event_bus_transport_backend,
      Prism.DiscordWorkerRetryBoundsTest.CaptureTransport
    )

    Application.put_env(:prism, :retry_bounds_capture_pid, self())
    Application.put_env(:prism, :preflight_batching_enabled, true)
    Application.put_env(:prism, :backpressure_enabled, false)
    Application.put_env(:prism, :cancel_checker_enabled, true)

    MockDiscordServer.reset()
    Prism.Helpers.redix_command(["DEL", Bucket.global_key()])

    on_exit(fn ->
      Enum.each(previous, fn
        {key, {:ok, value}} -> Application.put_env(:prism, key, value)
        {key, :error} -> Application.delete_env(:prism, key)
      end)
    end)

    :ok
  end

  describe "config defaults" do
    test "exposes expected retry bound defaults" do
      assert Prism.Config.rate_limit_max_retries() == 8
      assert Prism.Config.congestion_max_retries() == 8
      assert Prism.Config.retry_max_age_ms() == 120_000
    end
  end

  describe "Retry.spawn_retry backwards compatibility and metadata propagation" do
    test "13-arg call defaults first_enqueued_at_ms to current time" do
      batch_id = unique("legacy_retry")
      before = System.system_time(:millisecond)

      assert :ok ==
               Retry.spawn_retry(
                 "execute",
                 %{"webhook_id" => "wh1", "channel_id" => "ch1"},
                 :post,
                 "http://localhost:4002/api/webhooks/wh1/tok",
                 [{"Content-Type", "application/json"}],
                 ~s({"content":"hi"}),
                 "wh1",
                 nil,
                 batch_id,
                 60_000,
                 1,
                 "parent-1",
                 :rate_limited
               )

      after_ms = System.system_time(:millisecond)
      payload = pop_queued_retry(batch_id)

      assert payload["first_enqueued_at_ms"] >= before
      assert payload["first_enqueued_at_ms"] <= after_ms
      refute Map.has_key?(payload, "hub_id")
      refute Map.has_key?(payload, "author_id")
    end

    test "maps congestion_backoff and retry_expired to clean strings" do
      assert Prism.ErrorMapping.to_error_info(:congestion_backoff) ==
               {"congestion_backoff", "transient", %{}}

      assert Prism.ErrorMapping.to_error_info(:retry_expired) ==
               {"retry_expired", "transient", %{}}
    end

    test "14-arg call propagates first_enqueued_at_ms, hub_id, and author_id" do
      batch_id = unique("meta_retry")
      enqueued = System.system_time(:millisecond) - 12_345

      assert :ok ==
               Retry.spawn_retry(
                 "execute",
                 %{"webhook_id" => "wh1", "channel_id" => "ch1"},
                 :post,
                 "http://localhost:4002/api/webhooks/wh1/tok",
                 [{"Content-Type", "application/json"}],
                 ~s({"content":"hi"}),
                 "wh1",
                 nil,
                 batch_id,
                 60_000,
                 2,
                 "parent-1",
                 :rate_limited,
                 first_enqueued_at_ms: enqueued,
                 hub_id: "hub-abc",
                 author_id: "user-xyz"
               )

      payload = pop_queued_retry(batch_id)
      assert payload["first_enqueued_at_ms"] == enqueued
      assert payload["hub_id"] == "hub-abc"
      assert payload["author_id"] == "user-xyz"
    end
  end

  describe "process_retry bounds on pre-flight should_defer" do
    test "reschedules with incremented attempt and preserves metadata when within bounds" do
      webhook_id = unique("wh")
      block(webhook_id)
      now = System.system_time(:millisecond)

      payload =
        retry_payload(webhook_id,
          attempt: 2,
          first_enqueued_at_ms: now - 1_000,
          hub_id: "hub-1",
          author_id: "user-1"
        )

      DiscordWorker.process_retry(payload, now, now)

      queued = pop_queued_retry(payload["batch_id"])
      assert queued["attempt"] == 3
      assert queued["first_enqueued_at_ms"] == now - 1_000
      assert queued["hub_id"] == "hub-1"
      assert queued["author_id"] == "user-1"
      assert queued["reason"] == "rate_limited"
    end

    test "emits partial failure callback with :rate_limited at max retries" do
      webhook_id = unique("wh")
      block(webhook_id)
      Application.put_env(:prism, :rate_limit_max_retries, 3)
      now = System.system_time(:millisecond)

      payload = retry_payload(webhook_id, attempt: 3, first_enqueued_at_ms: now)
      DiscordWorker.process_retry(payload, now, now)

      assert find_queued_retry(payload["batch_id"]) == nil
      callback = await_callback(payload["batch_id"])
      assert callback["status"] == "partial_retry"
      assert [%{"error" => "rate_limited"}] = callback["failures"]
    end

    test "emits partial failure callback with :retry_expired when older than retry_max_age_ms" do
      webhook_id = unique("wh")
      block(webhook_id)
      Application.put_env(:prism, :retry_max_age_ms, 5_000)
      now = System.system_time(:millisecond)

      payload = retry_payload(webhook_id, attempt: 1, first_enqueued_at_ms: now - 10_000)
      DiscordWorker.process_retry(payload, now, now)

      assert find_queued_retry(payload["batch_id"]) == nil
      callback = await_callback(payload["batch_id"])
      assert callback["status"] == "partial_retry"
      assert [%{"error" => "retry_expired"}] = callback["failures"]
    end

    test "exempts :delete from max retries and age expiry on pre-flight defer" do
      webhook_id = unique("wh")
      block(webhook_id, "delete")
      Application.put_env(:prism, :rate_limit_max_retries, 2)
      Application.put_env(:prism, :retry_max_age_ms, 5_000)
      now = System.system_time(:millisecond)

      payload =
        retry_payload(webhook_id,
          action: "delete",
          method: "delete",
          attempt: 10,
          first_enqueued_at_ms: now - 60_000
        )

      DiscordWorker.process_retry(payload, now, now)

      queued = pop_queued_retry(payload["batch_id"])
      assert queued["attempt"] == 11
      assert queued["action"] == "delete"
    end
  end

  describe "process_retry bounds on :rate_limited and :congestion_backoff HTTP outcomes" do
    test "stops retrying HTTP 429 at rate_limit_max_retries" do
      webhook_id = unique("wh")
      MockDiscordServer.stub_discord_per_webhook_429(webhook_id, retry_after_sec: 1.0)
      Application.put_env(:prism, :rate_limit_max_retries, 2)
      now = System.system_time(:millisecond)

      payload = retry_payload(webhook_id, attempt: 2, first_enqueued_at_ms: now)
      DiscordWorker.process_retry(payload, now, now)

      assert find_queued_retry(payload["batch_id"]) == nil
      callback = await_callback(payload["batch_id"])
      assert [%{"error" => "rate_limited"}] = callback["failures"]
    end

    test "stops retrying HTTP 429 when expired" do
      webhook_id = unique("wh")
      MockDiscordServer.stub_discord_per_webhook_429(webhook_id, retry_after_sec: 1.0)
      Application.put_env(:prism, :retry_max_age_ms, 5_000)
      now = System.system_time(:millisecond)

      payload = retry_payload(webhook_id, attempt: 1, first_enqueued_at_ms: now - 10_000)
      DiscordWorker.process_retry(payload, now, now)

      assert find_queued_retry(payload["batch_id"]) == nil
      callback = await_callback(payload["batch_id"])
      assert [%{"error" => "retry_expired"}] = callback["failures"]
    end

    test "exempts :delete from expiry on HTTP 429" do
      webhook_id = unique("wh")
      MockDiscordServer.stub_discord_per_webhook_429(webhook_id, retry_after_sec: 1.0)
      Application.put_env(:prism, :retry_max_age_ms, 5_000)
      Application.put_env(:prism, :rate_limit_max_retries, 1)
      now = System.system_time(:millisecond)

      payload =
        retry_payload(webhook_id,
          action: "delete",
          method: "delete",
          attempt: 5,
          first_enqueued_at_ms: now - 60_000
        )

      DiscordWorker.process_retry(payload, now, now)

      queued = pop_queued_retry(payload["batch_id"])
      assert queued["attempt"] == 6
      assert queued["reason"] == "rate_limited"
    end

    test "stops retrying :congestion_backoff at congestion_max_retries and on expiry" do
      prev_atomics = :persistent_term.get(:prism_cwnd_atomics, :missing)

      :persistent_term.put(:prism_cwnd_atomics, :atomics.new(3, signed: true))
      Application.put_env(:prism, :congestion_control_enabled, true)
      Application.put_env(:prism, :congestion_max_retries, 2)

      on_exit(fn ->
        case prev_atomics do
          :missing -> :persistent_term.erase(:prism_cwnd_atomics)
          val -> :persistent_term.put(:prism_cwnd_atomics, val)
        end
      end)

      now = System.system_time(:millisecond)
      webhook_id = unique("wh")

      payload_max = retry_payload(webhook_id, attempt: 2, first_enqueued_at_ms: now)
      DiscordWorker.process_retry(payload_max, now, now)

      assert find_queued_retry(payload_max["batch_id"]) == nil
      cb_max = await_callback(payload_max["batch_id"])
      assert [%{"error" => "congestion_backoff"}] = cb_max["failures"]

      Application.put_env(:prism, :retry_max_age_ms, 5_000)
      payload_expired = retry_payload(webhook_id, attempt: 1, first_enqueued_at_ms: now - 10_000)
      DiscordWorker.process_retry(payload_expired, now, now)

      assert find_queued_retry(payload_expired["batch_id"]) == nil
      cb_expired = await_callback(payload_expired["batch_id"])
      assert [%{"error" => "retry_expired"}] = cb_expired["failures"]
    end
  end

  describe "hub and author watermark cancellation in process_retry and FanoutBroadway" do
    test "process_retry skips non-delete retry cancelled by hub watermark" do
      webhook_id = unique("wh")
      hub_id = unique("hub")
      now = System.system_time(:millisecond)
      MockDiscordServer.stub_ok(webhook_id, "copy-1")

      set_temp_key("prism:cancel:hub:#{hub_id}", Integer.to_string(now))

      payload =
        retry_payload(webhook_id,
          hub_id: hub_id,
          first_enqueued_at_ms: now - 1_000
        )

      DiscordWorker.process_retry(payload, now, now)

      assert MockDiscordServer.requests() == []
      assert find_queued_retry(payload["batch_id"]) == nil
    end

    test "process_retry skips non-delete retry cancelled by user watermark" do
      webhook_id = unique("wh")
      hub_id = unique("hub")
      author_id = unique("user")
      now = System.system_time(:millisecond)
      MockDiscordServer.stub_ok(webhook_id, "copy-1")

      set_temp_key("prism:cancel:user:#{hub_id}:#{author_id}", Integer.to_string(now))

      payload =
        retry_payload(webhook_id,
          hub_id: hub_id,
          author_id: author_id,
          first_enqueued_at_ms: now - 500
        )

      DiscordWorker.process_retry(payload, now, now)

      assert MockDiscordServer.requests() == []
      assert find_queued_retry(payload["batch_id"]) == nil
    end

    test "process_retry exempts delete retries from watermark cancellation" do
      webhook_id = unique("wh")
      hub_id = unique("hub")
      now = System.system_time(:millisecond)
      MockDiscordServer.stub_ok(webhook_id, "copy-1")

      set_temp_key("prism:cancel:hub:#{hub_id}", Integer.to_string(now + 10_000))

      payload =
        retry_payload(webhook_id,
          action: "delete",
          method: "delete",
          hub_id: hub_id,
          first_enqueued_at_ms: now - 1_000
        )

      DiscordWorker.process_retry(payload, now, now)

      assert length(MockDiscordServer.requests()) == 1
    end

    test "process_retry does not cancel legacy retry missing first_enqueued_at_ms" do
      webhook_id = unique("wh")
      hub_id = unique("hub")
      now = System.system_time(:millisecond)
      MockDiscordServer.stub_ok(webhook_id, "copy-1")

      set_temp_key("prism:cancel:hub:#{hub_id}", Integer.to_string(now - 500))

      payload =
        retry_payload(webhook_id, hub_id: hub_id)
        |> Map.delete("first_enqueued_at_ms")

      DiscordWorker.process_retry(payload, now, now)

      assert length(MockDiscordServer.requests()) == 1
    end

    test "FanoutBroadway cancels non-delete batch matching hub or user watermark and propagates metadata on defer" do
      webhook_id = unique("wh")
      hub_id = unique("hub")
      author_id = unique("user")
      now = System.system_time(:millisecond)

      set_temp_key("prism:cancel:user:#{hub_id}:#{author_id}", Integer.to_string(now + 5_000))

      cancelled_job = %Prism.PrismStreamPayload{
        batch_id: unique("batch_cancel"),
        action: "execute",
        action_id: "019f603b-227b-78b2-909e-47717b9b5765",
        message_id: unique("msg"),
        hub_id: hub_id,
        metadata: %Prism.PrismStreamMetadata{author_id: author_id},
        payload: Jason.encode!(%{"content" => "hello"}),
        targets: [
          %Prism.PrismTarget{
            webhook_id: webhook_id,
            webhook_token: "token",
            channel_id: "ch-#{webhook_id}"
          }
        ]
      }

      {:ok, iodata, _size} = Prism.PrismStreamPayload.encode(cancelled_job)

      message = %Broadway.Message{
        data: IO.iodata_to_binary(iodata),
        metadata: %{
          headers: [{"interchat-origin-time-ms", Integer.to_string(now)}]
        },
        acknowledger: {Broadway.NoopAcknowledger, nil, nil}
      }

      Prism.FanoutBroadway.handle_message(:default, message, %{})
      assert MockDiscordServer.requests() == []

      # Non-cancelled hub/author propagates metadata to deferred retry
      other_wh = unique("wh")
      other_hub = unique("hub")
      other_author = unique("user")
      block(other_wh)

      deferred_job = %Prism.PrismStreamPayload{
        batch_id: unique("batch_defer"),
        action: "execute",
        action_id: "019f603b-227b-78b2-909e-47717b9b5766",
        message_id: unique("msg"),
        hub_id: other_hub,
        metadata: %Prism.PrismStreamMetadata{author_id: other_author},
        payload: Jason.encode!(%{"content" => "hello"}),
        shard_index: 0,
        shard_count: 1,
        targets: [
          %Prism.PrismTarget{
            webhook_id: other_wh,
            webhook_token: "token",
            channel_id: "ch-#{other_wh}"
          }
        ]
      }

      {:ok, deferred_iodata, _size} = Prism.PrismStreamPayload.encode(deferred_job)

      deferred_msg = %Broadway.Message{
        data: IO.iodata_to_binary(deferred_iodata),
        metadata: %{
          headers: [{"interchat-origin-time-ms", Integer.to_string(now - 2_000)}]
        },
        acknowledger: {Broadway.NoopAcknowledger, nil, nil}
      }

      Prism.FanoutBroadway.handle_message(:default, deferred_msg, %{})
      _callback = await_callback(deferred_job.batch_id)

      queued = pop_queued_retry(deferred_job.batch_id)
      assert queued["hub_id"] == other_hub
      assert queued["author_id"] == other_author
      assert queued["first_enqueued_at_ms"] == now - 2_000
    end
  end

  defp unique(prefix), do: "#{prefix}_#{System.unique_integer([:positive])}"

  defp set_temp_key(key, value) do
    Prism.Helpers.redix_command(["SET", key, value])
    on_exit(fn -> Prism.Helpers.redix_command(["DEL", key]) end)
  end

  defp block(webhook_id, method \\ "post") do
    reset_at = System.monotonic_time(:millisecond) + 60_000
    :ok = Bucket.update(webhook_id, method, 5, 0, reset_at)
    on_exit(fn -> Prism.Helpers.redix_command(["DEL", Bucket.bucket_key(webhook_id, method)]) end)
  end

  defp retry_payload(webhook_id, opts) do
    action = Keyword.get(opts, :action, "execute")
    method = Keyword.get(opts, :method, "post")
    batch_id = Keyword.get(opts, :batch_id, unique("batch"))
    attempt = Keyword.get(opts, :attempt, 1)
    message_id = if action == "delete", do: "discord-msg-1", else: nil

    %{
      "action" => action,
      "target" => %{
        "webhook_id" => webhook_id,
        "channel_id" => "ch-#{webhook_id}",
        "message_id" => message_id
      },
      "method" => method,
      "url" => "http://localhost:4002/api/webhooks/#{webhook_id}/token",
      "headers" => %{"Content-Type" => "application/json"},
      "body" => if(action == "delete", do: nil, else: ~s({"content":"hi"})),
      "webhook_id" => webhook_id,
      "message_id" => message_id,
      "batch_id" => batch_id,
      "attempt" => attempt,
      "parent_msg_id" => unique("parent"),
      "reason" => "rate_limited",
      "first_enqueued_at_ms" => Keyword.get(opts, :first_enqueued_at_ms),
      "hub_id" => Keyword.get(opts, :hub_id),
      "author_id" => Keyword.get(opts, :author_id)
    }
    |> Map.reject(fn {_k, v} -> is_nil(v) end)
  end

  defp find_queued_retry(batch_id) do
    zset = Prism.Config.delayed_zset_key()
    {:ok, members} = Prism.Helpers.redix_command(["ZRANGE", zset, "0", "-1"])

    Enum.find_value(members, fn raw ->
      decoded = Jason.decode!(raw)
      if decoded["batch_id"] == batch_id, do: {raw, decoded}
    end)
  end

  defp pop_queued_retry(batch_id) do
    case find_queued_retry(batch_id) do
      {raw, decoded} ->
        Prism.Helpers.redix_command(["ZREM", Prism.Config.delayed_zset_key(), raw])
        decoded

      nil ->
        flunk("no queued retry for #{batch_id}")
    end
  end

  defp await_callback(batch_id) do
    receive do
      {:published, _stream, published, _headers} ->
        case Jason.decode(published) do
          {:ok, %{"batch_id" => ^batch_id, "message_ids" => _} = callback} -> callback
          _ -> await_callback(batch_id)
        end
    after
      5_000 -> flunk("no callback received for #{batch_id}")
    end
  end
end
