defmodule Prism.FanoutBroadway.Batch do
  @moduledoc """
  Batch processing: fans out webhook targets with bounded concurrency,
  aggregates results, stores reply index, and publishes callbacks to Redis.
  """
  alias Prism.Helpers

  require Logger
  require OpenTelemetry.Tracer

  @doc """
  Processes a batch of webhook targets asynchronously, aggregates results,
  publishes callback stream and SSE events, and broadcasts to pg.
  """
  @spec process_batch(
          String.t(),
          String.t(),
          map(),
          [map()],
          integer(),
          integer(),
          String.t() | nil,
          map(),
          String.t() | nil,
          integer(),
          integer() | nil,
          keyword()
        ) :: :ok
  def process_batch(
        action,
        batch_id,
        discord_payload,
        targets,
        polled_at,
        enqueued_at,
        parent_message_id,
        payload_metadata,
        root_hub_id,
        shard_index,
        shard_count \\ nil,
        opts \\ []
      ) do
    # Channels mode: `sequencer` maps each target to its {channel_id, ticket} in
    # Prism.ChannelSequencer, and each send waits for its channel's turn.
    sequencer = Keyword.get(opts, :sequencer)
    skip_checkpoint_write = not Keyword.get(opts, :checkpoint_each, false)
    include_parent_message_id = Prism.Config.callback_include_parent_message_id?()
    hub_id = non_empty(root_hub_id)
    author_id = non_empty(is_map(payload_metadata) && Map.get(payload_metadata, "author_id"))
    retry_meta = [hub_id: hub_id, author_id: author_id]

    queue_time = polled_at - enqueued_at

    Logger.debug(
      "Started batch #{batch_id} (Queue Time: #{queue_time}ms, Targets: #{length(targets)})"
    )

    queue_warn = Prism.Config.queue_time_warn_ms()

    if queue_time > queue_warn do
      Logger.warning(
        "High queue time for batch #{batch_id}: #{queue_time}ms (Targets: #{length(targets)})"
      )
    end

    # Sends report how long they waited for their channel's earlier messages
    # to this process, tagged with this ref; see max_channel_wait/1.
    wait_ref = make_ref()
    job_pid = self()
    preflight_enabled = Prism.Config.preflight_batching_enabled?()
    defer_threshold = Prism.Config.rate_limit_defer_threshold_ms()
    batch_max_concurrency = Prism.Config.batch_max_concurrency()

    {targets_to_process, preflight_done_targets, deferred_outcomes} =
      if preflight_enabled do
        case Prism.FanoutBroadway.Preflight.run(targets, action, batch_id,
               rate_limits: is_nil(sequencer)
             ) do
          {:ok, preflights} ->
            {ready, deferred, done} =
              Enum.reduce(preflights, {[], [], []}, fn pf, {r_acc, d_acc, dn_acc} ->
                case pf.preflight.checkpoint do
                  {:done} ->
                    {r_acc, d_acc, [{:done, pf} | dn_acc]}

                  {:ok, msg_id} ->
                    {r_acc, d_acc, [{:ok, msg_id, pf} | dn_acc]}

                  :not_found ->
                    case pf.preflight.rate_limit do
                      {:blocked, ttl} when ttl > defer_threshold ->
                        {r_acc, [Map.put(pf, :delay_ms, ttl) | d_acc], dn_acc}

                      _ ->
                        {[pf | r_acc], d_acc, dn_acc}
                    end
                end
              end)

            parent_msg_id = if action == "execute", do: parent_message_id, else: nil

            deferred_outcomes =
              Enum.map(deferred, fn pf ->
                target = pf.target
                webhook_id = Map.get(target, "webhook_id")
                message_id = Map.get(target, "message_id")

                base_url =
                  "#{Prism.Config.discord_base_url()}/api/webhooks/#{webhook_id}/#{Map.get(target, "webhook_token")}"

                thread_id = Map.get(target, "thread_id")

                case Prism.DiscordWorker.HTTP.build_request(
                       action,
                       base_url,
                       message_id,
                       thread_id
                     ) do
                  {:ok, method, url} ->
                    body =
                      case Helpers.merge_overrides(discord_payload, target, action) do
                        nil -> nil
                        merged -> Jason.encode_to_iodata!(merged)
                      end

                    case Prism.DiscordWorker.Retry.spawn_retry(
                           action,
                           target,
                           method,
                           url,
                           [{"Content-Type", "application/json"}],
                           body,
                           webhook_id,
                           message_id,
                           batch_id,
                           pf.delay_ms,
                           1,
                           parent_msg_id,
                           :rate_limited,
                           first_enqueued_at_ms: enqueued_at,
                           hub_id: hub_id,
                           author_id: author_id
                         ) do
                      :ok ->
                        {:pending, Map.put(target_info(target), "reason", "rate_limited")}

                      {:error, _} ->
                        {:failed, failure_info(target, {:rate_limited, pf.delay_ms})}
                    end

                  {:error, reason} ->
                    {:failed, failure_info(target, reason)}
                end
              end)

            # Targets that will not be sent now give up their place in the
            # channel straight away, so later messages are not held behind them.
            release_turns(sequencer, Enum.map(deferred, & &1.target))
            release_turns(sequencer, Enum.map(done, &elem(&1, tuple_size(&1) - 1).target))

            {ready, done, deferred_outcomes}

          {:error, _reason} ->
            # Each send then checks its own checkpoint and rate limit. Keep the
            # preflight shape, which the sends and the aggregation below expect.
            fallback =
              Enum.map(targets, fn target ->
                %{target: target, webhook_id: Map.get(target, "webhook_id"), preflight: nil}
              end)

            {fallback, [], []}
        end
      else
        {targets, [], []}
      end

    pre_encoded_body =
      if action != "delete" and is_map(discord_payload) do
        Jason.encode_to_iodata!(discord_payload)
      else
        nil
      end

    OpenTelemetry.Tracer.with_span "prism.worker.process_batch" do
      OpenTelemetry.Tracer.set_attributes([
        {:batch_id, batch_id},
        {:action, action},
        {:target_count, length(targets)},
        {:shard_index, shard_index}
      ])

      ctx = OpenTelemetry.Ctx.get_current()

      results =
        case targets_to_process do
          [] ->
            []

          [single_pf] when is_map(single_pf) and preflight_enabled ->
            OpenTelemetry.Ctx.attach(ctx)

            result =
              with_turn({sequencer, job_pid, wait_ref}, single_pf.target, fn ->
                Prism.DiscordWorker.process_target(
                  action,
                  single_pf.target,
                  discord_payload,
                  batch_id,
                  polled_at,
                  enqueued_at,
                  parent_message_id,
                  [
                    preflight: single_pf.preflight,
                    skip_checkpoint_write: skip_checkpoint_write,
                    pre_encoded_body: pre_encoded_body
                  ] ++ retry_meta
                )
              end)

            [{:ok, result}]

          [single_target] ->
            OpenTelemetry.Ctx.attach(ctx)

            result =
              with_turn({sequencer, job_pid, wait_ref}, single_target, fn ->
                Prism.DiscordWorker.process_target(
                  action,
                  single_target,
                  discord_payload,
                  batch_id,
                  polled_at,
                  enqueued_at,
                  parent_message_id,
                  [pre_encoded_body: pre_encoded_body] ++ retry_meta
                )
              end)

            [{:ok, result}]

          multiple_targets ->
            stream_targets(
              sequencer,
              multiple_targets,
              fn item ->
                OpenTelemetry.Ctx.attach(ctx)

                if preflight_enabled do
                  with_turn({sequencer, job_pid, wait_ref}, item.target, fn ->
                    Prism.DiscordWorker.process_target(
                      action,
                      item.target,
                      discord_payload,
                      batch_id,
                      polled_at,
                      enqueued_at,
                      parent_message_id,
                      [
                        preflight: item.preflight,
                        skip_checkpoint_write: skip_checkpoint_write,
                        pre_encoded_body: pre_encoded_body
                      ] ++ retry_meta
                    )
                  end)
                else
                  with_turn({sequencer, job_pid, wait_ref}, item, fn ->
                    Prism.DiscordWorker.process_target(
                      action,
                      item,
                      discord_payload,
                      batch_id,
                      polled_at,
                      enqueued_at,
                      parent_message_id,
                      [pre_encoded_body: pre_encoded_body] ++ retry_meta
                    )
                  end)
                end
              end,
              batch_max_concurrency
            )
            |> Enum.to_list()
        end

      # Post-flight: batch checkpoint writes for successful targets
      if preflight_enabled do
        checkpoint_ttl = to_string(Prism.Config.checkpoint_ttl_seconds())

        checkpoint_commands =
          targets_to_process
          |> Enum.zip(results)
          |> Enum.filter(fn {_target_pf, result_tuple} ->
            case result_tuple do
              {:ok, {:ok, _}} -> true
              {:ok, result} when is_tuple(result) -> elem(result, 0) == :ok
              _ -> false
            end
          end)
          |> Enum.map(fn {item, {:ok, worker_result}} ->
            ck_result =
              case worker_result do
                {:ok, msg_id} when is_binary(msg_id) -> msg_id
                {:ok, _} -> "done"
                _ -> "done"
              end

            webhook_id = item.webhook_id

            ck =
              Helpers.checkpoint_key(
                action,
                batch_id,
                webhook_id,
                Map.get(item.target, "polarizer_action_id")
              )

            ["SETEX", ck, checkpoint_ttl, ck_result]
          end)

        if checkpoint_commands != [] do
          Helpers.redix_pipeline(checkpoint_commands)
        end
      end

      # Build combined target list and results for aggregation
      {aggregation_targets, aggregation_results} =
        if preflight_enabled do
          ready_targets = Enum.map(targets_to_process, fn pf -> pf.target end)

          {done_target_pfs, done_result_pfs} =
            preflight_done_targets
            |> Enum.map(fn
              {:done, pf} -> {pf.target, {:ok, {:ok, nil}}}
              {:ok, msg_id, pf} -> {pf.target, {:ok, {:ok, msg_id}}}
            end)
            |> Enum.unzip()

          {ready_targets ++ done_target_pfs, results ++ done_result_pfs}
        else
          {targets_to_process, results}
        end

      {successes, failures, sent_later} =
        aggregation_targets
        |> Enum.zip(aggregation_results)
        |> Enum.reduce({[], [], []}, fn {target, result_tuple}, {succ_acc, fail_acc, later_acc} ->
          worker_result =
            case result_tuple do
              {:ok, res} -> res
              _ -> {:error, :task_crashed}
            end

          case worker_result do
            {:ok, msg_id} ->
              base_info = target_info(target)

              succ_info =
                if msg_id, do: Map.put(base_info, "message_id", msg_id), else: base_info

              {[succ_info | succ_acc], fail_acc, later_acc}

            # A target can also be postponed at send time: channels mode takes
            # the rate-limit token then, and in either mode a send that waited
            # for its bucket checks again and may find a long wait. Its retry is
            # scheduled and reports on its own, as for one postponed before
            # fan-out. Only jobs with shard_count can report pending; older ones
            # keep reporting it as a transient failure.
            {:error, {:rate_limited, _delay_ms}} when is_integer(shard_count) ->
              entry = target |> target_info() |> Map.put("reason", "rate_limited")
              {succ_acc, fail_acc, [entry | later_acc]}

            {:error, reason} ->
              {succ_acc, [failure_info(target, reason) | fail_acc], later_acc}
          end
        end)

      # Targets postponed before fan-out are not in the results above. One that
      # could not be scheduled has failed; the rest report later.
      pending = for({:pending, entry} <- deferred_outcomes, do: entry) ++ Enum.reverse(sent_later)
      failures = Enum.reduce(deferred_outcomes, failures, &add_deferred_failure/2)

      ok_count = length(successes)
      fail_count = length(failures)
      finished_at = :os.system_time(:millisecond)
      batch_time = finished_at - polled_at
      log_slow_delivery(batch_id, length(targets), finished_at, polled_at, enqueued_at, wait_ref)
      parent_log = if parent_message_id, do: " (Parent Msg: #{parent_message_id})", else: ""

      Logger.debug(
        "Batch #{batch_id}#{parent_log} done in #{batch_time}ms: #{ok_count} ok, #{fail_count} unsuccessful"
      )

      if action == "execute" and not is_nil(parent_message_id) and
           Prism.Config.reply_index_enabled?() do
        store_reply_index(parent_message_id, successes)
      end

      polarizer_action_id =
        targets
        |> List.first(%{})
        |> Map.get("polarizer_action_id")

      payload_map = %{
        batch_id: batch_id,
        action_id: polarizer_action_id,
        status: "success",
        action: action,
        message_ids: Enum.reverse(successes),
        failures: Enum.reverse(failures)
      }

      payload_map = put_shard_fields(payload_map, shard_index, shard_count, pending)

      payload_map =
        if is_binary(parent_message_id) and parent_message_id != "" and
             (include_parent_message_id or not is_nil(polarizer_action_id)) do
          Map.put(payload_map, :parent_message_id, parent_message_id)
        else
          payload_map
        end

      delivery_state =
        if ok_count > 0,
          do: {:MESSAGE_STATE_ACTIVE, ""},
          else: {:MESSAGE_STATE_DELIVERY_FAILED, "NO_TARGET_DELIVERED"}

      publish_completion_callbacks(
        payload_map,
        polarizer_action_id,
        parent_message_id,
        delivery_state
      )

      events_stream = Prism.EventBus.Config.events_stream()
      Logger.debug("Published callback to #{events_stream} for batch #{batch_id}#{parent_log}")

      # After publishing callback, notify Beacon via event bus
      if action == "execute" and root_hub_id do
        Prism.EventBus.publish(events_stream,
          type: Prism.EventBus.Config.broadcast_event_type(),
          data: %{
            batch_id: batch_id,
            action: action,
            ok_count: ok_count,
            fail_count: fail_count,
            parent_message_id: parent_message_id,
            hub_id: root_hub_id,
            timestamp: :os.system_time(:millisecond)
          }
        )
      end

      Prism.AsyncBatchCounter.add_processed(length(targets))
    end
  end

  @doc false
  def publish_completion_callbacks(payload_map, action_id, message_id, {state, failure_code}) do
    case Helpers.publish_callback(payload_map) do
      :ok ->
        :ok

      {:error, reason} ->
        Logger.error(
          "Failed to publish batch callback for #{payload_map.batch_id}: #{inspect(reason)}. " <>
            "Discord deliveries will not be replayed."
        )
    end

    case Helpers.publish_delivery_callback(action_id, message_id, state, failure_code) do
      :ok ->
        :ok

      {:error, reason} ->
        Logger.error(
          "Authoritative delivery callback failed for batch #{payload_map.batch_id}: " <>
            "#{inspect(reason)}. Discord deliveries will not be replayed."
        )
    end

    :ok
  end

  @doc """
  Spawns `process_batch/10` as an async task under `Prism.TaskSup`.
  Returns immediately so the Broadway processor can pull the next message.

  On task crash, re-enqueues the full batch payload to the delayed queue.
  """
  @spec spawn_async_batch(
          String.t(),
          String.t(),
          map(),
          [map()],
          integer(),
          integer(),
          String.t() | nil,
          map(),
          String.t() | nil,
          integer()
        ) :: :ok
  def spawn_async_batch(
        action,
        batch_id,
        discord_payload,
        targets,
        polled_at,
        enqueued_at,
        parent_message_id,
        metadata,
        hub_id,
        shard_index,
        shard_count \\ nil
      ) do
    case Task.Supervisor.start_child(Prism.TaskSup, fn ->
           Prism.AsyncBatchCounter.increment()

           try do
             process_batch(
               action,
               batch_id,
               discord_payload,
               targets,
               polled_at,
               enqueued_at,
               parent_message_id,
               metadata,
               hub_id,
               shard_index,
               shard_count
             )
           rescue
             e ->
               Logger.error(
                 "Async batch #{batch_id} crashed: #{Exception.message(e)}\n" <>
                   Exception.format_stacktrace(__STACKTRACE__)
               )

               payload =
                 build_re_enqueue_payload(
                   action,
                   batch_id,
                   discord_payload,
                   targets,
                   parent_message_id,
                   metadata,
                   hub_id,
                   shard_index,
                   shard_count
                 )

               Prism.DelayedQueue.enqueue(payload, 5_000)
           after
             Prism.AsyncBatchCounter.decrement()
           end
         end) do
      {:ok, _pid} ->
        :ok

      {:error, reason} ->
        Logger.error(
          "Failed to start async task for batch #{batch_id}: #{inspect(reason)}. " <>
            "Re-enqueueing to delayed queue (200ms)."
        )

        payload =
          build_re_enqueue_payload(
            action,
            batch_id,
            discord_payload,
            targets,
            parent_message_id,
            metadata,
            hub_id,
            shard_index,
            shard_count
          )

        Prism.DelayedQueue.enqueue(payload, 200)
    end
  end

  defp build_re_enqueue_payload(
         action,
         batch_id,
         discord_payload,
         targets,
         parent_message_id,
         metadata,
         hub_id,
         shard_index,
         shard_count
       ) do
    %{
      "action" => action,
      "batch_id" => batch_id,
      "payload" => discord_payload,
      "targets" => targets,
      "message_id" => parent_message_id,
      "metadata" => metadata,
      "hub_id" => hub_id,
      "shard_index" => shard_index,
      "shard_count" => shard_count
    }
  end

  # In channels mode every target runs at once: most of them only wait for their
  # channel's turn, and Prism.CongestionWindow and Prism.GlobalRate bound the
  # requests actually in flight. Waiting counts toward the timeout, so it gets
  # the hold limit on top, and a target that still overruns is reported as
  # failed instead of failing the whole job.
  # In batch mode a crash in one send fails the whole job, which goes back
  # through the whole-job retry. In channels mode the job is acknowledged on its
  # own after the stream, so a send that crashes or overruns is reported as
  # failed (task_crashed) instead, and the job still finishes. Every target runs
  # at once there: most only wait for their channel's turn, while
  # Prism.CongestionWindow and Prism.GlobalRate bound the requests in flight.
  # Waiting counts toward the timeout, so it gets the hold limit on top.
  defp stream_targets(nil, targets, fun, batch_max_concurrency) do
    Task.async_stream(targets, fun,
      max_concurrency: batch_max_concurrency,
      timeout: Prism.Config.task_timeout_ms()
    )
  end

  defp stream_targets(_sequencer, targets, fun, _batch_max_concurrency) do
    Task.Supervisor.async_stream_nolink(Prism.ChannelDelivery.SendSup, targets, fun,
      max_concurrency: max(length(targets), 1),
      timeout: Prism.Config.task_timeout_ms() + Prism.Config.channel_hold_limit_ms(),
      on_timeout: :kill_task
    )
  end

  defp with_turn({nil, _job_pid, _wait_ref}, _target, send_fun), do: send_fun.()

  defp with_turn({sequencer, job_pid, wait_ref}, target, send_fun) do
    case Map.get(sequencer, target) do
      {channel_id, ticket} when not is_nil(ticket) ->
        waited_from = System.monotonic_time(:millisecond)
        :ok = Prism.ChannelSequencer.await_turn(channel_id, ticket)

        send(
          job_pid,
          {:channel_wait, wait_ref, System.monotonic_time(:millisecond) - waited_from}
        )

        try do
          send_fun.()
        after
          Prism.ChannelSequencer.release(channel_id, ticket)
        end

      _ ->
        send_fun.()
    end
  end

  # One line per slow job, in both delivery modes, so they can be compared:
  # origin to the end of its last send, split into the wait before Prism took
  # the job and, in channels mode, the longest wait for a channel's turn.
  defp log_slow_delivery(batch_id, target_count, finished_at, polled_at, enqueued_at, wait_ref) do
    channel_wait_ms = max_channel_wait(wait_ref)
    total_ms = finished_at - enqueued_at

    if total_ms > Prism.Config.slow_delivery_warn_ms() do
      Logger.warning(
        "Slow delivery for batch #{batch_id}: #{total_ms}ms from origin to last send " <>
          "(queue #{polled_at - enqueued_at}ms, longest channel wait #{channel_wait_ms}ms, " <>
          "targets #{target_count}, mode #{Prism.Config.delivery_mode()})"
      )
    end
  end

  defp max_channel_wait(wait_ref, acc \\ 0) do
    receive do
      {:channel_wait, ^wait_ref, ms} -> max_channel_wait(wait_ref, max(acc, ms))
    after
      0 -> acc
    end
  end

  defp release_turns(nil, _targets), do: :ok

  defp release_turns(sequencer, targets) do
    Enum.each(targets, fn target ->
      case Map.get(sequencer, target) do
        {channel_id, ticket} -> Prism.ChannelSequencer.release(channel_id, ticket)
        _ -> :ok
      end
    end)
  end

  defp target_info(target) do
    %{
      "webhook_id" => Map.get(target, "webhook_id") || "unknown",
      "message_id" => Map.get(target, "message_id"),
      "connection_id" => Map.get(target, "connection_id"),
      "hub_id" => Map.get(target, "hub_id"),
      "channel_id" => Map.get(target, "channel_id"),
      "guild_id" => Map.get(target, "guild_id")
    }
    |> Map.reject(fn {_key, value} -> is_nil(value) end)
  end

  defp failure_info(target, reason) do
    {error_string, error_type, extra} = Prism.ErrorMapping.to_error_info(reason)

    target
    |> target_info()
    |> Map.put("error", error_string)
    |> Map.put("error_type", error_type)
    |> Map.merge(extra)
  end

  defp add_deferred_failure({:failed, entry}, failures), do: [entry | failures]
  defp add_deferred_failure({:pending, _entry}, failures), do: failures

  # The bot expects one callback to cover the whole batch unless it carries
  # shard_count. Send the shard fields when it cannot: the batch was split into
  # several jobs, or some targets will only report later. A job without
  # shard_count comes from an older producer and keeps the old callback.
  defp put_shard_fields(payload_map, shard_index, shard_count, pending)
       when is_integer(shard_count) and (shard_count > 1 or pending != []) do
    Map.merge(payload_map, %{
      shard_index: shard_index,
      shard_count: shard_count,
      pending: pending
    })
  end

  defp put_shard_fields(payload_map, _shard_index, _shard_count, _pending), do: payload_map

  defp store_reply_index(parent_message_id, successes) when is_binary(parent_message_id) do
    prism_prefix = Prism.Config.prism_prefix()
    reply_index_ttl = Integer.to_string(Prism.Config.reply_index_ttl_seconds())
    reply_key = "#{prism_prefix}:targets:#{parent_message_id}"

    commands =
      Enum.flat_map(successes, fn success ->
        channel_id = Map.get(success, "channel_id")
        broadcast_id = Map.get(success, "message_id")

        if is_binary(channel_id) and is_binary(broadcast_id) do
          [
            ["HSET", reply_key, channel_id, broadcast_id],
            [
              "SETEX",
              "#{prism_prefix}:origin:#{broadcast_id}",
              reply_index_ttl,
              parent_message_id
            ]
          ]
        else
          []
        end
      end)

    if commands != [] do
      commands = commands ++ [["EXPIRE", reply_key, reply_index_ttl]]
      Helpers.redix_pipeline(commands)
    end
  end

  defp store_reply_index(_parent_message_id, _successes), do: :ok

  defp non_empty(value) when is_binary(value) and value != "", do: value
  defp non_empty(_value), do: nil
end
