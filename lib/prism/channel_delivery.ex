defmodule Prism.ChannelDelivery do
  @moduledoc """
  Delivers approved jobs without making a partition wait for each job to finish
  (`PRISM_DELIVERY_MODE=channels`).

  In `batch` mode a partition sends one whole job before it reads the next, so
  every job behind a slow or rate-limited webhook waits for it. A busy hub's jobs
  all share one partition, so its messages queue up behind each other, and so do
  other hubs' messages on that partition.

  Here the Broadway processor only reserves the job's place in each receiving
  channel (`Prism.ChannelSequencer`) and starts it in its own task, then reads
  the next job. Sends are ordered per channel rather than per partition.

  No job is lost if Prism stops. Broadway is told the message is handled, but the
  Kafka acknowledgement is held back until every target in the job is finished;
  BroadwayKafka commits only up to the oldest unacknowledged offset, so a restart
  replays any unfinished job, and checkpoints (written after each send in this
  mode) skip the copies that already went out. A job that crashes is handed to
  the same whole-job retry and DLQ path as in `batch` mode before it is
  acknowledged.

  A partition stops reading once it has
  `PRISM_CHANNEL_MAX_INFLIGHT_JOBS_PER_PARTITION` unfinished jobs, and every
  partition stops at `PRISM_CHANNEL_MAX_INFLIGHT_JOBS`. The calls lane
  (`Prism.Lanes`) counts its jobs apart and stops at
  `PRISM_CHANNEL_MAX_INFLIGHT_CALL_JOBS`, so hub jobs cannot use up its room.
  """

  require Logger

  alias Broadway.Message
  alias Prism.ChannelSequencer

  @table :prism_channel_inflight
  @capacity_poll_ms 10
  # A job task that never hears from the processor gives up after this long.
  @go_timeout_ms 60_000
  # Leave room for jobs to finish when Prism shuts down.
  @task_shutdown_ms 25_000

  @doc "Creates the per-partition in-flight table. Safe to call more than once."
  def init do
    if :ets.whereis(@table) == :undefined do
      :ets.new(@table, [:named_table, :public, :set, write_concurrency: true])
    end

    :ok
  end

  @doc """
  Starts delivering one validated job and returns the message for Broadway with
  its acknowledgement held back. `job` holds the arguments of
  `Prism.FanoutBroadway.Batch.process_batch/12`.
  """
  @spec submit(Message.t(), map()) :: Message.t()
  def submit(%Message{} = message, job) do
    lane = Map.get(job, :lane, :jobs)
    partition = partition_key(message)
    wait_for_capacity(lane, partition)
    add_inflight(lane, partition, 1)

    case Task.Supervisor.start_child(
           Prism.ChannelDelivery.TaskSup,
           fn -> run_job(message, job, lane, partition) end,
           shutdown: @task_shutdown_ms
         ) do
      {:ok, pid} ->
        channel_ids = Enum.map(job.targets, &Map.get(&1, "channel_id"))

        tickets =
          try do
            ChannelSequencer.reserve(pid, channel_ids)
          catch
            kind, reason ->
              Process.exit(pid, :kill)
              add_inflight(lane, partition, -1)
              :erlang.raise(kind, reason, __STACKTRACE__)
          end

        send(pid, {:go, Enum.zip(channel_ids, tickets)})
        %{message | acknowledger: Broadway.NoopAcknowledger.init()}

      {:error, reason} ->
        add_inflight(lane, partition, -1)

        Logger.error(
          "Could not start a task for batch #{job.batch_id} (#{inspect(reason)}); delivering it in place"
        )

        process(job, nil)
        message
    end
  end

  @doc false
  def inflight(partition, lane \\ :jobs), do: lookup({lane, partition})

  @doc "Unfinished jobs of one lane, across all partitions."
  @spec lane_inflight(Prism.Lanes.t()) :: non_neg_integer()
  def lane_inflight(lane), do: lookup({:lane, lane})

  defp run_job(message, job, lane, partition) do
    # On shutdown the supervisor's exit signal becomes a message, so a job that
    # has started gets its shutdown time to finish instead of stopping mid-send.
    Process.flag(:trap_exit, true)

    receive do
      {:go, channel_tickets} ->
        Prism.AsyncBatchCounter.increment()

        try do
          deliver(message, job, channel_tickets)
        after
          ChannelSequencer.release_owner(self())
          Prism.AsyncBatchCounter.decrement()
          add_inflight(lane, partition, -1)
        end
    after
      @go_timeout_ms ->
        Logger.error(
          "Batch #{job.batch_id} was never handed its channel order; dropping the task"
        )
    end
  end

  defp deliver(message, job, channel_tickets) do
    sequencer =
      job.targets
      |> Enum.zip(channel_tickets)
      |> Map.new()

    outcome =
      try do
        process(job, sequencer)
        :ok
      rescue
        error -> {:failed, Exception.message(error), __STACKTRACE__}
      catch
        kind, reason -> {:failed, Exception.format_banner(kind, reason), __STACKTRACE__}
      end

    case outcome do
      :ok ->
        ack(message)

      {:failed, reason, stacktrace} ->
        Logger.error(
          "Failed to process approved Prism job #{job.batch_id}: #{reason}\n" <>
            Exception.format_stacktrace(stacktrace)
        )

        # Only acknowledge once the job is safely in the retry topic or the DLQ;
        # otherwise leave the offset uncommitted so a restart replays it.
        try do
          Prism.FanoutBroadway.retry_failed_job(message, {:processing_failed, reason})
          ack(message)
        rescue
          error ->
            Logger.error(
              "Could not hand failed job #{job.batch_id} to the retry path, so it stays " <>
                "unacknowledged: its partition will not commit past it until Prism " <>
                "restarts and replays from there: #{Exception.message(error)}"
            )
        end
    end
  end

  defp process(job, sequencer) do
    Prism.FanoutBroadway.Batch.process_batch(
      job.action,
      job.batch_id,
      job.discord_payload,
      job.targets,
      job.polled_at,
      job.enqueued_at,
      job.parent_message_id,
      job.metadata,
      job.hub_id,
      job.shard_index,
      job.shard_count,
      sequencer: sequencer,
      checkpoint_each: true
    )
  end

  defp ack(%Message{acknowledger: {module, ack_ref, _data}} = message) do
    module.ack(ack_ref, [message], [])
  end

  # ── Capacity ──────────────────────────────────────────────────────────

  defp wait_for_capacity(lane, partition) do
    per_partition = Prism.Config.channel_max_inflight_jobs_per_partition()

    if lookup({lane, partition}) >= per_partition or
         lookup({:lane, lane}) >= lane_limit(lane) do
      Process.sleep(@capacity_poll_ms)
      wait_for_capacity(lane, partition)
    else
      :ok
    end
  end

  defp lane_limit(:calls), do: Prism.Config.channel_max_inflight_call_jobs()
  defp lane_limit(_jobs), do: Prism.Config.channel_max_inflight_jobs()

  defp partition_key(%Message{metadata: metadata}) do
    {Map.get(metadata, :topic, :default), Map.get(metadata, :partition, 0)}
  end

  defp add_inflight(lane, partition, delta) do
    init()
    :ets.update_counter(@table, {lane, partition}, delta, {{lane, partition}, 0})
    :ets.update_counter(@table, {:lane, lane}, delta, {{:lane, lane}, 0})
  end

  defp lookup(partition) do
    case :ets.whereis(@table) != :undefined and :ets.lookup(@table, partition) do
      [{_, count}] -> count
      _ -> 0
    end
  end
end
