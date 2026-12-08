defmodule Prism.Lanes do
  @moduledoc """
  Calls get their own delivery lane, so a burst from a big hub cannot hold them up.

  Polarizer keys every Prism job by its scope, `HUB:<id>` or `LOBBY:<id>`.
  With the calls lane on (`PRISM_CALLS_LANE_ENABLED`, the default), a second
  consumer group reads the same topics and delivers only `LOBBY:` jobs. It has
  its own in-flight budget (`PRISM_CHANNEL_MAX_INFLIGHT_CALL_JOBS`), and its
  sends do not queue behind hub sends for the global rate cap
  (`Prism.GlobalRate.acquire_priority/0`). The jobs lane acknowledges `LOBBY:`
  jobs without delivering them, and the calls lane does the same with the rest.

  A job with no key (the Redis stream transport, or a test) always belongs to
  the jobs lane.
  """

  @call_key_prefix "LOBBY:"

  @type t :: :jobs | :calls

  @doc "The lane that delivers this message."
  @spec owner(Broadway.Message.t()) :: t()
  def owner(%Broadway.Message{metadata: metadata}) do
    if Prism.Config.calls_lane_enabled?() and call_key?(Map.get(metadata, :key)),
      do: :calls,
      else: :jobs
  end

  @doc "True for the Kafka key Polarizer gives a call (lobby) job."
  @spec call_key?(term()) :: boolean()
  def call_key?(key) when is_binary(key), do: String.starts_with?(key, @call_key_prefix)
  def call_key?(_key), do: false

  @doc "True for a target of a job the calls lane is delivering."
  @spec priority_target?(map()) :: boolean()
  def priority_target?(target) when is_map(target), do: Map.get(target, "priority") == true
  def priority_target?(_target), do: false
end
