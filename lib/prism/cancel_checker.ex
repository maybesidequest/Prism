defmodule Prism.CancelChecker do
  @moduledoc """
  Checks whether a message has been cancelled (source deleted on Discord, or
  superseded by a hub/user watermark set on lockdown, quarantine, mute, or ban).

  Reads in a single Redis `MGET`:
  - `prism:cancel:{message_id}` (when `message_id` is non-empty)
  - `prism:cancel:hub:{hub_id}` (when `hub_id` is non-empty)
  - `prism:cancel:user:{hub_id}:{author_id}` (when both are non-empty)

  Gated by `Prism.Config.cancel_checker_enabled?/0` — when disabled, always
  returns `false` so that Redis is never queried.

  Fails open — returns `false` on Redis errors so a Redis outage doesn't
  block all message broadcasting.
  """

  require Logger

  alias Prism.Helpers

  @doc """
  Returns `true` if the message has been cancelled directly or by a hub/user
  watermark at or after `enqueued_at_ms`.

  Supported options:
  - `:hub_id` — source hub ID for `prism:cancel:hub:{hub_id}`
  - `:author_id` — source author ID for `prism:cancel:user:{hub_id}:{author_id}`
  - `:enqueued_at_ms` — Unix timestamp in ms when the job was first enqueued
  """
  @spec cancelled?(String.t() | nil, keyword()) :: boolean()
  def cancelled?(message_id, opts \\ []) do
    if Prism.Config.cancel_checker_enabled?() do
      cancel_prefix = Prism.Config.cancel_prefix()
      hub_id = Keyword.get(opts, :hub_id)
      author_id = Keyword.get(opts, :author_id)
      enqueued_at_ms = Keyword.get(opts, :enqueued_at_ms)

      entries =
        []
        |> maybe_add_message(message_id, cancel_prefix)
        |> maybe_add_hub(hub_id, cancel_prefix)
        |> maybe_add_user(hub_id, author_id, cancel_prefix)

      check_entries(entries, enqueued_at_ms)
    else
      false
    end
  end

  defp check_entries([], _enqueued_at_ms), do: false

  defp check_entries(entries, enqueued_at_ms) do
    keys = Enum.map(entries, &elem(&1, 1))

    case Helpers.redix_command(["MGET" | keys]) do
      {:ok, values} when is_list(values) ->
        entries
        |> Enum.zip(values)
        |> Enum.any?(fn
          {{:message, _key}, value} -> not is_nil(value)
          {{:watermark, _key}, value} -> watermark_cancels?(value, enqueued_at_ms)
        end)

      {:error, reason} ->
        Logger.warning("Cancel check failed for #{inspect(keys)}: #{inspect(reason)}")
        false
    end
  end

  defp maybe_add_message(entries, message_id, prefix)
       when is_binary(message_id) and message_id != "" do
    [{:message, "#{prefix}#{message_id}"} | entries]
  end

  defp maybe_add_message(entries, _message_id, _prefix), do: entries

  defp maybe_add_hub(entries, hub_id, prefix) when is_binary(hub_id) and hub_id != "" do
    [{:watermark, "#{prefix}hub:#{hub_id}"} | entries]
  end

  defp maybe_add_hub(entries, _hub_id, _prefix), do: entries

  defp maybe_add_user(entries, hub_id, author_id, prefix)
       when is_binary(hub_id) and hub_id != "" and is_binary(author_id) and author_id != "" do
    [{:watermark, "#{prefix}user:#{hub_id}:#{author_id}"} | entries]
  end

  defp maybe_add_user(entries, _hub_id, _author_id, _prefix), do: entries

  defp watermark_cancels?(value, enqueued_at_ms)
       when is_binary(value) and is_integer(enqueued_at_ms) do
    case Integer.parse(String.trim(value)) do
      {watermark_ms, ""} -> watermark_ms >= enqueued_at_ms
      _ -> false
    end
  end

  defp watermark_cancels?(_value, _enqueued_at_ms), do: false
end
