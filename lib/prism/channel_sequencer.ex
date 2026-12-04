defmodule Prism.ChannelSequencer do
  @moduledoc """
  Keeps each receiving channel's sends in the order their jobs were read.

  In `channels` delivery mode a partition no longer waits for one job to finish
  before it starts the next, so two jobs for the same hub can be in flight at
  once. Each job reserves a ticket per target channel, in partition order, before
  any of its sends start. A send waits until its ticket is at the front of its
  channel, and releases it when it is done. Different channels never wait on each
  other.

  Reservations from every partition go through this one process, so tickets are
  ordered the same way in every channel. The oldest outstanding job is never
  waiting on a newer one, which means channels cannot deadlock.

  A channel is not held forever. When its front ticket has been at the front for
  longer than the hold limit, the channel is released: every ticket queued for it,
  and every new one, goes ahead at once until nothing is outstanding for the
  channel. Its messages may then land out of order, which is the accepted cost of
  not stalling a hub behind one stuck channel.

  Tickets belong to the process that reserved them. If it exits, its tickets are
  released.
  """

  use GenServer

  require Logger

  @sweep_interval_ms 1_000

  @type ticket :: pos_integer()

  # ── Client API ────────────────────────────────────────────────────────

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: Keyword.get(opts, :name, __MODULE__))
  end

  @doc """
  Reserves one ticket per channel id, in list order, for `owner`. A `nil` channel
  id gets a `nil` ticket and is never held.
  """
  @spec reserve(pid(), [String.t() | nil], GenServer.server()) :: [ticket() | nil]
  def reserve(owner, channel_ids, server \\ __MODULE__) when is_pid(owner) do
    GenServer.call(server, {:reserve, owner, channel_ids}, :infinity)
  end

  @doc """
  Waits until `ticket` may send on `channel_id`. Returns `:ok` immediately for a
  `nil` ticket or channel.
  """
  @spec await_turn(String.t() | nil, ticket() | nil, GenServer.server()) :: :ok
  def await_turn(channel_id, ticket, server \\ __MODULE__)
  def await_turn(nil, _ticket, _server), do: :ok
  def await_turn(_channel_id, nil, _server), do: :ok

  def await_turn(channel_id, ticket, server) do
    GenServer.call(server, {:await, channel_id, ticket}, :infinity)
  end

  @doc "Gives up `ticket`, whether or not it has had its turn."
  @spec release(String.t() | nil, ticket() | nil, GenServer.server()) :: :ok
  def release(channel_id, ticket, server \\ __MODULE__)
  def release(nil, _ticket, _server), do: :ok
  def release(_channel_id, nil, _server), do: :ok

  def release(channel_id, ticket, server) do
    GenServer.cast(server, {:release, channel_id, ticket})
  end

  @doc "Gives up every ticket `owner` still holds."
  @spec release_owner(pid(), GenServer.server()) :: :ok
  def release_owner(owner, server \\ __MODULE__) do
    GenServer.cast(server, {:release_owner, owner})
  end

  @doc false
  def stats(server \\ __MODULE__), do: GenServer.call(server, :stats)

  # ── Server ────────────────────────────────────────────────────────────

  @impl true
  def init(opts) do
    hold_limit_ms = Keyword.get(opts, :hold_limit_ms, Prism.Config.channel_hold_limit_ms())
    sweep_ms = Keyword.get(opts, :sweep_interval_ms, @sweep_interval_ms)
    Process.send_after(self(), :sweep, sweep_ms)

    {:ok,
     %{
       next: 1,
       hold_limit_ms: hold_limit_ms,
       sweep_ms: sweep_ms,
       # channel_id => %{queue: :queue.queue(ticket), head_since: ms | nil, released: boolean}
       channels: %{},
       # ticket => from, for callers blocked in await_turn
       waiting: %{},
       # tickets let through early because their channel was released
       granted: MapSet.new(),
       # owner pid => {monitor ref, [{channel_id, ticket}]}
       owners: %{}
     }}
  end

  @impl true
  def handle_call({:reserve, owner, channel_ids}, _from, state) do
    {tickets, state} =
      Enum.map_reduce(channel_ids, state, fn
        nil, acc ->
          {nil, acc}

        channel_id, acc ->
          ticket = acc.next
          acc = %{acc | next: ticket + 1}
          {ticket, enqueue(acc, channel_id, ticket)}
      end)

    held =
      for {channel_id, ticket} <- Enum.zip(channel_ids, tickets), ticket, do: {channel_id, ticket}

    {:reply, tickets, track_owner(state, owner, held)}
  end

  def handle_call({:await, channel_id, ticket}, from, state) do
    if may_send?(state, channel_id, ticket) do
      {:reply, :ok, state}
    else
      {:noreply, %{state | waiting: Map.put(state.waiting, ticket, from)}}
    end
  end

  def handle_call(:stats, _from, state) do
    queued = Enum.reduce(state.channels, 0, fn {_, c}, acc -> acc + :queue.len(c.queue) end)

    {:reply,
     %{
       channels: map_size(state.channels),
       queued: queued,
       waiting: map_size(state.waiting),
       released: Enum.count(state.channels, fn {_, c} -> c.released end),
       owners: map_size(state.owners)
     }, state}
  end

  @impl true
  def handle_cast({:release, channel_id, ticket}, state) do
    {:noreply, drop_ticket(state, channel_id, ticket)}
  end

  def handle_cast({:release_owner, owner}, state) do
    {:noreply, drop_owner(state, owner)}
  end

  @impl true
  def handle_info({:DOWN, _ref, :process, owner, _reason}, state) do
    {:noreply, drop_owner(state, owner)}
  end

  def handle_info(:sweep, state) do
    now = now_ms()

    state =
      Enum.reduce(state.channels, state, fn
        {channel_id, %{released: false, head_since: since}}, acc
        when is_integer(since) and now - since >= acc.hold_limit_ms ->
          Logger.warning(
            "Channel #{channel_id} held its front message for over #{acc.hold_limit_ms}ms; " <>
              "sending the rest of its queue without waiting"
          )

          release_channel(acc, channel_id)

        _, acc ->
          acc
      end)

    Process.send_after(self(), :sweep, state.sweep_ms)
    {:noreply, state}
  end

  # ── Internals ─────────────────────────────────────────────────────────

  defp enqueue(state, channel_id, ticket) do
    case Map.fetch(state.channels, channel_id) do
      {:ok, %{released: true} = channel} ->
        put_channel(state, channel_id, %{channel | queue: :queue.in(ticket, channel.queue)})
        |> grant(ticket)

      {:ok, channel} ->
        put_channel(state, channel_id, %{channel | queue: :queue.in(ticket, channel.queue)})

      :error ->
        put_channel(state, channel_id, %{
          queue: :queue.from_list([ticket]),
          head_since: now_ms(),
          released: false
        })
    end
  end

  defp may_send?(state, channel_id, ticket) do
    MapSet.member?(state.granted, ticket) or
      case Map.fetch(state.channels, channel_id) do
        {:ok, %{queue: queue}} -> :queue.peek(queue) == {:value, ticket}
        # Unknown channel or ticket: it was already released, so nothing holds it.
        :error -> true
      end
  end

  defp drop_ticket(state, channel_id, ticket) do
    state = %{state | granted: MapSet.delete(state.granted, ticket)}

    state =
      case Map.pop(state.waiting, ticket) do
        {nil, _} ->
          state

        {from, waiting} ->
          # Released before its turn came; let the caller carry on.
          GenServer.reply(from, :ok)
          %{state | waiting: waiting}
      end

    case Map.fetch(state.channels, channel_id) do
      :error ->
        state

      {:ok, channel} ->
        was_head = :queue.peek(channel.queue) == {:value, ticket}
        queue = :queue.delete(ticket, channel.queue)

        cond do
          :queue.is_empty(queue) ->
            %{state | channels: Map.delete(state.channels, channel_id)}

          was_head and not channel.released ->
            {:value, next} = :queue.peek(queue)

            state
            |> put_channel(channel_id, %{channel | queue: queue, head_since: now_ms()})
            |> wake(next)

          true ->
            put_channel(state, channel_id, %{channel | queue: queue})
        end
    end
  end

  defp release_channel(state, channel_id) do
    channel = Map.fetch!(state.channels, channel_id)
    state = put_channel(state, channel_id, %{channel | released: true, head_since: nil})

    channel.queue
    |> :queue.to_list()
    |> Enum.reduce(state, &grant(&2, &1))
  end

  defp grant(state, ticket) do
    state = %{state | granted: MapSet.put(state.granted, ticket)}
    wake(state, ticket)
  end

  defp wake(state, ticket) do
    case Map.pop(state.waiting, ticket) do
      {nil, _} ->
        state

      {from, waiting} ->
        GenServer.reply(from, :ok)
        %{state | waiting: waiting}
    end
  end

  defp track_owner(state, _owner, []), do: state

  defp track_owner(state, owner, held) do
    owners =
      Map.update(state.owners, owner, {Process.monitor(owner), held}, fn {ref, existing} ->
        {ref, held ++ existing}
      end)

    %{state | owners: owners}
  end

  defp drop_owner(state, owner) do
    case Map.pop(state.owners, owner) do
      {nil, _} ->
        state

      {{ref, held}, owners} ->
        Process.demonitor(ref, [:flush])

        Enum.reduce(held, %{state | owners: owners}, fn {channel_id, ticket}, acc ->
          drop_ticket(acc, channel_id, ticket)
        end)
    end
  end

  defp put_channel(state, channel_id, channel),
    do: %{state | channels: Map.put(state.channels, channel_id, channel)}

  defp now_ms, do: System.monotonic_time(:millisecond)
end
