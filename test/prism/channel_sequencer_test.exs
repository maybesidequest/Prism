defmodule Prism.ChannelSequencerTest do
  use ExUnit.Case, async: true

  alias Prism.ChannelSequencer, as: Seq

  @hold_limit_ms 200

  setup do
    name = :"channel_sequencer_#{System.unique_integer([:positive])}"

    start_supervised!(
      {Seq, name: name, hold_limit_ms: @hold_limit_ms, sweep_interval_ms: 20},
      id: name
    )

    %{seq: name}
  end

  test "a later message for a channel waits until the earlier one is done", %{seq: seq} do
    owner = owner()
    [first] = Seq.reserve(owner, ["channel-1"], seq)
    [second] = Seq.reserve(owner, ["channel-1"], seq)

    assert :ok = Seq.await_turn("channel-1", first, seq)
    waiter = Task.async(fn -> Seq.await_turn("channel-1", second, seq) end)
    assert Task.yield(waiter, 100) == nil

    Seq.release("channel-1", first, seq)
    assert Task.await(waiter) == :ok
  end

  test "channels never wait on each other", %{seq: seq} do
    older = owner()
    newer = owner()
    [_held_1, held_2] = Seq.reserve(older, ["channel-1", "channel-2"], seq)
    [waits_on_2, free_3] = Seq.reserve(newer, ["channel-2", "channel-3"], seq)

    assert :ok = Seq.await_turn("channel-3", free_3, seq)

    waiter = Task.async(fn -> Seq.await_turn("channel-2", waits_on_2, seq) end)
    assert Task.yield(waiter, 100) == nil
    Seq.release("channel-2", held_2, seq)
    assert Task.await(waiter) == :ok
  end

  test "a message given up before its turn does not hold the channel", %{seq: seq} do
    owner = owner()
    [first, skipped, third] = Seq.reserve(owner, ["channel-1", "channel-1", "channel-1"], seq)

    Seq.release("channel-1", skipped, seq)
    Seq.release("channel-1", first, seq)

    assert :ok = Seq.await_turn("channel-1", third, seq)
  end

  test "an owner that exits gives up its place", %{seq: seq} do
    crashed = owner()
    waiting = owner()
    [_held] = Seq.reserve(crashed, ["channel-1"], seq)
    [next] = Seq.reserve(waiting, ["channel-1"], seq)

    waiter = Task.async(fn -> Seq.await_turn("channel-1", next, seq) end)
    assert Task.yield(waiter, 100) == nil

    Process.exit(crashed, :kill)
    assert Task.await(waiter) == :ok
  end

  test "a channel held past the hold limit lets the rest go, then is ordered again", %{seq: seq} do
    owner = owner()
    [stuck, second, third] = Seq.reserve(owner, ["channel-1", "channel-1", "channel-1"], seq)
    assert :ok = Seq.await_turn("channel-1", stuck, seq)

    started = System.monotonic_time(:millisecond)

    waiters =
      for ticket <- [second, third],
          do: Task.async(fn -> Seq.await_turn("channel-1", ticket, seq) end)

    assert Task.await_many(waiters, 2_000) == [:ok, :ok]
    assert System.monotonic_time(:millisecond) - started >= @hold_limit_ms - 50

    # While anything from that stretch is still out, new messages go at once.
    [during] = Seq.reserve(owner, ["channel-1"], seq)
    assert :ok = Seq.await_turn("channel-1", during, seq)

    for ticket <- [stuck, second, third, during], do: Seq.release("channel-1", ticket, seq)

    # Once the channel has drained it keeps order again.
    [after_1, after_2] = Seq.reserve(owner, ["channel-1", "channel-1"], seq)
    assert :ok = Seq.await_turn("channel-1", after_1, seq)
    waiter = Task.async(fn -> Seq.await_turn("channel-1", after_2, seq) end)
    assert Task.yield(waiter, 100) == nil
    Seq.release("channel-1", after_1, seq)
    assert Task.await(waiter) == :ok
  end

  test "a target with no channel is never held", %{seq: seq} do
    assert [nil] = Seq.reserve(owner(), [nil], seq)
    assert :ok = Seq.await_turn(nil, nil, seq)
  end

  test "nothing is left behind once every message is done", %{seq: seq} do
    owner = owner()
    tickets = Seq.reserve(owner, ["channel-1", "channel-2", "channel-1"], seq)

    Enum.zip(["channel-1", "channel-2", "channel-1"], tickets)
    |> Enum.each(fn {channel, ticket} ->
      assert :ok = Seq.await_turn(channel, ticket, seq)
      Seq.release(channel, ticket, seq)
    end)

    Seq.release_owner(owner, seq)
    assert %{channels: 0, queued: 0, waiting: 0, owners: 0} = Seq.stats(seq)
  end

  defp owner do
    pid = spawn(fn -> Process.sleep(:infinity) end)
    on_exit(fn -> Process.exit(pid, :kill) end)
    pid
  end
end
