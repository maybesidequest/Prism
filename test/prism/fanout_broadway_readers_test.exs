defmodule Prism.FanoutBroadwayReadersTest do
  # Changes application env, so it cannot run alongside other tests.
  use ExUnit.Case, async: false

  alias Prism.FanoutBroadway

  # prism.stream.jobs has 50 partitions and its retry topic 3 in prod.
  @prod_partitions 53

  setup do
    saved =
      for key <- [:calls_producer_count, :calls_fetch_max_wait_ms],
          do: {key, Application.fetch_env(:prism, key)}

    on_exit(fn ->
      for {key, value} <- saved do
        case value do
          {:ok, v} -> Application.put_env(:prism, key, v)
          :error -> Application.delete_env(:prism, key)
        end
      end
    end)

    Application.delete_env(:prism, :calls_producer_count)
    Application.delete_env(:prism, :calls_fetch_max_wait_ms)
    :ok
  end

  test "the jobs lane keeps its readers and fetch wait" do
    assert FanoutBroadway.kafka_reader_settings(:jobs) == %{count: 5, fetch_max_wait_ms: 500}
  end

  test "a calls reader goes round its quiet partitions in well under a second" do
    %{count: count, fetch_max_wait_ms: wait} = FanoutBroadway.kafka_reader_settings(:calls)

    partitions_per_reader = ceil(@prod_partitions / count)

    assert partitions_per_reader <= 3
    assert partitions_per_reader * wait <= 300
  end

  test "the calls lane follows its settings" do
    Application.put_env(:prism, :calls_producer_count, 50)
    Application.put_env(:prism, :calls_fetch_max_wait_ms, 250)

    assert FanoutBroadway.kafka_reader_settings(:calls) == %{count: 50, fetch_max_wait_ms: 250}
  end
end
