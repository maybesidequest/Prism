defmodule Prism.CancelCheckerTest do
  use ExUnit.Case, async: false

  alias Prism.CancelChecker

  setup do
    {:ok, redix} = Redix.start_link(Prism.TestRedis.uri(), sync_connect: true)
    %{redix: redix}
  end

  describe "cancelled?/1" do
    test "returns true when cancel key exists", %{redix: redix} do
      message_id = "test_cancel_msg_#{System.unique_integer()}"
      Redix.command!(redix, ["SET", "prism:cancel:#{message_id}", "1"])

      assert CancelChecker.cancelled?(message_id) == true

      Redix.command!(redix, ["DEL", "prism:cancel:#{message_id}"])
    end

    test "returns false when cancel key does not exist" do
      message_id = "nonexistent_#{System.unique_integer()}"
      assert CancelChecker.cancelled?(message_id) == false
    end

    test "returns false (fails open) when called with empty string" do
      assert CancelChecker.cancelled?("") == false
    end
  end

  describe "cancelled?/2 watermarks" do
    setup do
      suffix = System.unique_integer([:positive])
      hub_id = "hub_#{suffix}"
      author_id = "user_#{suffix}"
      message_id = "msg_#{suffix}"

      on_exit(fn ->
        Prism.Helpers.redix_command([
          "DEL",
          "prism:cancel:#{message_id}",
          "prism:cancel:hub:#{hub_id}",
          "prism:cancel:user:#{hub_id}:#{author_id}"
        ])
      end)

      %{hub_id: hub_id, author_id: author_id, message_id: message_id}
    end

    test "returns true when hub watermark >= enqueued_at_ms", %{
      redix: redix,
      hub_id: hub_id,
      message_id: message_id
    } do
      now = System.system_time(:millisecond)
      Redix.command!(redix, ["SET", "prism:cancel:hub:#{hub_id}", Integer.to_string(now)])

      assert CancelChecker.cancelled?(message_id, hub_id: hub_id, enqueued_at_ms: now)
      assert CancelChecker.cancelled?(message_id, hub_id: hub_id, enqueued_at_ms: now - 5_000)
    end

    test "returns false when hub watermark < enqueued_at_ms", %{
      redix: redix,
      hub_id: hub_id,
      message_id: message_id
    } do
      now = System.system_time(:millisecond)
      Redix.command!(redix, ["SET", "prism:cancel:hub:#{hub_id}", Integer.to_string(now - 1)])

      refute CancelChecker.cancelled?(message_id, hub_id: hub_id, enqueued_at_ms: now)
    end

    test "returns true when user watermark >= enqueued_at_ms", %{
      redix: redix,
      hub_id: hub_id,
      author_id: author_id,
      message_id: message_id
    } do
      now = System.system_time(:millisecond)

      Redix.command!(redix, [
        "SET",
        "prism:cancel:user:#{hub_id}:#{author_id}",
        Integer.to_string(now)
      ])

      assert CancelChecker.cancelled?(message_id,
               hub_id: hub_id,
               author_id: author_id,
               enqueued_at_ms: now - 10
             )
    end

    test "returns false when user watermark < enqueued_at_ms", %{
      redix: redix,
      hub_id: hub_id,
      author_id: author_id,
      message_id: message_id
    } do
      now = System.system_time(:millisecond)

      Redix.command!(redix, [
        "SET",
        "prism:cancel:user:#{hub_id}:#{author_id}",
        Integer.to_string(now - 1)
      ])

      refute CancelChecker.cancelled?(message_id,
               hub_id: hub_id,
               author_id: author_id,
               enqueued_at_ms: now
             )
    end

    test "returns true when message key exists even if watermark is older", %{
      redix: redix,
      hub_id: hub_id,
      message_id: message_id
    } do
      now = System.system_time(:millisecond)
      Redix.command!(redix, ["SET", "prism:cancel:#{message_id}", "1"])
      Redix.command!(redix, ["SET", "prism:cancel:hub:#{hub_id}", Integer.to_string(now - 5_000)])

      assert CancelChecker.cancelled?(message_id, hub_id: hub_id, enqueued_at_ms: now)
    end

    test "returns true with nil message_id when hub watermark matches", %{
      redix: redix,
      hub_id: hub_id
    } do
      now = System.system_time(:millisecond)
      Redix.command!(redix, ["SET", "prism:cancel:hub:#{hub_id}", Integer.to_string(now)])

      assert CancelChecker.cancelled?(nil, hub_id: hub_id, enqueued_at_ms: now)
    end

    test "fails open when enqueued_at_ms is missing on legacy payload", %{
      redix: redix,
      hub_id: hub_id,
      author_id: author_id,
      message_id: message_id
    } do
      now = System.system_time(:millisecond)
      Redix.command!(redix, ["SET", "prism:cancel:hub:#{hub_id}", Integer.to_string(now)])

      Redix.command!(redix, [
        "SET",
        "prism:cancel:user:#{hub_id}:#{author_id}",
        Integer.to_string(now)
      ])

      refute CancelChecker.cancelled?(message_id, hub_id: hub_id, author_id: author_id)
    end

    test "fails open on non-integer watermark value", %{
      redix: redix,
      hub_id: hub_id,
      message_id: message_id
    } do
      now = System.system_time(:millisecond)
      Redix.command!(redix, ["SET", "prism:cancel:hub:#{hub_id}", "not-a-timestamp"])

      refute CancelChecker.cancelled?(message_id, hub_id: hub_id, enqueued_at_ms: now)
    end

    test "does not query user key without hub_id", %{
      redix: redix,
      hub_id: hub_id,
      author_id: author_id,
      message_id: message_id
    } do
      now = System.system_time(:millisecond)

      Redix.command!(redix, [
        "SET",
        "prism:cancel:user:#{hub_id}:#{author_id}",
        Integer.to_string(now)
      ])

      refute CancelChecker.cancelled?(message_id, author_id: author_id, enqueued_at_ms: now)
    end

    test "returns false when cancel_checker_enabled is false", %{
      redix: redix,
      hub_id: hub_id,
      message_id: message_id
    } do
      previous = Application.fetch_env(:prism, :cancel_checker_enabled)
      Application.put_env(:prism, :cancel_checker_enabled, false)

      on_exit(fn ->
        case previous do
          {:ok, val} -> Application.put_env(:prism, :cancel_checker_enabled, val)
          :error -> Application.delete_env(:prism, :cancel_checker_enabled)
        end
      end)

      now = System.system_time(:millisecond)
      Redix.command!(redix, ["SET", "prism:cancel:#{message_id}", "1"])
      Redix.command!(redix, ["SET", "prism:cancel:hub:#{hub_id}", Integer.to_string(now)])

      refute CancelChecker.cancelled?(message_id, hub_id: hub_id, enqueued_at_ms: now)
    end
  end
end
