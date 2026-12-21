defmodule AgoraBroker.CanvasWatchLocationTest do
  use ExUnit.Case
  alias AgoraBroker.CanvasWatch

  test "only a fresh camera answers the latest request once without following" do
    owner = self()
    pid = spawn(fn -> receive do
      {:deliver, event} -> send(owner, event)
    end end)
    me = %{pid: owner, rtc: false, watch_id: "me"}
    peer = %{pid: pid, rtc: false, watch_id: "peer", watch_camera: %{"cx" => 99}}
    state = %{sessions: %{owner => me, pid => peer}, refresh_pending: 0}
    request = %{"action" => "locate", "target_id" => "peer", "query_id" => "first"}
    for target <- ["me", "unknown"] do
      assert {:reply, {:error, "WATCH_TARGET_UNAVAILABLE"}, ^state} =
        CanvasWatch.handle(me, %{request | "target_id" => target}, state)
    end
    {:reply, :ok, state} = CanvasWatch.handle(me, request, state)
    assert_receive %{"type" => "canvas_watch_camera_requested"}
    {:reply, :ok, state} = CanvasWatch.handle(state.sessions[owner], %{request | "query_id" => "second"}, state)
    refute CanvasWatch.blocked?(state.sessions[owner], %{"type" => "canvas_ops"})
    refute_received {:deliver, _}
    event = %{"action" => "camera", "camera" => %{"cx" => 1, "cy" => -2, "width" => 300, "height" => 200}}
    {:reply, :ok, state} = CanvasWatch.handle(peer, event, state)
    assert_received {:deliver, %{"type" => "canvas_watch_location", "query_id" => "second", "cx" => 1, "cy" => -2}}
    CanvasWatch.handle(state.sessions[pid], event, state)
    refute_received {:deliver, _}
  end
end
