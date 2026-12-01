defmodule AgoraBroker.ServerSyncBackend do
  def query(input) do
    send(Application.fetch_env!(:agora_broker, :test_observer), {:query, input})
    event = input["event"]

    if event["wait"],
      do: send(Application.fetch_env!(:agora_broker, :test_observer), {:waiting, self()})

    if event["wait"],
      do:
        (receive do
           :release -> :ok
         after
           2000 -> :ok
         end)

    if event["fail_once"] do
      case Agent.get_and_update(Application.fetch_env!(:agora_broker, :failure_counter), fn n ->
             {n, n + 1}
           end) do
        0 -> throw(:transient_failure)
        _ -> :ok
      end
    end

    response =
      if event["type"] == "voice_channel_access",
        do:
          (if event["channel"] in Application.get_env(:agora_broker, :test_voice_channels, ["standup"]),
             do: %{"type" => "voice_channel_access", "ok" => true, "channel" => event["channel"]},
             else: %{"type" => "error", "ok" => false, "code" => "VOICE_CHANNEL_DENIED"}),
        else:
      if event["type"] == "canvas_sync",
        do: %{
          "type" => "canvas_snapshot",
          "sync_protocol" => 2,
          "revision" => 0,
          "accepted_count" => 0,
          "items" => %{}
        },
        else: %{"type" => "canvas_result", "ok" => true, "revision" => 1, "server_revision" => 1}

    result = %{
      "route" => input["route"],
      "response" => Map.put(response, "request_id", input["route"]["request_id"]),
      "broadcasts" => event["test_broadcasts"] || []
    }
    result = cond do
      event["type"] == "canvas_access_refresh" ->
        transient = case Application.get_env(:agora_broker, :refresh_error_once) do
          nil -> false
          pid -> Agent.get_and_update(pid, fn n -> {n == 0, n + 1} end)
        end
        if transient do
          Map.put(result, "response", %{"type" => "error", "code" => "SETTINGS_STORAGE_ERROR"})
        else
        if input["identity"]["user_id"] == 9 do
          Map.put(result, "response", %{"type" => "error", "code" => "CANVAS_ACCESS_UNAUTHORIZED"})
        else
          identity = input["identity"] |> Map.put("groups", ["new"]) |> Map.put("write_groups", []) |> Map.put("settings_revision", 2)
          result |> Map.put("identity", identity) |> Map.put("response", %{"settings" => %{"settings_revision" => 2, "canvas_name" => "Renamed", "can_manage" => false}})
        end
        end
      event["test_refresh"] ->
        result |> Map.put("refresh_sessions", true) |> Map.put("refresh_items", event["test_refresh_items"] == true) |> Map.put("response", %{"type" => "canvas_settings_result", "ok" => true, "settings" => %{"settings_revision" => 2}})
      true -> result
    end
    {:ok, result}
  catch
    :transient_failure -> {:error, "QUERY_OUTCOME_UNKNOWN"}
  end
end

defmodule AgoraBroker.RoomTest do
  use ExUnit.Case, async: false
  alias AgoraBroker.{Room, Policy}

  setup do
    Application.put_env(:agora_broker, :backend, AgoraBroker.ServerSyncBackend)
    Application.put_env(:agora_broker, :test_observer, self())
    canvas = :erlang.unique_integer([:positive])
    {:ok, room} = Room.ensure({8002, canvas})

    on_exit(fn ->
      Application.delete_env(:agora_broker, :test_observer)
      Application.put_env(:agora_broker, :backend, AgoraBroker.TestBackend)

      if Process.alive?(room),
        do: DynamicSupervisor.terminate_child(AgoraBroker.RoomSupervisor, room)
    end)

    %{room: room, canvas: canvas}
  end

  test "new public participant notifies existing canvas sessions", %{room: room, canvas: canvas} do
    :ok = Room.join(room, self(), client(false, canvas))
    assert_receive {:deliver, %{"type" => "init_items"}}
    joined = client(false, canvas)
    pid = listener(room, %{joined | response: Map.put(joined.response, "participant_joined", true)})
    assert_receive {:deliver, %{"type" => "canvas_participants_changed"}}
    assert_receive {:frame, ^pid, %{"type" => "init_items"}}
    send(pid, :stop)
  end

  defp client(rtc, canvas, group \\ "group") do
    %{
      ws_port: 8002,
      route: %{"canvas_id" => canvas, "connection_id" => Policy.id(), "request_id" => Policy.id()},
      identity: %{
        "canvas_id" => canvas,
        "user_id" => 7,
        "nickname" => "a",
        "tag_number" => 1,
        "groups" => [group],
        "is_admin" => false
      },
      rtc: rtc,
      response: %{"type" => "init_items", "canvas_name" => "Canvas"}
    }
  end

  test "workspace file reads use the session identity and writes require canvas write access", %{room: room, canvas: canvas} do
    base = client(false, canvas)
    :ok = Room.join(room, self(), base)
    assert_receive {:deliver, %{"type" => "init_items"}}
    read = %{"type" => "workspace_files", "operation" => "read", "path" => "/main.lean", "request_id" => "file-read", "user_id" => 99, "canvas_id" => 999, "identity" => %{"is_admin" => true}}
    :ok = Room.submit(room, self(), read)
    assert_receive {:query, %{"event" => %{"type" => "workspace_files"} = forwarded, "identity" => identity}}
    assert identity["user_id"] == 7
    refute Map.has_key?(forwarded, "identity")
    refute Map.has_key?(forwarded, "user_id")
    refute Map.has_key?(forwarded, "canvas_id")
    assert {:error, "WORKSPACE_ACCESS_DENIED"} = Room.submit(room, self(), %{read | "operation" => "write"})
  end

  test "workspace changes reach joined data sessions", %{room: room, canvas: canvas} do
    base = client(false, canvas)
    writer = %{base | identity: Map.put(base.identity, "write_groups", ["group"])}
    :ok = Room.join(room, self(), writer)
    assert_receive {:deliver, %{"type" => "init_items"}}
    peer = listener(room, base)
    assert_receive {:frame, ^peer, %{"type" => "init_items"}}
    change = %{"type" => "workspace_files_changed", "path" => "/proof.v", "operation" => "write"}
    :ok = Room.submit(room, self(), %{"type" => "workspace_files", "operation" => "write", "path" => "/proof.v", "request_id" => "file-write", "test_broadcasts" => [%{"all" => true, "event" => change}]})
    assert_receive {:deliver, ^change}
    assert_receive {:frame, ^peer, ^change}
    send(peer, :stop)
  end

  defp listener(room, base) do
    parent = self()

    spawn(fn ->
      :ok = Room.join(room, self(), base)
      loop(parent)
    end)
  end

  defp loop(parent) do
    receive do
      {:deliver, frame} ->
        send(parent, {:frame, self(), frame})
        loop(parent)

      :stop ->
        :ok
    end
  end

  test "manual watch follows cameras, enforces read-only and rejects presentation requests", %{room: room, canvas: canvas} do
    base=client(false, canvas)
    :ok=Room.join(room,self(),base)
    assert_receive {:deliver,%{"type"=>"init_items"}}
    peer=listener(room,base)
    assert_receive {:frame,^peer,%{"type"=>"init_items"}}
    state=:sys.get_state(room)
    source=state.sessions[self()].watch_id
    target=state.sessions[peer].watch_id
    camera=%{"cx"=>100,"cy"=>200,"width"=>1200,"height"=>800,"scale"=>2}
    assert :ok=Room.submit(room,self(),%{"type"=>"canvas_watch","action"=>"camera","camera"=>camera})
    camera=Map.put(camera,"scale",3)
    assert :ok=Room.submit(room,self(),%{"type"=>"canvas_watch","action"=>"camera","camera"=>camera})
    assert :sys.get_state(room).sessions[self()].watch_camera==camera
    assert {:error,"WATCH_REQUEST_INVALID"}=Room.submit(room,self(),%{"type"=>"canvas_watch","action"=>"start"})
    assert {:error,"WATCH_REQUEST_INVALID"}=Room.submit(room,self(),%{"type"=>"canvas_watch","action"=>"stop"})
    assert :ok=Room.submit(room,peer,%{"type"=>"canvas_watch","action"=>"follow","target_id"=>source})
    assert_receive {:frame,^peer,%{"type"=>"canvas_watch_camera","source_id"=>^source,"camera"=>^camera}}
    assert :sys.get_state(room).sessions[peer].watching_id==source
    assert {:error,"WATCH_READ_ONLY"}=Room.submit(room,peer,%{"type"=>"canvas_ops"})
    assert {:error,"WATCH_READ_ONLY"}=Room.submit(room,peer,%{"type"=>"runtime_execute","action"=>"execute"})
    assert {:error,"WATCH_READ_ONLY"}=Room.submit(room,peer,%{"type"=>"runtime_execute","action"=>"service","service"=>"invalid"})
    assert {:error,"WATCH_TARGET_UNAVAILABLE"}=Room.submit(room,self(),%{"type"=>"canvas_watch","action"=>"follow","target_id"=>target})
    assert :ok=Room.submit(room,peer,%{"type"=>"canvas_watch","action"=>"leave"})
    assert Map.get(:sys.get_state(room).sessions[peer],:watching_id)==nil
    assert {:error,"WATCH_TARGET_UNAVAILABLE"}=Room.submit(room,peer,%{"type"=>"canvas_watch","action"=>"follow","target_id"=>"foreign-room"})
    assert {:error,"WATCH_CAMERA_INVALID"}=Room.submit(room,self(),%{"type"=>"canvas_watch","action"=>"camera","camera"=>%{"width"=>0}})
    send(peer,:stop)
  end

  test "agent uses authenticated reader identity and streams filtered committed changes", %{room: room, canvas: canvas} do
    base = client(false, canvas)
    :ok = Room.join(room, self(), base)
    assert_receive {:deliver, %{"type" => "init_items"}}
    peer = listener(room, base)
    hidden = listener(room, client(false, canvas, "other"))
    assert_receive {:frame, ^peer, %{"type" => "init_items"}}
    assert_receive {:frame, ^hidden, %{"type" => "init_items"}}
    event = %{"type" => "runtime_execute", "action" => "agent", "message" => "코드를 작성해줘", "consent_version" => "agent-local-v3", "options" => %{"provider" => "local", "model" => "gemma4:12b"}, "request_id" => "agent-1", "wait" => true}
    :ok = Room.submit(room, self(), event)
    assert_receive {:query, input}
    assert input["identity"]["user_id"] == 7
    assert_receive {:waiting, worker}
    change = %{"type" => "canvas_commit", "revision" => 2, "items" => %{"visible" => %{"kind" => "text", "text" => "visible"}, "secret" => %{"kind" => "text", "text" => "secret"}}}
    stream = Jason.encode!(%{"agent_event" => "commits", "broadcasts" => [%{"all" => true, "event" => change, "permissions" => %{"visible" => ["group"], "secret" => ["other"]}}]})
    send(room, {:runtime_output, input["route"], %{"type" => "runtime_output", "output" => stream}})
    assert_receive {:deliver, %{"type" => "canvas_commit", "revision" => 2, "items" => visible}}
    assert Map.keys(visible) == ["visible"]
    assert_receive {:frame, ^peer, %{"type" => "canvas_commit", "revision" => 2}}
    assert_receive {:frame, ^hidden, %{"type" => "canvas_commit", "items" => hidden_items}}
    assert Map.keys(hidden_items) == ["secret"]
    send(room, {:runtime_output, input["route"], %{"type" => "runtime_output", "output" => Jason.encode!(%{"agent_event" => "progress", "text" => "수정 중"})}})
    assert_receive {:deliver, %{"type" => "runtime_output", "output" => "수정 중"}}
    notice = Jason.encode!(%{"agent_event" => "commits", "broadcasts" => [%{"all" => true, "event" => %{"type" => "agent_sessions_changed", "session_revision" => 999999}}]})
    send(room, {:runtime_output, input["route"], %{"type" => "runtime_output", "output" => notice}})
    assert_receive {:deliver, %{"type" => "agent_sessions_changed", "session_revision" => 999999}}
    assert :sys.get_state(room).revision == 2
    send(worker, :release)
    send(peer, :stop)
    send(hidden, :stop)
  end

  test "agent status and model work have independent bounded slots", %{room: room, canvas: canvas} do
    :ok = Room.join(room, self(), client(false, canvas))
    assert_receive {:deliver, %{"type" => "init_items"}}
    status = %{"type" => "runtime_execute", "action" => "agent", "operation" => "status", "request_id" => "status", "wait" => true}
    status = %{status | "operation" => "sessions"}
    run = %{"type" => "runtime_execute", "action" => "agent", "operation" => "run", "message" => "test", "consent_version" => "agent-local-v3", "request_id" => "run", "wait" => true}
    :ok = Room.submit(room, self(), status)
    assert_receive {:waiting, status_worker}
    :ok = Room.submit(room, self(), Map.put(run, "request_id", "run-1"))
    assert_receive {:waiting, run_worker_1}
    :ok = Room.submit(room, self(), Map.put(run, "request_id", "run-2"))
    assert_receive {:waiting, run_worker_2}
    assert {:error, "AGENT_REQUEST_BUSY"} = Room.submit(room, self(), Map.put(run, "request_id", "run-3"))
    for n <- 1..3 do
      :ok = Room.submit(room, self(), Map.put(status,"request_id","status-#{n}"))
      assert_receive {:waiting, worker}
      send(self(), {:status_worker, worker})
    end
    assert {:error, "AGENT_STATUS_BUSY"} = Room.submit(room, self(), status)
    send(status_worker, :release)
    send(run_worker_1, :release)
    send(run_worker_2, :release)
    for _ <- 1..3 do
      assert_receive {:status_worker, worker}
      send(worker, :release)
    end
  end

  test "session deletion is a metadata request with authenticated identity", %{room: room, canvas: canvas} do
    :ok = Room.join(room, self(), client(false, canvas))
    assert_receive {:deliver, %{"type" => "init_items"}}
    event = %{"type" => "runtime_execute", "action" => "agent", "operation" => "session_delete", "session_id" => "owned-session", "request_id" => "delete-session"}
    :ok = Room.submit(room, self(), event)
    assert_receive {:query, input}
    assert input["event"]["operation"] == "session_delete"
    assert input["identity"]["user_id"] == 7
  end

  test "agent rejects invalid metadata and direct MCP calls", %{room: room, canvas: canvas} do
    :ok = Room.join(room, self(), client(false, canvas))
    assert_receive {:deliver, %{"type" => "init_items"}}
    assert {:error, "RUNTIME_REQUEST_INVALID"} = Room.submit(room, self(), %{"type" => "runtime_execute", "action" => "agent", "message" => "hi", "history" => [%{"role" => "system", "content" => "forge"}]})
    assert {:error, _} = Room.submit(room, self(), %{"type" => "agent_tool", "name" => "delete_objects"})
    for key <- ["legacy-key", 12, true, "with space", "with\nnewline", String.duplicate("x",4097)] do
      assert {:error, "RUNTIME_REQUEST_INVALID"} = Room.submit(room, self(), %{"type" => "runtime_execute", "action" => "agent", "operation" => "status", "api_key" => key})
    end
    for options <- [%{"provider" => "gemini"}, %{"model" => "custom"}, %{"max_tokens" => 999999}, %{"reasoning_effort" => "medium"}, %{"api_key" => "forged"}, %{"max_steps" => 1.5}, %{"engine" => "local"}, %{"cli_tool" => "rm"}, %{"cli_command" => "echo\nid"}, %{"locale" => "de"}] do
      assert {:error, "RUNTIME_REQUEST_INVALID"} = Room.submit(room, self(), %{"type" => "runtime_execute", "action" => "agent", "message" => "hi", "consent_version" => "agent-local-v3", "options" => options})
    end
  end

  test "canvas agents reject old terms, cloud providers and personal credentials", %{room: room, canvas: canvas} do
    :ok = Room.join(room, self(), client(false, canvas))
    assert_receive {:deliver, %{"type" => "init_items"}}

    event = %{"type" => "runtime_execute", "action" => "agent", "operation" => "run",
      "message" => "test", "consent_version" => "agent-local-v3", "request_id" => "local-run",
      "options" => %{"provider" => "local", "model" => "gemma4:12b"}}

    assert {:error, "RUNTIME_REQUEST_INVALID"} = Room.submit(room, self(), Map.put(event, "consent_version", "agent-adult-v3"))
    assert {:error, "RUNTIME_REQUEST_INVALID"} = Room.submit(room, self(), put_in(event, ["options", "provider"], "anthropic"))
    assert {:error, "RUNTIME_REQUEST_INVALID"} = Room.submit(room, self(), Map.put(event, "api_key", "sk-or-v1-test"))
    assert {:error, "RUNTIME_REQUEST_INVALID"} = Room.submit(room, self(), Map.merge(event, %{"confirmed_delete_id" => "other", "selected_ids" => ["chosen"]}))
    assert {:error, "RUNTIME_REQUEST_INVALID"} = Room.submit(room, self(), Map.put(event, "allow_delete", true))
    assert {:error, "RUNTIME_REQUEST_INVALID"} = Room.submit(room, self(), Map.merge(event, %{"confirmed_edit_id" => "other", "selected_ids" => ["chosen"]}))
    assert {:error, "RUNTIME_REQUEST_INVALID"} = Room.submit(room, self(), Map.merge(event, %{"confirmed_edit_id" => "chosen", "confirmed_delete_id" => "chosen", "selected_ids" => ["chosen"]}))
    assert :ok = Room.submit(room, self(), Map.merge(event, %{"confirmed_delete_id" => "chosen", "selected_ids" => ["chosen"]}))
    assert_receive {:query, input}
    assert input["event"]["confirmed_delete_id"] == "chosen"
    assert input["event"]["options"]["provider"] == "local"
    refute Map.has_key?(input["event"], "api_key")
  end

  test "agent runs accept a few bounded images and reject anything else", %{room: room, canvas: canvas} do
    :ok = Room.join(room, self(), client(false, canvas))
    assert_receive {:deliver, %{"type" => "init_items"}}
    event = %{"type" => "runtime_execute", "action" => "agent", "operation" => "run",
      "message" => "describe", "consent_version" => "agent-local-v3", "request_id" => "image-run",
      "options" => %{"provider" => "local"}}
    image = %{"name" => "chart.jpg", "media_type" => "image/jpeg", "data" => "QUJD"}

    for images <- [List.duplicate(image, 5), [Map.put(image, "media_type", "image/svg+xml")], [Map.put(image, "data", "")],
                   [Map.put(image, "url", "https://example.test/a.png")], [Map.put(image, "data", String.duplicate("A", 600_001))], ["raw"], "QUJD"] do
      assert {:error, "RUNTIME_REQUEST_INVALID"} = Room.submit(room, self(), Map.put(event, "images", images))
    end
    assert {:error, "RUNTIME_REQUEST_INVALID"} =
             Room.submit(room, self(), %{"type" => "runtime_execute", "action" => "agent", "operation" => "status", "images" => [image]})

    assert :ok = Room.submit(room, self(), Map.put(event, "images", [image, Map.put(image, "media_type", "image/png")]))
    assert_receive {:query, input}
    assert length(input["event"]["images"]) == 2
  end

  test "runtime management requires write plus execute, while readers may inspect settings", %{room: room, canvas: canvas} do
    base = client(false, canvas)
    :ok = Room.join(room, self(), base)
    assert_receive {:deliver, %{"type" => "init_items"}}
    assert {:error, "RUNTIME_EXECUTION_DENIED"} = Room.submit(room, self(), %{"type" => "runtime_execute", "action" => "manage", "management" => %{"action" => "disk_set", "sizeGiB" => 8, "revision" => 0}})
    :ok = Room.submit(room, self(), %{"type" => "runtime_execute", "action" => "manage", "management" => %{"action" => "settings_get"}})
    assert_receive {:query, input}
    assert input["event"]["management"]["action"] == "settings_get"
  end

  test "individually valid code and stdin fit the shared runtime envelope", %{room: room, canvas: canvas} do
    base = client(false, canvas)
    :ok = Room.join(room, self(), %{base | identity: Map.put(base.identity, "execute_groups", ["group"])})
    assert_receive {:deliver, %{"type" => "init_items"}}
    event = %{"type" => "runtime_execute", "action" => "execute", "language" => "python", "object_id" => "code", "code" => String.duplicate("x", 65_536), "stdin" => String.duplicate("y", 65_536)}
    :ok = Room.submit(room, self(), event)
    assert_receive {:query, input}
    assert byte_size(input["event"]["stdin"]) == 65_536
  end

  test "canvas service manager actions stop at the broker for ordinary readers", %{room: room, canvas: canvas} do
    :ok=Room.join(room,self(),client(false,canvas))
    assert_receive {:deliver,%{"type"=>"init_items"}}
    for path <- ["/bots", "/github/bind", "/people"] do
      assert {:error,"RUNTIME_EXECUTION_DENIED"}=Room.submit(room,self(),%{"type"=>"runtime_execute","action"=>"service","service"=>%{"operation"=>"api","method"=>"POST","path"=>path}})
    end
    :ok=Room.submit(room,self(),%{"type"=>"runtime_execute","action"=>"service","service"=>%{"operation"=>"api","method"=>"GET","path"=>"/profiles/user/1"}})
    assert_receive {:query,input}
    assert input["event"]["service"]["path"]=="/profiles/user/1"
  end

  test "delta subscribers get patches only for already visible objects", %{room: room, canvas: canvas} do
    :ok=Room.join(room,self(),client(false,canvas))
    assert_receive {:deliver,%{"type"=>"init_items"}}
    :ok=Room.submit(room,self(),%{"type"=>"canvas_sync","delta_commits"=>true})
    assert_receive {:deliver,%{"type"=>"canvas_snapshot"}}
    broadcast=%{"all"=>true,"event"=>%{"type"=>"canvas_commit","revision"=>1,"items"=>%{"known"=>%{"kind"=>"text","text"=>String.duplicate("x",20000)},"new"=>%{"kind"=>"text","text"=>"new"},"hidden"=>%{"kind"=>"text","text"=>"secret"}},"deltas"=>%{"known"=>[%{"op"=>"replace","path"=>"/x","value"=>2}],"new"=>[%{"op"=>"replace","path"=>"/text","value"=>"new"}],"hidden"=>[%{"op"=>"replace","path"=>"/text","value"=>"secret"}]}},"permissions"=>%{"known"=>["group"],"new"=>["group"],"hidden"=>["private"]},"previous_permissions"=>%{"known"=>["group"],"new"=>["private"],"hidden"=>["private"]}}
    :ok=Room.submit(room,self(),%{"type"=>"canvas_ops","test_broadcasts"=>[broadcast]})
    assert_receive {:deliver,%{"type"=>"canvas_commit"}=event}
    assert Map.keys(event["patches"])==["known"]
    assert Map.keys(event["items"])==["new"]
    refute Map.has_key?(event,"deltas")
  end

  test "compiled bit masks stay internal while authenticated layout reaches C++", %{room: room, canvas: canvas} do
    base=client(false,canvas)
    identity=base.identity |> Map.put("group_bits",%{"group"=>63}) |> Policy.compile()
    :ok=Room.join(room,self(),%{base|identity: identity})
    assert_receive {:deliver,%{"type"=>"init_items"}}
    :ok=Room.submit(room,self(),%{"type"=>"canvas_ops","request_id"=>"bit-cache"})
    assert_receive {:query,input}
    assert input["identity"]["group_bits"]["group"]==63
    refute Map.has_key?(input["identity"],"_group_index")
    refute Map.has_key?(input["identity"],"_read_mask")
  end

  test "ordinary settings keep ACL and objects intact while queued requests use new revision", %{room: room, canvas: canvas} do
    :ok = Room.join(room, self(), client(false, canvas))
    assert_receive {:deliver, %{"type" => "init_items"}}
    :ok = Room.submit(room, self(), %{"type" => "canvas_settings_update", "request_id" => "settings", "test_refresh" => true})
    :ok = Room.submit(room, self(), %{"type" => "canvas_ops", "request_id" => "queued"})
    assert_receive {:deliver, %{"type" => "canvas_settings_result"}}
    assert_receive {:deliver, %{"type" => "canvas_settings_changed", "settings" => %{"settings_revision" => 2, "can_manage" => false}}}
    assert_receive {:query, %{"event" => %{"request_id" => "queued"}, "identity" => %{"settings_revision" => 2, "groups" => ["group"]}}}
    refute_receive {:query, %{"event" => %{"type" => "canvas_access_refresh"}}}, 50
    refute_receive {:close, _}, 50
    refute_receive {:deliver, %{"type" => "server_reconnect"}}, 50
    refute_receive {:deliver, %{"force_sync" => true}}, 50
    assert :sys.get_state(room).refresh_pending == 0
  end

  test "ACL settings refresh visible objects and revoke only removed participant", %{room: room, canvas: canvas} do
    :ok = Room.join(room, self(), client(false, canvas))
    guest = client(false, canvas) |> put_in([:identity, "user_id"], 9)
    pid = listener(room, guest)
    assert_receive {:frame, ^pid, %{"type" => "init_items"}}
    :ok = Room.submit(room, self(), %{"type" => "canvas_settings_update", "request_id" => "roles", "test_refresh" => true, "test_refresh_items" => true})
    assert_receive {:deliver, %{"type" => "canvas_access_changed"}}
    assert_receive {:deliver, %{"type" => "canvas_watermark", "force_sync" => true}}
    assert_receive {:frame, ^pid, %{"type" => "canvas_access_revoked"}}
    refute_receive {:close, _}, 50
    state = :sys.get_state(room)
    assert Map.has_key?(state.sessions, self())
    refute Map.has_key?(state.sessions, pid)
    assert state.refresh_pending == 0
    send(pid, :stop)
  end

  test "RTC peer and proof survive live settings and late join receives current ACL", %{room: room, canvas: canvas} do
    :ok = Room.join(room, self(), client(false, canvas))
    assert_receive {:deliver, %{"rtc_canvas_connection_id" => connection, "rtc_canvas_connection_hash" => proof}}
    rtc = listener(room, client(true, canvas))
    assert_receive {:frame, ^rtc, %{"type" => "rtc_ready"}}
    :ok = Room.submit(room, rtc, %{"type" => "rtc_join", "canvas_protocol" => 2, "canvas_transport" => "broker-v1", "canvas_connection_id" => connection, "canvas_connection_hash" => proof})
    assert_receive {:frame, ^rtc, %{"type" => "rtc_peers", "self_peer_id" => peer}}
    :ok = Room.submit(room, self(), %{"type" => "canvas_settings_update", "request_id" => "rtc-settings", "test_refresh" => true, "test_refresh_items" => true})
    assert_receive {:deliver, %{"type" => "canvas_access_changed"}}
    assert_receive {:frame, ^rtc, %{"type" => "rtc_peers", "self_peer_id" => ^peer}}
    assert :sys.get_state(room).sessions[rtc].identity["groups"] == ["new"]
    assert :sys.get_state(room).sessions[self()].proof == proof
    late = client(false, canvas) |> Map.put(:sync_client_id, "late")
    pid = listener(room, late)
    assert_receive {:frame, ^pid, %{"type" => "init_items", "groups" => ["new"], "write_groups" => []}}
    refute_receive {:close, _}, 50
    send(rtc, :stop);send(pid, :stop)
  end

  test "temporary settings storage failure retries refresh without disconnecting", %{room: room, canvas: canvas} do
    {:ok, counter} = Agent.start_link(fn -> 0 end)
    Application.put_env(:agora_broker, :refresh_error_once, counter)
    on_exit(fn -> Application.delete_env(:agora_broker, :refresh_error_once) end)
    :ok = Room.join(room, self(), client(false, canvas))
    :ok = Room.submit(room, self(), %{"type" => "canvas_settings_update", "request_id" => "retry-acl", "test_refresh" => true, "test_refresh_items" => true})
    assert_receive {:deliver, %{"type" => "canvas_access_changed"}}, 2500
    assert :sys.get_state(room).refresh_pending == 0
    refute_receive {:close, _}, 50
  end

  test "a data socket can submit edits without any RTC peers or host", %{
    room: room,
    canvas: canvas
  } do
    :ok = Room.join(room, self(), client(false, canvas))
    assert_receive {:deliver, %{"type" => "init_items"}}

    :ok =
      Room.submit(room, self(), %{
        "type" => "canvas_ops",
        "request_id" => "one",
        "user_id" => 999,
        "identity" => %{"is_admin" => true}
      })

    assert_receive {:query, input}
    assert input["identity"]["user_id"] == 7
    refute Map.has_key?(input["event"], "identity")
    refute Map.has_key?(input["event"], "user_id")
    assert_receive {:deliver, %{"type" => "canvas_result", "ok" => true}}
    assert :sys.get_state(room).peers == %{}
  end

  test "legacy host writes and object relay frames are refused", %{room: room, canvas: canvas} do
    :ok = Room.join(room, self(), client(false, canvas))

    assert {:error, "QUERY_TYPE_INVALID"} =
             Room.submit(room, self(), %{"type" => "host_item_batch"})

    assert {:error, "QUERY_TYPE_INVALID"} = Room.submit(room, self(), %{"type" => "crud_batch"})
    assert {:error, "QUERY_TYPE_INVALID"} = Room.submit(room, self(), %{"type" => "canvas_access_refresh"})
  end

  test "registered sockets receive a serialized fresh snapshot", %{room: room, canvas: canvas} do
    base = Map.put(client(false, canvas), :sync_client_id, "tab-one")
    :ok = Room.join(room, self(), base)
    assert_receive {:query, %{"event" => %{"type" => "canvas_sync", "client_id" => "tab-one"}}}

    assert_receive {:deliver,
                    %{
                      "type" => "init_items",
                      "sync_protocol" => 2,
                      "revision" => 0,
                      "rtc_canvas_connection_hash" => proof
                    }}

    assert is_binary(proof)
  end

  test "commits reach every data socket with ACL filtering and eviction", %{
    room: room,
    canvas: canvas
  } do
    :ok = Room.join(room, self(), client(false, canvas))
    private = listener(room, client(false, canvas, "secret"))
    assert_receive {:frame, ^private, %{"type" => "init_items"}}
    assert_receive {:deliver, %{"type" => "init_items"}}

    commit = %{
      "type" => "canvas_commit",
      "revision" => 1,
      "items" => %{"private" => %{"kind" => "shape"}, "moved" => %{"kind" => "shape"}}
    }

    broadcast = %{
      "all" => true,
      "event" => commit,
      "permissions" => %{"private" => "secret", "moved" => "secret"},
      "previous_permissions" => %{"moved" => "group"}
    }

    :ok = Room.submit(room, self(), %{"type" => "canvas_ops", "test_broadcasts" => [broadcast]})

    assert_receive {:deliver,
                    %{
                      "type" => "canvas_commit",
                      "revision" => 1,
                      "items" => %{"moved" => nil} = items
                    }}

    refute Map.has_key?(items, "private")
    assert_receive {:frame, ^private, %{"type" => "canvas_commit", "items" => private_items}}
    assert map_size(private_items) == 2
    send(private, :stop)
  end

  test "compact translations retain only visible IDs", %{room: room, canvas: canvas} do
    :ok = Room.join(room, self(), client(false, canvas))
    assert_receive {:deliver, %{"type" => "init_items"}}

    commit = %{
      "type" => "canvas_commit",
      "revision" => 1,
      "translations" => [%{"ids" => ["yes", "no"], "dx" => 1, "dy" => 2}]
    }

    :ok =
      Room.submit(room, self(), %{
        "type" => "canvas_ops",
        "test_broadcasts" => [
          %{
            "all" => true,
            "event" => commit,
            "permissions" => %{"yes" => "group", "no" => "private"}
          }
        ]
      })

    assert_receive {:deliver,
                    %{"type" => "canvas_commit", "translations" => [%{"ids" => ["yes"]}]}}
  end

  test "voice state is authenticated, transient and visible to late joiners", %{room: room, canvas: canvas} do
    :ok = Room.join(room, self(), client(false, canvas))
    assert_receive {:deliver, %{"rtc_canvas_connection_id" => connection, "rtc_canvas_connection_hash" => proof}}
    rtc = listener(room, client(true, canvas))
    assert_receive {:frame, ^rtc, %{"type" => "rtc_ready"}}
    assert {:error, "RTC_SIGNAL_INVALID"} = Room.submit(room, rtc, %{"type" => "voice_state", "active" => true, "muted" => false})
    :ok = Room.submit(room, rtc, %{"type" => "rtc_join", "canvas_protocol" => 2, "canvas_transport" => "broker-v1", "canvas_connection_id" => connection, "canvas_connection_hash" => proof})
    assert_receive {:frame, ^rtc, %{"type" => "rtc_peers", "self_peer_id" => peer}}
    :ok = Room.submit(room, rtc, %{"type" => "rtc_list"})
    assert_receive {:frame, ^rtc, %{"type" => "rtc_peers"} = heartbeat}
    refute Map.has_key?(heartbeat, "media_relay"), "periodic peer lists must not restart ICE"
    :ok = Room.submit(room, rtc, %{"type" => "rtc_media_config"})
    assert_receive {:frame, ^rtc, %{"type" => "rtc_media_config", "media_relay" => %{"ice_transport_policy" => "relay"}}}
    :ok = Room.submit(room, rtc, %{"type" => "voice_state", "peer_id" => "spoofed", "active" => true, "muted" => true})
    assert_receive {:frame, ^rtc, %{"type" => "voice_state", "peer_id" => ^peer, "active" => true, "muted" => true}}
    other = listener(room, client(true, canvas))
    assert_receive {:frame, ^other, %{"type" => "rtc_ready"}}
    :ok = Room.submit(room, other, %{"type" => "rtc_join", "canvas_protocol" => 2, "canvas_transport" => "broker-v1", "canvas_connection_id" => connection, "canvas_connection_hash" => proof})
    assert_receive {:frame, ^other, %{"type" => "rtc_peers", "peers" => [%{"peer_id" => ^peer, "voice_active" => true, "voice_muted" => true}]}}
    assert {:error, "RTC_SIGNAL_INVALID"} = Room.submit(room, rtc, %{"type" => "voice_state", "active" => "true", "muted" => false})
    assert_receive {:frame, ^rtc, %{"type" => "sfu_signal", "action" => "offer", "session" => session}}, 5_000
    assert {:error, "RTC_SIGNAL_INVALID"} = Room.submit(room, other, %{"type" => "sfu_signal", "action" => "restart", "session" => session})
    :ok = Room.submit(room, rtc, %{"type" => "voice_state", "active" => false, "muted" => true})
    assert_receive {:frame, ^other, %{"type" => "voice_state", "active" => false, "muted" => false}}
    refute_receive {:query, %{"event" => %{"type" => "voice_state"}}}, 20
    send(rtc, :stop)
    send(other, :stop)
  end

  test "presence membership never elects a host", %{room: room, canvas: canvas} do
    :ok = Room.join(room, self(), client(false, canvas))

    assert_receive {:deliver,
                    %{
                      "rtc_canvas_connection_id" => connection,
                      "rtc_canvas_connection_hash" => proof
                    }}

    rtc = listener(room, client(true, canvas))
    assert_receive {:frame, ^rtc, %{"type" => "rtc_ready"}}

    :ok =
      Room.submit(room, rtc, %{
        "type" => "rtc_join",
        "canvas_protocol" => 2,
        "canvas_transport" => "broker-v1",
        "canvas_connection_id" => connection,
        "canvas_connection_hash" => proof
      })

    assert_receive {:frame, ^rtc, %{"type" => "rtc_peers", "canvas_protocol" => 2} = peers}
    refute Map.has_key?(peers, "host")
    refute_receive {:frame, ^rtc, %{"type" => "rtc_host_changed"}}, 20

    assert {:error, "CANVAS_RELAY_TYPE_INVALID"} =
             Room.submit(room, rtc, %{
               "type" => "canvas_relay",
               "payload" => %{"type" => "host_commit"}
             })

    send(rtc, :stop)
  end

  test "unjoined sockets cannot relay and legacy membership is rejected", %{
    room: room,
    canvas: canvas
  } do
    rtc = listener(room, client(true, canvas))
    assert_receive {:frame, ^rtc, %{"type" => "rtc_ready"}}

    assert {:error, "RTC_SIGNAL_INVALID"} =
             Room.submit(room, rtc, %{
               "type" => "canvas_relay",
               "payload" => %{"type" => "cursor"}
             })

    assert {:error, "RTC_CANVAS_CONNECTION_INVALID"} =
             Room.submit(room, rtc, %{"type" => "rtc_join", "host_protocol" => 1})

    send(rtc, :stop)
  end

  test "revision watermarks heal the final missing commit", %{room: room, canvas: canvas} do
    :ok = Room.join(room, self(), client(false, canvas))
    :ok = Room.submit(room, self(), %{"type" => "canvas_ops"})
    assert_receive {:deliver, %{"type" => "canvas_result"}}
    send(room, :watermark)
    assert_receive {:deliver, %{"type" => "canvas_watermark", "revision" => 1}}
  end

  test "cursor laser and selection presence relay without host approval", %{
    room: room,
    canvas: canvas
  } do
    :ok = Room.join(room, self(), client(false, canvas))

    assert_receive {:deliver,
                    %{
                      "rtc_canvas_connection_id" => connection_a,
                      "rtc_canvas_connection_hash" => proof_a
                    }}

    data_b = listener(room, client(false, canvas))

    assert_receive {:frame, ^data_b,
                    %{
                      "rtc_canvas_connection_id" => connection_b,
                      "rtc_canvas_connection_hash" => proof_b
                    }}

    rtc_a = listener(room, client(true, canvas))
    rtc_b = listener(room, client(true, canvas))
    assert_receive {:frame, ^rtc_a, %{"type" => "rtc_ready"}}
    assert_receive {:frame, ^rtc_b, %{"type" => "rtc_ready"}}

    for {pid, connection, proof} <- [
          {rtc_a, connection_a, proof_a},
          {rtc_b, connection_b, proof_b}
        ] do
      :ok =
        Room.submit(room, pid, %{
          "type" => "rtc_join",
          "canvas_protocol" => 2,
          "canvas_transport" => "broker-v1",
          "canvas_connection_id" => connection,
          "canvas_connection_hash" => proof
        })

      assert_receive {:frame, ^pid, %{"type" => "rtc_peers"}}
    end

    source_id = :sys.get_state(room).sessions[rtc_a].peer_id

    for type <- ["cursor", "laser", "editor_presence"] do
      :ok =
        Room.submit(room, rtc_a, %{
          "type" => "canvas_relay",
          "peer" => %{"nickname" => "forged"},
          "payload" => %{"type" => type, "x" => 1, "y" => 2}
        })

      assert_receive {:frame, ^rtc_b,
                      %{
                        "type" => "canvas_relay",
                        "peer" => %{"peer_id" => ^source_id, "nickname" => "a"},
                        "payload" => %{"type" => ^type}
                      }}
    end

    refute_receive {:query, _}, 20
    for pid <- [data_b, rtc_a, rtc_b], do: send(pid, :stop)
  end

  test "queued writes survive the originating user leaving", %{room: room, canvas: canvas} do
    :ok = Room.join(room, self(), client(false, canvas))
    assert_receive {:deliver, %{"type" => "init_items"}}
    :ok = Room.submit(room, self(), %{"type" => "canvas_sync", "wait" => true})
    assert_receive {:waiting, worker}

    event = %{
      "type" => "canvas_ops",
      "request_id" => Policy.id(),
      "client_id" => "leaving",
      "request_count" => 1,
      "operations" => []
    }

    :ok = Room.submit(room, self(), event)
    Room.leave(room, self())
    send(worker, :release)
    assert_receive {:query, %{"event" => ^event}}, 1000
  end

  test "pending retries are coalesced and conflicting payloads rejected", %{
    room: room,
    canvas: canvas
  } do
    :ok = Room.join(room, self(), client(false, canvas))
    assert_receive {:deliver, %{"type" => "init_items"}}

    event = %{
      "type" => "canvas_ops",
      "request_id" => Policy.id(),
      "client_id" => "retry",
      "request_count" => 1,
      "operations" => [],
      "wait" => true
    }

    :ok = Room.submit(room, self(), event)
    assert_receive {:query, %{"event" => ^event}}
    assert_receive {:waiting, worker}
    :ok = Room.submit(room, self(), event)

    assert {:error, "CLIENT_REQUEST_MISMATCH"} =
             Room.submit(
               room,
               self(),
               Map.put(event, "operations", [%{"action" => "delete", "id" => "x"}])
             )

    send(worker, :release)
    assert_receive {:deliver, %{"type" => "canvas_result"}}
    refute_receive {:query, %{"event" => ^event}}, 100
  end

  test "uncertain writes retry after author departure and hold the join barrier", %{
    room: room,
    canvas: canvas
  } do
    {:ok, counter} = Agent.start_link(fn -> 0 end)
    Application.put_env(:agora_broker, :failure_counter, counter)
    on_exit(fn -> Application.delete_env(:agora_broker, :failure_counter) end)
    :ok = Room.join(room, self(), client(false, canvas))
    assert_receive {:deliver, %{"type" => "init_items"}}

    event = %{
      "type" => "canvas_ops",
      "request_id" => Policy.id(),
      "client_id" => "uncertain",
      "request_count" => 1,
      "operations" => [],
      "fail_once" => true
    }

    :ok = Room.submit(room, self(), event)
    assert_receive {:query, %{"event" => ^event}}
    assert_receive {:deliver, %{"code" => "QUERY_OUTCOME_UNKNOWN"}}
    Room.leave(room, self())
    late = listener(room, Map.put(client(false, canvas), :sync_client_id, "late"))
    refute_receive {:query, %{"event" => %{"type" => "canvas_sync"}}}, 100
    assert_receive {:query, %{"event" => ^event}}, 1500
    assert_receive {:query, %{"event" => %{"type" => "canvas_sync"}}}, 1000
    assert_receive {:frame, ^late, %{"type" => "init_items"}}, 1000
    send(late, :stop)
  end

  test "other users receive a commit only after backend save succeeds", %{
    room: room,
    canvas: canvas
  } do
    :ok = Room.join(room, self(), client(false, canvas))
    assert_receive {:deliver, %{"type" => "init_items"}}
    peer = listener(room, client(false, canvas))
    assert_receive {:frame, ^peer, %{"type" => "init_items"}}
    commit = %{"type" => "canvas_commit", "revision" => 1, "items" => %{}}

    event = %{
      "type" => "canvas_ops",
      "wait" => true,
      "test_broadcasts" => [%{"all" => true, "event" => commit}]
    }

    :ok = Room.submit(room, self(), event)
    assert_receive {:waiting, worker}
    refute_receive {:frame, ^peer, %{"type" => "canvas_commit"}}, 100
    send(worker, :release)
    assert_receive {:frame, ^peer, %{"type" => "canvas_commit", "revision" => 1}}, 1000
    send(peer, :stop)
  end

  test "workspace rooms and control signals are isolated from canvas rooms", %{
    room: canvas_room,
    canvas: space_id
  } do
    {:ok, ws_room} = Room.ensure({8002, "workspace", space_id})
    on_exit(fn ->
      if Process.alive?(ws_room),
        do: DynamicSupervisor.terminate_child(AgoraBroker.RoomSupervisor, ws_room)
    end)

    assert ws_room != canvas_room
    canvas_peer = listener(canvas_room, client(false, space_id))
    assert_receive {:frame, ^canvas_peer, %{"type" => "init_items"}}

    assert {:error, "CANVAS_ROUTE_MISMATCH"} = Room.join(ws_room, self(), client(false, space_id))

    base_ws = client(false, space_id)
    ws_client = %{
      base_ws
      | route: Map.put(base_ws.route, "scope", "workspace"),
        identity: Map.put(base_ws.identity, "scope", "workspace")
    }

    :ok = Room.join(ws_room, self(), ws_client)
    assert_receive {:deliver, %{"type" => "init_items"}}

    commit = %{"type" => "canvas_commit", "revision" => 1, "items" => %{}}
    ws_peer = listener(ws_room, ws_client)
    assert_receive {:frame, ^ws_peer, %{"type" => "init_items"}}

    :ok =
      Room.submit(ws_room, self(), %{
        "type" => "canvas_ops",
        "test_broadcasts" => [%{"all" => true, "event" => commit}]
      })

    assert_receive {:frame, ^ws_peer, %{"type" => "canvas_commit", "revision" => 1}}, 1000
    refute_receive {:frame, ^canvas_peer, %{"type" => "canvas_commit"}}, 100

    Room.control(space_id, %{"user_id" => 7}, "workspace")
    assert_receive {:deliver, %{"type" => "server_reconnect", "reason" => "access_revoked"}}, 500
    refute_receive {:frame, ^canvas_peer, %{"type" => "server_reconnect"}}, 100

    send(ws_peer, :stop)
    send(canvas_peer, :stop)
  end

  test "revocation closes only the named login session, or every session but the kept one", %{
    room: room,
    canvas: canvas
  } do
    in_session = fn id -> update_in(client(false, canvas).identity, &Map.put(&1, "session_id", id)) end
    phone = listener(room, in_session.("phone"))
    laptop = listener(room, in_session.("laptop"))
    stranger = in_session.("phone")
    other_user = listener(room, put_in(stranger.identity["user_id"], 8))
    for pid <- [phone, laptop, other_user], do: assert_receive({:frame, ^pid, %{"type" => "init_items"}})

    Room.control(nil, %{"session_id" => "phone", "user_id" => 7}, nil)
    assert_receive {:frame, ^phone, %{"type" => "server_reconnect", "reason" => "access_revoked"}}, 500
    refute_receive {:frame, ^laptop, %{"type" => "server_reconnect"}}, 100
    refute_receive {:frame, ^other_user, %{"type" => "server_reconnect"}}, 50

    # Password change from the laptop: every other session of the user re-authenticates.
    Room.control(nil, %{"user_id" => 7, "keep_session_id" => "laptop"}, nil)
    assert_receive {:frame, ^phone, %{"type" => "server_reconnect"}}, 500
    refute_receive {:frame, ^laptop, %{"type" => "server_reconnect"}}, 100
    refute_receive {:frame, ^other_user, %{"type" => "server_reconnect"}}, 50

    for pid <- [phone, laptop, other_user], do: send(pid, :stop)
  end

  test "call channels scope voice notices and signaling to peers in the same channel", %{
    room: room,
    canvas: canvas
  } do
    :ok = Room.join(room, self(), client(false, canvas))
    assert_receive {:deliver, %{"rtc_canvas_connection_id" => connection, "rtc_canvas_connection_hash" => proof}}

    join_rtc = fn ->
      pid = listener(room, client(true, canvas))
      assert_receive {:frame, ^pid, %{"type" => "rtc_ready"}}
      :ok = Room.submit(room, pid, %{
        "type" => "rtc_join",
        "canvas_protocol" => 2,
        "canvas_transport" => "broker-v1",
        "canvas_connection_id" => connection,
        "canvas_connection_hash" => proof
      })
      assert_receive {:frame, ^pid, %{"type" => "rtc_peers", "self_peer_id" => peer_id}}
      {pid, peer_id}
    end

    {a, a_id} = join_rtc.()
    {b, b_id} = join_rtc.()
    {c, c_id} = join_rtc.()

    :ok = Room.submit(room, a, %{"type" => "voice_state", "active" => true, "muted" => false, "channel" => "standup"})
    assert_receive {:frame, ^b, %{"type" => "voice_state", "peer_id" => ^a_id, "channel" => "standup"}}
    # Legacy clients without a channel join the default channel.
    :ok = Room.submit(room, b, %{"type" => "voice_state", "active" => true, "muted" => false})
    assert_receive {:frame, ^a, %{"type" => "voice_state", "peer_id" => ^b_id, "channel" => "general"}}
    refute_receive {:frame, ^a, %{"type" => "voice_notice"}}, 30

    :ok = Room.submit(room, c, %{"type" => "voice_state", "active" => true, "muted" => false, "channel" => "standup"})
    assert_receive {:frame, ^a, %{"type" => "voice_notice", "event" => "voice_join", "peer_id" => ^c_id, "channel" => "standup"}}
    refute_receive {:frame, ^b, %{"type" => "voice_notice"}}, 30

    # Media is negotiated only with the broker SFU of the member's channel.
    assert_receive {:frame, ^c, %{"type" => "sfu_signal", "action" => "offer", "tracks" => tracks}}, 5_000
    assert Enum.any?(tracks, fn {_, t} -> t["peer_id"] == a_id end)
    refute Enum.any?(tracks, fn {_, t} -> t["peer_id"] == b_id end)
    offer = %{"type" => "rtc_signal", "action" => "offer", "description" => %{"type" => "offer", "sdp" => "v=0"}}
    assert {:error, "RTC_SIGNAL_INVALID"} = Room.submit(room, a, Map.put(offer, "peer_id", c_id))
    refute_receive {:frame, ^c, %{"type" => "rtc_signal"}}, 30

    # Moving channels: the old channel hears a leave and the new one a join.
    :ok = Room.submit(room, c, %{"type" => "voice_state", "active" => true, "muted" => false, "channel" => "general"})
    assert_receive {:frame, ^a, %{"type" => "voice_notice", "event" => "voice_leave", "peer_id" => ^c_id}}
    assert_receive {:frame, ^b, %{"type" => "voice_notice", "event" => "voice_join", "peer_id" => ^c_id}}

    # Garbage channel ids fall back to the default channel.
    :ok = Room.submit(room, a, %{"type" => "voice_state", "active" => true, "muted" => false, "channel" => "../x"})
    assert_receive {:frame, ^b, %{"type" => "voice_state", "peer_id" => ^a_id, "channel" => "general"}}
  end

  test "call channels admit only peers the canvas server allows and revoke on delete", %{room: room, canvas: canvas} do
    :ok = Room.join(room, self(), client(false, canvas))
    assert_receive {:deliver, %{"rtc_canvas_connection_id" => connection, "rtc_canvas_connection_hash" => proof}}

    join_rtc = fn ->
      pid = listener(room, client(true, canvas))
      assert_receive {:frame, ^pid, %{"type" => "rtc_ready"}}
      :ok = Room.submit(room, pid, %{
        "type" => "rtc_join",
        "canvas_protocol" => 2,
        "canvas_transport" => "broker-v1",
        "canvas_connection_id" => connection,
        "canvas_connection_hash" => proof
      })
      assert_receive {:frame, ^pid, %{"type" => "rtc_peers", "self_peer_id" => peer_id}}
      {pid, peer_id}
    end

    {a, a_id} = join_rtc.()
    {b, _b_id} = join_rtc.()

    :ok = Room.submit(room, a, %{"type" => "voice_state", "active" => true, "muted" => false, "channel" => "secret"})
    assert_receive {:frame, ^a, %{"type" => "error", "code" => "VOICE_CHANNEL_DENIED", "channel" => "secret"}}
    refute_receive {:frame, ^b, %{"type" => "voice_state", "peer_id" => ^a_id}}, 50

    :ok = Room.submit(room, a, %{"type" => "voice_state", "active" => true, "muted" => false, "channel" => "standup"})
    assert_receive {:frame, ^b, %{"type" => "voice_state", "peer_id" => ^a_id, "active" => true, "channel" => "standup"}}
    # Muting inside an admitted channel does not need another check.
    :ok = Room.submit(room, a, %{"type" => "voice_state", "active" => true, "muted" => true, "channel" => "standup"})
    assert_receive {:frame, ^b, %{"type" => "voice_state", "peer_id" => ^a_id, "muted" => true}}

    # Deleting the channel item removes everyone from that call.
    send(room, {:voice_revoke, [%{"event" => %{"type" => "canvas_commit", "items" => %{"standup" => nil}}, "permissions" => %{"standup" => []}}]})
    assert_receive {:frame, ^a, %{"type" => "voice_channel_revoked", "channel" => "standup"}}
    assert_receive {:frame, ^b, %{"type" => "voice_state", "peer_id" => ^a_id, "active" => false, "channel" => "general"}}

    # A permission change that hides the channel also revokes; unrelated items do not.
    :ok = Room.submit(room, a, %{"type" => "voice_state", "active" => true, "muted" => false, "channel" => "standup"})
    assert_receive {:frame, ^b, %{"type" => "voice_state", "peer_id" => ^a_id, "active" => true}}
    channel_item = %{"kind" => "channel", "channelType" => "voice", "name" => "x"}
    send(room, {:voice_revoke, [%{"event" => %{"type" => "canvas_commit", "items" => %{"other" => nil, "standup" => channel_item}}, "permissions" => %{"standup" => ["group"]}}]})
    refute_receive {:frame, ^a, %{"type" => "voice_channel_revoked"}}, 50
    send(room, {:voice_revoke, [%{"event" => %{"type" => "canvas_commit", "items" => %{"standup" => channel_item}}, "permissions" => %{"standup" => ["managers"]}}]})
    assert_receive {:frame, ^a, %{"type" => "voice_channel_revoked", "channel" => "standup"}}
  end

  test "voice notification events reach only other voice-connected peers", %{
    room: room,
    canvas: canvas
  } do
    :ok = Room.join(room, self(), client(false, canvas))
    assert_receive {:deliver, %{"rtc_canvas_connection_id" => connection, "rtc_canvas_connection_hash" => proof}}

    join_rtc = fn ->
      pid = listener(room, client(true, canvas))
      assert_receive {:frame, ^pid, %{"type" => "rtc_ready"}}
      :ok = Room.submit(room, pid, %{
        "type" => "rtc_join",
        "canvas_protocol" => 2,
        "canvas_transport" => "broker-v1",
        "canvas_connection_id" => connection,
        "canvas_connection_hash" => proof
      })
      assert_receive {:frame, ^pid, %{"type" => "rtc_peers", "self_peer_id" => peer_id}}
      {pid, peer_id}
    end

    {sender, sender_id} = join_rtc.()
    {voice_peer, voice_peer_id} = join_rtc.()
    {idle_peer, _idle_id} = join_rtc.()

    # Connected peer joins voice first so it receives subsequent notices.
    :ok = Room.submit(room, voice_peer, %{"type" => "voice_state", "active" => true, "muted" => false})
    assert_receive {:frame, ^voice_peer, %{"type" => "voice_state", "peer_id" => ^voice_peer_id, "active" => true}}
    refute_receive {:frame, ^voice_peer, %{"type" => "voice_notice"}}, 30
    refute_receive {:frame, ^idle_peer, %{"type" => "voice_notice"}}, 30

    # Sender joins voice -> voice_peer hears voice_join; sender and idle_peer do not.
    :ok = Room.submit(room, sender, %{"type" => "voice_state", "active" => true, "muted" => false})
    assert_receive {:frame, ^voice_peer, %{"type" => "voice_notice", "event" => "voice_join", "peer_id" => ^sender_id}}
    refute_receive {:frame, ^sender, %{"type" => "voice_notice"}}, 30
    refute_receive {:frame, ^idle_peer, %{"type" => "voice_notice"}}, 30

    # Mute toggle emits no notice.
    :ok = Room.submit(room, sender, %{"type" => "voice_state", "active" => true, "muted" => true})
    assert_receive {:frame, ^voice_peer, %{"type" => "voice_state", "peer_id" => ^sender_id, "muted" => true}}
    refute_receive {:frame, ^voice_peer, %{"type" => "voice_notice"}}, 30

    # Screen share start -> stop.
    :ok = Room.submit(room, sender, %{"type" => "voice_state", "active" => true, "muted" => true, "screen_sharing" => true})
    assert_receive {:frame, ^voice_peer, %{"type" => "voice_notice", "event" => "screen_share_start", "peer_id" => ^sender_id}}
    refute_receive {:frame, ^sender, %{"type" => "voice_notice"}}, 30
    refute_receive {:frame, ^idle_peer, %{"type" => "voice_notice"}}, 30

    :ok = Room.submit(room, sender, %{"type" => "voice_state", "active" => true, "muted" => true, "screen_sharing" => false})
    assert_receive {:frame, ^voice_peer, %{"type" => "voice_notice", "event" => "screen_share_stop", "peer_id" => ^sender_id}}
    refute_receive {:frame, ^sender, %{"type" => "voice_notice"}}, 30
    refute_receive {:frame, ^idle_peer, %{"type" => "voice_notice"}}, 30

    # Explicit voice leave emits voice_leave.
    :ok = Room.submit(room, sender, %{"type" => "voice_state", "active" => false, "muted" => false, "screen_sharing" => false})
    assert_receive {:frame, ^voice_peer, %{"type" => "voice_notice", "event" => "voice_leave", "peer_id" => ^sender_id}}
    refute_receive {:frame, ^sender, %{"type" => "voice_notice"}}, 30
    refute_receive {:frame, ^idle_peer, %{"type" => "voice_notice"}}, 30

    # Duplicate leave or idle disconnect emits nothing.
    :ok = Room.submit(room, idle_peer, %{"type" => "rtc_disconnect"})
    assert_receive {:frame, ^voice_peer, %{"type" => "rtc_peer_left"}}
    refute_receive {:frame, ^voice_peer, %{"type" => "voice_notice"}}, 30

    # Abrupt disconnect while voice_active emits voice_leave to remaining voice peers.
    :ok = Room.submit(room, sender, %{"type" => "voice_state", "active" => true, "muted" => false, "screen_sharing" => true})
    assert_receive {:frame, ^voice_peer, %{"type" => "voice_notice", "event" => "voice_join", "peer_id" => ^sender_id}}
    :ok = Room.submit(room, sender, %{"type" => "rtc_disconnect"})
    assert_receive {:frame, ^voice_peer, %{"type" => "rtc_peer_left", "peer_id" => ^sender_id}}
    assert_receive {:frame, ^voice_peer, %{"type" => "voice_notice", "event" => "voice_leave", "peer_id" => ^sender_id}}
    refute_receive {:frame, ^voice_peer, %{"type" => "voice_notice", "event" => "screen_share_stop"}}, 30

    for pid <- [sender, voice_peer, idle_peer], do: send(pid, :stop)
  end
end
