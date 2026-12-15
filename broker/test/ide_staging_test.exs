defmodule AgoraBroker.IdeStagingTestBackend do
  def query(input) do
    observer = Application.fetch_env!(:agora_broker, :ide_test_observer)
    store = Application.fetch_env!(:agora_broker, :ide_test_store)
    event = input["event"]
    if event["type"] == "ide_vm_lease", do: send(observer, {:lease, event})

    if event["type"] == "workspace_files" do
      op = event["operation"]
      path = event["path"]
      send(observer, {:vm_op, op, path, event})

      if delay = Application.get_env(:agora_broker, :ide_test_read_delay_ms) do
        if op == "read", do: Process.sleep(delay)
      end

      case op do
        "read" ->
          case Agent.get(store, &Map.get(&1, path)) do
            nil ->
              {:ok,
               %{
                 "route" => input["route"],
                 "response" => %{
                   "type" => "workspace_files_result",
                   "request_id" => input["route"]["request_id"],
                   "ok" => false,
                   "code" => "FILE_NOT_FOUND"
                 }
               }}

            file ->
              {:ok,
               %{
                 "route" => input["route"],
                 "response" => %{
                   "type" => "workspace_files_result",
                   "request_id" => input["route"]["request_id"],
                   "ok" => true,
                   "result" => %{
                     "path" => path,
                     "fileId" => file.file_id,
                     "etag" => file.etag,
                     "resourceId" => file.resource_id,
                     "mtime" => 1_700_000_000_000,
                     "content" => Base.encode64(file.content),
                     "document" => file.document
                   }
                 }
               }}
          end

        "write" ->
          raw = Base.decode64!(event["content"] || "")
          new_etag = :crypto.hash(:sha256, raw) |> Base.encode16(case: :lower)

          result =
            Agent.get_and_update(store, fn map ->
              existing = Map.get(map, path)

              if existing && event["etag"] && event["etag"] != existing.etag do
                {{:error, "FILE_CONFLICT"}, map}
              else
                file_id = (existing && existing.file_id) || event["fileId"] || "fid-new"

                updated = %{
                  file_id: file_id,
                  etag: new_etag,
                  resource_id: "1:10:#{System.unique_integer([:positive])}",
                  content: raw,
                  document: "crdt-doc"
                }

                {{:ok, updated, is_nil(existing)}, Map.put(map, path, updated)}
              end
            end)

          case result do
            {:ok, updated, created} ->
              {:ok,
               %{
                 "route" => input["route"],
                 "response" => %{
                   "type" => "workspace_files_result",
                   "request_id" => input["route"]["request_id"],
                   "ok" => true,
                   "result" => %{
                     "path" => path,
                     "fileId" => updated.file_id,
                     "etag" => updated.etag,
                     "resourceId" => updated.resource_id,
                     "created" => created
                   }
                 }
               }}

            {:error, code} ->
              {:ok,
               %{
                 "route" => input["route"],
                 "response" => %{
                   "type" => "workspace_files_result",
                   "request_id" => input["route"]["request_id"],
                   "ok" => false,
                   "code" => code
                 }
               }}
          end
      end
    else
      {:ok,
       %{
         "route" => input["route"],
         "response" => %{
           "type" => "canvas_snapshot",
           "request_id" => input["route"]["request_id"],
           "sync_protocol" => 2,
           "revision" => 0,
           "accepted_count" => 0,
           "items" => %{}
         },
         "broadcasts" => []
       }}
    end
  end
end

defmodule AgoraBroker.IdeStagingTest do
  use ExUnit.Case, async: false
  alias AgoraBroker.{Room, Policy}

  setup do
    prev_backend = Application.get_env(:agora_broker, :backend)
    prev_idle = Application.get_env(:agora_broker, :ide_stage_idle_ms)

    {:ok, store} =
      Agent.start_link(fn ->
        %{
          "/main.py" => %{
            file_id: "fid-main",
            etag: "etag-initial",
            resource_id: "1:1:1",
            content: "print('disk original')\n",
            document: "crdt-doc"
          },
          "/clean.txt" => %{
            file_id: "fid-clean",
            etag: "etag-clean",
            resource_id: "1:2:1",
            content: "hello clean\n",
            document: "crdt-doc"
          }
        }
      end)

    Application.put_env(:agora_broker, :backend, AgoraBroker.IdeStagingTestBackend)
    Application.put_env(:agora_broker, :ide_test_observer, self())
    Application.put_env(:agora_broker, :ide_test_store, store)
    Application.delete_env(:agora_broker, :ide_test_read_delay_ms)
    Application.delete_env(:agora_broker, :ide_stage_idle_ms)

    on_exit(fn ->
      if prev_backend, do: Application.put_env(:agora_broker, :backend, prev_backend), else: Application.delete_env(:agora_broker, :backend)
      if prev_idle, do: Application.put_env(:agora_broker, :ide_stage_idle_ms, prev_idle), else: Application.delete_env(:agora_broker, :ide_stage_idle_ms)
      Application.delete_env(:agora_broker, :ide_test_read_delay_ms)
      if Process.alive?(store), do: Agent.stop(store)
    end)

    %{store: store}
  end

  defp join_client(room, canvas_id, user_id, nickname, opts \\ []) do
    write_groups = Keyword.get(opts, :write_groups, ["default"])
    conn_id = "conn-#{user_id}-#{System.unique_integer([:positive])}"
    parent = self()

    pid =
      spawn_link(fn ->
        forward_loop(parent, user_id)
      end)

    client = %{
      route: %{"canvas_id" => canvas_id, "scope" => "canvas", "connection_id" => conn_id},
      ws_port: 8002,
      identity:
        Policy.compile(%{
          "canvas_id" => canvas_id,
          "scope" => "canvas",
          "connection_id" => conn_id,
          "user_id" => user_id,
          "nickname" => nickname,
          "tag_number" => user_id,
          "groups" => ["default"],
          "write_groups" => write_groups,
          "execute_groups" => ["default"],
          "is_admin" => false,
          "settings_revision" => 1,
          "expires_at" => System.system_time(:second) + 600
        }),
      response: %{},
      sync_client_id: "tab-#{user_id}",
      rtc: false
    }

    :ok = Room.join(room, pid, client)
    assert_receive {:delivered, ^user_id, %{"type" => "init_items"}}, 2000
    pid
  end

  defp forward_loop(parent, tag) do
    receive do
      {:deliver, payload} ->
        send(parent, {:delivered, tag, payload})
        forward_loop(parent, tag)

      {:close, _} ->
        :ok
    end
  end

  test "room renews a VM lease for the IDE and then for a staged file without any clients" do
    id = System.unique_integer([:positive])
    {:ok, room} = Room.ensure({8002, "canvas", id})
    user = join_client(room, id, 1, "Alice")
    :ok = Room.submit(room, user, %{"type" => "ide_context_set"})
    assert_receive {:lease, %{"open" => true, "staged" => false}}, 1000
    :ok = Room.submit(room, user, %{"type" => "ide_stage_open", "path" => "/main.py", "request_id" => "open"})
    assert_receive {:delivered, 1, %{"type" => "ide_stage_open_result", "ok" => true}}, 1000
    Room.leave(room, user)
    send(room, :lease)
    assert_receive {:lease, %{"open" => false, "staged" => true}}, 1000
  end

  test "single-flight concurrency lock runs VM read strictly once for simultaneous opens, and staged edits stay isolated from VM disk", %{store: store} do
    Application.put_env(:agora_broker, :ide_test_read_delay_ms, 80)
    canvas_id = System.unique_integer([:positive])
    {:ok, room} = Room.ensure({8002, "canvas", canvas_id})

    u1 = join_client(room, canvas_id, 1, "Alice")
    u2 = join_client(room, canvas_id, 2, "Bob")
    u3 = join_client(room, canvas_id, 3, "Carol")

    # Three users open /main.py concurrently while VM read is in flight.
    :ok = Room.submit(room, u1, %{"type" => "ide_stage_open", "path" => "/main.py", "request_id" => "open-1"})
    :ok = Room.submit(room, u2, %{"type" => "ide_stage_open", "path" => "/main.py", "request_id" => "open-2"})
    :ok = Room.submit(room, u3, %{"type" => "ide_stage_open", "path" => "/main.py", "request_id" => "open-3"})

    # Strictly ONE VM read must occur.
    assert_receive {:vm_op, "read", "/main.py", _}, 1000
    refute_receive {:vm_op, "read", "/main.py", _}, 150

    assert_receive {:delivered, 1, %{"type" => "ide_stage_open_result", "request_id" => "open-1", "ok" => true, "loaded_from_vm" => true, "stage_id" => stage_id, "current_content" => "print('disk original')\n"}}, 1000
    assert_receive {:delivered, 2, %{"type" => "ide_stage_open_result", "request_id" => "open-2", "ok" => true, "loaded_from_vm" => false, "stage_id" => ^stage_id, "current_content" => "print('disk original')\n"}}, 1000
    assert_receive {:delivered, 3, %{"type" => "ide_stage_open_result", "request_id" => "open-3", "ok" => true, "loaded_from_vm" => false, "stage_id" => ^stage_id}}, 1000

    # Alice edits in staging via Yjs delta.
    delta_b64 = Base.encode64(<<1, 2, 3, 4>>)
    :ok =
      Room.submit(room, u1, %{
        "type" => "ide_stage_update",
        "path" => "/main.py",
        "stage_id" => stage_id,
        "update" => delta_b64,
        "content" => "print('staged edit!')\n",
        "request_id" => "upd-1"
      })

    assert_receive {:delivered, 1, %{"type" => "ide_stage_ack", "request_id" => "upd-1", "ok" => true, "dirty" => true, "version" => 2}}, 1000
    assert_receive {:delivered, 2, %{"type" => "ide_stage_updated", "path" => "/main.py", "update" => ^delta_b64, "dirty" => true, "version" => 2}}, 1000

    # VM disk MUST still contain the original untouched content (so terminal reads see disk content).
    assert Agent.get(store, & &1["/main.py"].content) == "print('disk original')\n"
    refute_receive {:vm_op, "write", "/main.py", _}, 100

    # A 4th user joins later and opens /main.py -> 0 VM reads, immediately gets staged Yjs updates + content!
    u4 = join_client(room, canvas_id, 4, "Dave")
    :ok = Room.submit(room, u4, %{"type" => "ide_stage_open", "path" => "/main.py", "request_id" => "open-4"})
    refute_receive {:vm_op, "read", "/main.py", _}, 100

    assert_receive {:delivered, 4, %{
      "type" => "ide_stage_open_result",
      "request_id" => "open-4",
      "ok" => true,
      "loaded_from_vm" => false,
      "stage_id" => ^stage_id,
      "base_content" => "print('disk original')\n",
      "current_content" => "print('staged edit!')\n",
      "yjs_updates" => [^delta_b64],
      "dirty" => true
    }}, 1000

    # Explicit save persists to VM disk.
    :ok = Room.submit(room, u1, %{"type" => "ide_stage_save", "path" => "/main.py", "stage_id" => stage_id, "request_id" => "save-1"})
    assert_receive {:vm_op, "write", "/main.py", _}, 1000
    assert_receive {:delivered, 1, %{"type" => "ide_stage_save_result", "request_id" => "save-1", "ok" => true, "saved" => true, "dirty" => false}}, 1000
    assert Agent.get(store, & &1["/main.py"].content) == "print('staged edit!')\n"
  end

  test "idle timeout automatically saves dirty staged files to VM and evicts them from staging", %{store: store} do
    Application.put_env(:agora_broker, :ide_stage_idle_ms, 250)
    canvas_id = System.unique_integer([:positive])
    {:ok, room} = Room.ensure({8002, "canvas", canvas_id})

    u1 = join_client(room, canvas_id, 10, "Eve")
    :ok = Room.submit(room, u1, %{"type" => "ide_stage_open", "path" => "/main.py", "request_id" => "idle-open"})
    assert_receive {:delivered, 10, %{"type" => "ide_stage_open_result", "request_id" => "idle-open", "stage_id" => stage_id}}, 1000

    :ok =
      Room.submit(room, u1, %{
        "type" => "ide_stage_update",
        "path" => "/main.py",
        "stage_id" => stage_id,
        "update" => Base.encode64(<<9, 8, 7>>),
        "content" => "print('auto saved on idle')\n",
        "request_id" => "idle-upd"
      })

    assert_receive {:delivered, 10, %{"type" => "ide_stage_ack", "request_id" => "idle-upd", "ok" => true}}, 1000
    assert Agent.get(store, & &1["/main.py"].content) == "print('disk original')\n"

    # Wait for idle timeout to trigger auto-save + eviction.
    assert_receive {:vm_op, "write", "/main.py", _}, 1500
    assert_receive {:delivered, 10, %{"type" => "ide_stage_evicted", "path" => "/main.py", "reason" => "idle_autosave", "saved" => true}}, 1500
    assert Agent.get(store, & &1["/main.py"].content) == "print('auto saved on idle')\n"

    # Staging list is now empty.
    :ok = Room.submit(room, u1, %{"type" => "ide_stage_list", "request_id" => "list-after"})
    assert_receive {:delivered, 10, %{"type" => "ide_stage_list_result", "request_id" => "list-after", "files" => []}}, 1000
  end

  test "idle timeout evicts clean staged files without unnecessary VM write" do
    Application.put_env(:agora_broker, :ide_stage_idle_ms, 200)
    canvas_id = System.unique_integer([:positive])
    {:ok, room} = Room.ensure({8002, "canvas", canvas_id})

    u1 = join_client(room, canvas_id, 11, "Frank")
    :ok = Room.submit(room, u1, %{"type" => "ide_stage_open", "path" => "/clean.txt", "request_id" => "clean-open"})
    assert_receive {:delivered, 11, %{"type" => "ide_stage_open_result", "request_id" => "clean-open", "ok" => true}}, 1000

    assert_receive {:delivered, 11, %{"type" => "ide_stage_evicted", "path" => "/clean.txt", "reason" => "idle_evict", "saved" => false}}, 1500
    refute_receive {:vm_op, "write", "/clean.txt", _}, 100
  end

  test "read-only users can open staged files but cannot mutate or save, and traversal paths are rejected" do
    canvas_id = System.unique_integer([:positive])
    {:ok, room} = Room.ensure({8002, "canvas", canvas_id})

    reader = join_client(room, canvas_id, 12, "Grace", write_groups: [])

    assert {:error, "PATH_INVALID"} =
             Room.submit(room, reader, %{"type" => "ide_stage_open", "path" => "/../etc/passwd", "request_id" => "bad-path"})

    :ok = Room.submit(room, reader, %{"type" => "ide_stage_open", "path" => "/main.py", "request_id" => "r-open"})
    assert_receive {:delivered, 12, %{"type" => "ide_stage_open_result", "request_id" => "r-open", "ok" => true, "stage_id" => stage_id}}, 1000

    assert {:error, "ITEM_WRITE_DENIED"} =
             Room.submit(room, reader, %{
               "type" => "ide_stage_update",
               "path" => "/main.py",
               "stage_id" => stage_id,
               "update" => Base.encode64(<<1>>),
               "content" => "nope",
               "request_id" => "r-upd"
             })

    assert {:error, "ITEM_WRITE_DENIED"} =
             Room.submit(room, reader, %{
               "type" => "ide_stage_save",
               "path" => "/main.py",
               "stage_id" => stage_id,
               "request_id" => "r-save"
             })
  end
end
