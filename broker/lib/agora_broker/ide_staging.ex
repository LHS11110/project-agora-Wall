defmodule AgoraBroker.IdeStaging do
  @moduledoc """
  Per-canvas IDE file staging area owned by `AgoraBroker.Room`.

  Guarantees:
  1. Single-flight concurrency lock (mutex) per file path when promoting a VM
     file into staging: concurrent `ide_stage_open` requests trigger at most
     one `workspace_files` read; additional callers wait on the in-flight load
     and share the resulting staged document.
  2. Isolation from VM disk: live Yjs collaborative edits stay in the staging
     area until explicitly saved (`ide_stage_save`) or automatically flushed
     after idle timeout, so reading the file directly from a VM terminal shows
     the existing disk content until saved.
  3. Idle auto-save and eviction: if nobody interacts with a staged file for
     `idle_timeout_ms` (default 5 minutes, configurable via `IDE_STAGE_IDLE_MS`
     or `ide_stage_config`), dirty changes are automatically written back to
     the VM workspace and the entry is removed from staging.
  """

  alias AgoraBroker.Policy

  @default_idle_ms 300_000
  @min_idle_ms 10_000
  @max_idle_ms 3_600_000
  @max_staged_files 64
  @max_file_bytes 131_072
  @max_update_bytes 262_144
  @max_yjs_log_bytes 524_288
  @compact_hint_updates 120
  @compact_hint_bytes 131_072

  def default_idle_timeout_ms do
    case Application.get_env(:agora_broker, :ide_stage_idle_ms) do
      ms when is_integer(ms) and ms > 0 ->
        ms

      _ ->
        case Integer.parse(System.get_env("IDE_STAGE_IDLE_MS") || "") do
          {ms, ""} when ms >= @min_idle_ms and ms <= @max_idle_ms -> ms
          _ -> @default_idle_ms
        end
    end
  end

  def new do
    %{
      idle_timeout_ms: default_idle_timeout_ms(),
      files: %{},
      tasks: %{}
    }
  end

  def has_staged?(%{files: files}), do: map_size(files) > 0
  def has_staged?(_), do: false

  def event_type?(type) do
    type in [
      "ide_stage_list",
      "ide_stage_open",
      "ide_stage_update",
      "ide_stage_compact",
      "ide_stage_awareness",
      "ide_stage_touch",
      "ide_stage_close",
      "ide_stage_save",
      "ide_stage_unstage",
      "ide_stage_config"
    ]
  end

  def valid_path?(path) when is_binary(path) do
    cond do
      path == "" or byte_size(path) > 4096 -> false
      not String.starts_with?(path, "/") -> false
      String.contains?(path, ["\\", <<0>>]) -> false
      path == "/" -> false
      true ->
        path
        |> String.slice(1..-1//1)
        |> String.split("/")
        |> Enum.all?(fn part ->
          part != "" and part != "." and part != ".." and
            not String.starts_with?(part, ".agora-write-") and
            byte_size(part) <= 255
        end)
    end
  end

  def valid_path?(_), do: false

  def can_read?(identity) do
    identity["is_admin"] == true or (identity["groups"] || []) != []
  end

  def can_write?(identity) do
    identity["is_admin"] == true or
      ((identity["groups"] || []) != [] and (identity["write_groups"] || []) != [])
  end

  def handle(client, %{"type" => "ide_stage_list"} = event, state) do
    if not can_read?(client.identity) do
      {:reply, {:error, "WORKSPACE_ACCESS_DENIED"}, state}
    else
      staging = state.ide_staging
      deliver(client.pid, %{
        "type" => "ide_stage_list_result",
        "request_id" => event["request_id"],
        "ok" => true,
        "idle_timeout_ms" => staging.idle_timeout_ms,
        "files" => list_summaries(staging, state)
      })

      {:reply, :ok, state}
    end
  end

  def handle(client, %{"type" => "ide_stage_open"} = event, state) do
    path = event["path"]

    cond do
      not can_read?(client.identity) ->
        {:reply, {:error, "WORKSPACE_ACCESS_DENIED"}, state}

      not valid_path?(path) ->
        {:reply, {:error, "PATH_INVALID"}, state}

      true ->
        staging = state.ide_staging

        case Map.get(staging.files, path) do
          nil ->
            if map_size(staging.files) >= @max_staged_files do
              {:reply, {:error, "IDE_STAGE_LIMIT_REACHED"}, state}
            else
              start_load(client, path, event["request_id"], state)
            end

          %{status: :loading} = entry ->
            # Concurrency lock held: attach caller to the single in-flight VM read.
            waiter = %{pid: client.pid, request_id: event["request_id"], client: client}
            updated = %{entry | waiters: entry.waiters ++ [waiter]}
            staging = put_in(staging.files[path], updated)
            {:reply, :ok, %{state | ide_staging: staging}}

          %{status: :staged} = entry ->
            # Already staged: zero VM reads, immediately serve live staged state.
            entry =
              entry
              |> attach_editor(client)
              |> touch_entry(staging.idle_timeout_ms)

            staging = put_in(staging.files[path], entry)
            state = %{state | ide_staging: staging}

            deliver(client.pid, open_reply(entry, event["request_id"], staging.idle_timeout_ms, false, state))
            broadcast_status(entry, staging.idle_timeout_ms, state)
            {:reply, :ok, state}
        end
    end
  end

  def handle(client, %{"type" => "ide_stage_update"} = event, state) do
    path = event["path"]
    stage_id = event["stage_id"]
    update_b64 = event["update"]
    content = event["content"]

    cond do
      not can_write?(client.identity) ->
        {:reply, {:error, "ITEM_WRITE_DENIED"}, state}

      not valid_path?(path) or not is_binary(stage_id) or not is_binary(update_b64) ->
        {:reply, {:error, "IDE_STAGE_REQUEST_INVALID"}, state}

      byte_size(update_b64) > @max_update_bytes ->
        {:reply, {:error, "IDE_STAGE_UPDATE_TOO_LARGE"}, state}

      not is_nil(content) and (not is_binary(content) or byte_size(content) > @max_file_bytes or not String.valid?(content)) ->
        {:reply, {:error, "FILE_TOO_LARGE"}, state}

      match?(:error, Base.decode64(update_b64)) ->
        {:reply, {:error, "IDE_STAGE_REQUEST_INVALID"}, state}

      true ->
        staging = state.ide_staging

        case Map.get(staging.files, path) do
          %{status: :staged, stage_id: ^stage_id} = entry ->
            next_bytes = entry.yjs_bytes + byte_size(update_b64)

            if next_bytes > @max_yjs_log_bytes and is_nil(content) do
              {:reply, {:error, "IDE_STAGE_COMPACT_REQUIRED"}, state}
            else
              next_content = if is_binary(content), do: content, else: entry.current_content
              next_dirty = next_content != entry.base_content or entry.dirty or byte_size(update_b64) > 0
              dirty = if is_binary(content), do: next_content != entry.base_content, else: next_dirty
              next_version = entry.version + 1
              next_updates = entry.yjs_updates ++ [update_b64]

              entry =
                %{
                  entry
                  | current_content: next_content,
                    yjs_updates: next_updates,
                    yjs_bytes: next_bytes,
                    dirty: dirty,
                    version: next_version,
                    last_writer: client
                }
                |> attach_editor(client)
                |> touch_entry(staging.idle_timeout_ms)

              staging = put_in(staging.files[path], entry)
              state = %{state | ide_staging: staging}
              expires_at = entry.last_activity_at + staging.idle_timeout_ms
              needs_compact =
                length(entry.yjs_updates) >= @compact_hint_updates or
                  entry.yjs_bytes >= @compact_hint_bytes

              deliver(client.pid, %{
                "type" => "ide_stage_ack",
                "request_id" => event["request_id"],
                "ok" => true,
                "path" => path,
                "stage_id" => stage_id,
                "version" => entry.version,
                "dirty" => entry.dirty,
                "last_activity_at" => entry.last_activity_at,
                "expires_at" => expires_at,
                "needs_compact" => needs_compact
              })

              broadcast_others(client.pid, state, %{
                "type" => "ide_stage_updated",
                "path" => path,
                "stage_id" => stage_id,
                "version" => entry.version,
                "update" => update_b64,
                "dirty" => entry.dirty,
                "last_activity_at" => entry.last_activity_at,
                "expires_at" => expires_at,
                "sender_connection_id" => client.route["connection_id"],
                "author" => public_author(client.identity)
              })

              {:reply, :ok, state}
            end

          _ ->
            {:reply, {:error, "IDE_STAGE_NOT_FOUND"}, state}
        end
    end
  end

  def handle(client, %{"type" => "ide_stage_compact"} = event, state) do
    path = event["path"]
    stage_id = event["stage_id"]
    snapshot = event["snapshot"]
    content = event["content"]
    base_version = event["base_version"]

    cond do
      not can_write?(client.identity) ->
        {:reply, {:error, "ITEM_WRITE_DENIED"}, state}

      not valid_path?(path) or not is_binary(stage_id) or not is_binary(snapshot) or
          not is_binary(content) or not is_integer(base_version) ->
        {:reply, {:error, "IDE_STAGE_REQUEST_INVALID"}, state}

      byte_size(snapshot) > @max_update_bytes or byte_size(content) > @max_file_bytes or
          not String.valid?(content) ->
        {:reply, {:error, "FILE_TOO_LARGE"}, state}

      match?(:error, Base.decode64(snapshot)) ->
        {:reply, {:error, "IDE_STAGE_REQUEST_INVALID"}, state}

      true ->
        staging = state.ide_staging

        case Map.get(staging.files, path) do
          %{status: :staged, stage_id: ^stage_id} = entry ->
            entry =
              if base_version == entry.version do
                %{
                  entry
                  | yjs_snapshot: snapshot,
                    yjs_updates: [],
                    yjs_bytes: byte_size(snapshot),
                    current_content: content,
                    dirty: content != entry.base_content,
                    last_writer: client
                }
              else
                # Newer updates arrived after client snapshot; keep updates, only refresh content if needed.
                entry
              end

            staging = put_in(staging.files[path], entry)
            deliver(client.pid, %{
              "type" => "ide_stage_ack",
              "request_id" => event["request_id"],
              "ok" => true,
              "path" => path,
              "stage_id" => stage_id,
              "version" => entry.version,
              "dirty" => entry.dirty,
              "compacted" => base_version == entry.version
            })

            {:reply, :ok, %{state | ide_staging: staging}}

          _ ->
            {:reply, {:error, "IDE_STAGE_NOT_FOUND"}, state}
        end
    end
  end

  def handle(client, %{"type" => "ide_stage_awareness"} = event, state) do
    path = event["path"]
    stage_id = event["stage_id"]
    cursor = event["cursor"]

    cond do
      not can_read?(client.identity) ->
        {:reply, {:error, "WORKSPACE_ACCESS_DENIED"}, state}

      not valid_path?(path) or not is_binary(stage_id) ->
        {:reply, {:error, "IDE_STAGE_REQUEST_INVALID"}, state}

      not is_nil(cursor) and not valid_cursor?(cursor) ->
        {:reply, {:error, "IDE_STAGE_REQUEST_INVALID"}, state}

      true ->
        staging = state.ide_staging

        case Map.get(staging.files, path) do
          %{status: :staged, stage_id: ^stage_id} = entry ->
            conn_id = client.route["connection_id"]

            {awareness, entry} =
              if is_nil(cursor) do
                {Map.delete(entry.awareness, client.pid), entry}
              else
                info = %{
                  "connection_id" => conn_id,
                  "nickname" => client.identity["nickname"],
                  "tag_number" => client.identity["tag_number"],
                  "cursor" => sanitize_cursor(cursor)
                }

                {Map.put(entry.awareness, client.pid, info),
                 entry |> attach_editor(client) |> touch_entry(staging.idle_timeout_ms)}
              end

            entry = %{entry | awareness: awareness}
            staging = put_in(staging.files[path], entry)
            state = %{state | ide_staging: staging}

            broadcast_others(client.pid, state, %{
              "type" => "ide_stage_awareness",
              "path" => path,
              "stage_id" => stage_id,
              "connection_id" => conn_id,
              "author" => public_author(client.identity),
              "cursor" => if(is_nil(cursor), do: nil, else: sanitize_cursor(cursor)),
              "expires_at" => entry.last_activity_at + staging.idle_timeout_ms
            })

            {:reply, :ok, state}

          _ ->
            {:reply, :ok, state}
        end
    end
  end

  def handle(client, %{"type" => "ide_stage_touch"} = event, state) do
    path = event["path"]
    stage_id = event["stage_id"]

    if not can_read?(client.identity) or not valid_path?(path) do
      {:reply, {:error, "IDE_STAGE_REQUEST_INVALID"}, state}
    else
      staging = state.ide_staging

      case Map.get(staging.files, path) do
        %{status: :staged, stage_id: current_id} = entry
        when is_nil(stage_id) or stage_id == current_id ->
          entry =
            entry
            |> attach_editor(client)
            |> touch_entry(staging.idle_timeout_ms)

          staging = put_in(staging.files[path], entry)
          state = %{state | ide_staging: staging}
          broadcast_status(entry, staging.idle_timeout_ms, state)
          {:reply, :ok, state}

        _ ->
          {:reply, :ok, state}
      end
    end
  end

  def handle(client, %{"type" => "ide_stage_close"} = event, state) do
    path = event["path"]

    if not can_read?(client.identity) or not valid_path?(path) do
      {:reply, :ok, state}
    else
      staging = state.ide_staging

      case Map.get(staging.files, path) do
        %{status: :staged} = entry ->
          entry = %{
            entry
            | editors: MapSet.delete(entry.editors, client.pid),
              awareness: Map.delete(entry.awareness, client.pid)
          }

          staging = put_in(staging.files[path], entry)
          state = %{state | ide_staging: staging}

          broadcast_others(client.pid, state, %{
            "type" => "ide_stage_awareness",
            "path" => path,
            "stage_id" => entry.stage_id,
            "connection_id" => client.route["connection_id"],
            "author" => public_author(client.identity),
            "cursor" => nil
          })

          broadcast_status(entry, staging.idle_timeout_ms, state)
          {:reply, :ok, state}

        _ ->
          {:reply, :ok, state}
      end
    end
  end

  def handle(client, %{"type" => "ide_stage_save"} = event, state) do
    path = event["path"]
    stage_id = event["stage_id"]
    content = event["content"]
    unstage = event["unstage"] == true
    force = event["force"] == true

    cond do
      not can_write?(client.identity) ->
        {:reply, {:error, "ITEM_WRITE_DENIED"}, state}

      not valid_path?(path) ->
        {:reply, {:error, "PATH_INVALID"}, state}

      not is_nil(content) and (not is_binary(content) or byte_size(content) > @max_file_bytes or not String.valid?(content)) ->
        {:reply, {:error, "FILE_TOO_LARGE"}, state}

      true ->
        staging = state.ide_staging

        case Map.get(staging.files, path) do
          %{status: :staged, stage_id: current_id} = entry
          when is_nil(stage_id) or stage_id == current_id ->
            entry =
              if is_binary(content) do
                %{
                  entry
                  | current_content: content,
                    dirty: content != entry.base_content,
                    last_writer: client
                }
              else
                %{entry | last_writer: client}
              end
              |> touch_entry(staging.idle_timeout_ms)

            staging = put_in(staging.files[path], entry)
            state = %{state | ide_staging: staging}
            waiter = %{pid: client.pid, request_id: event["request_id"]}

            begin_save(path, entry, client, waiter, unstage, force, "manual", state)

          _ ->
            {:reply, {:error, "IDE_STAGE_NOT_FOUND"}, state}
        end
    end
  end

  def handle(client, %{"type" => "ide_stage_unstage"} = event, state) do
    path = event["path"]
    stage_id = event["stage_id"]
    save_first = event["save"] == true

    cond do
      not can_write?(client.identity) ->
        {:reply, {:error, "ITEM_WRITE_DENIED"}, state}

      not valid_path?(path) ->
        {:reply, {:error, "PATH_INVALID"}, state}

      true ->
        staging = state.ide_staging

        case Map.get(staging.files, path) do
          %{status: :staged, stage_id: current_id} = entry
          when is_nil(stage_id) or stage_id == current_id ->
            if save_first and entry.dirty do
              waiter = %{pid: client.pid, request_id: event["request_id"]}
              begin_save(path, entry, client, waiter, true, false, "manual_unstage", state)
            else
              state = evict_entry(path, entry, "manual", false, state)

              deliver(client.pid, %{
                "type" => "ide_stage_save_result",
                "request_id" => event["request_id"],
                "ok" => true,
                "path" => path,
                "saved" => false,
                "unstaged" => true
              })

              {:reply, :ok, state}
            end

          _ ->
            {:reply, {:error, "IDE_STAGE_NOT_FOUND"}, state}
        end
    end
  end

  def handle(client, %{"type" => "ide_stage_config"} = event, state) do
    idle_ms = event["idle_timeout_ms"]

    cond do
      not can_write?(client.identity) ->
        {:reply, {:error, "ITEM_WRITE_DENIED"}, state}

      not is_integer(idle_ms) or idle_ms < @min_idle_ms or idle_ms > @max_idle_ms ->
        {:reply, {:error, "IDE_STAGE_CONFIG_INVALID"}, state}

      true ->
        staging = %{state.ide_staging | idle_timeout_ms: idle_ms}

        files =
          Map.new(staging.files, fn
            {path, %{status: :staged} = entry} ->
              {path, reschedule_idle_timer(entry, idle_ms)}

            other ->
              other
          end)

        staging = %{staging | files: files}
        state = %{state | ide_staging: staging}

        deliver(client.pid, %{
          "type" => "ide_stage_config_result",
          "request_id" => event["request_id"],
          "ok" => true,
          "idle_timeout_ms" => idle_ms
        })

        broadcast_all(state, %{
          "type" => "ide_stage_config_changed",
          "idle_timeout_ms" => idle_ms,
          "files" => list_summaries(staging, state)
        })

        {:reply, :ok, state}
    end
  end

  def handle_task_result(ref, result, state) do
    case Map.pop(state.ide_staging.tasks, ref) do
      {nil, _} ->
        :not_ours

      {task_info, tasks} ->
        Process.demonitor(ref, [:flush])
        staging = %{state.ide_staging | tasks: tasks}
        state = %{state | ide_staging: staging}

        next_state =
          case task_info do
            {:load, path} -> finish_load(path, result, state)
            {:save, path} -> finish_save(path, result, state)
            {:force_refresh, path} -> finish_force_refresh(path, result, state)
          end

        {:ok, next_state}
    end
  end

  def handle_task_down(ref, state) do
    case Map.pop(state.ide_staging.tasks, ref) do
      {nil, _} ->
        :not_ours

      {task_info, tasks} ->
        staging = %{state.ide_staging | tasks: tasks}
        state = %{state | ide_staging: staging}

        next_state =
          case task_info do
            {:load, path} -> finish_load(path, {:error, "WORKSPACE_UNAVAILABLE"}, state)
            {:save, path} -> finish_save(path, {:error, "WORKSPACE_UNAVAILABLE"}, state)
            {:force_refresh, path} -> finish_force_refresh(path, {:error, "WORKSPACE_UNAVAILABLE"}, state)
          end

        {:ok, next_state}
    end
  end

  def handle_idle(path, token, state) do
    staging = state.ide_staging

    case Map.get(staging.files, path) do
      %{status: :staged, idle_token: ^token} = entry ->
        now = System.system_time(:millisecond)
        remaining = entry.last_activity_at + staging.idle_timeout_ms - now

        cond do
          remaining > 50 ->
            entry = reschedule_idle_timer(entry, remaining)
            %{state | ide_staging: put_in(staging.files[path], entry)}

          not is_nil(entry.save_in_flight) ->
            # Wait briefly for an in-flight save to finish before evicting.
            entry = reschedule_idle_timer(entry, 1_500)
            %{state | ide_staging: put_in(staging.files[path], entry)}

          entry.dirty ->
            case pick_writer_client(entry, state) do
              nil ->
                # No valid writer identity left; evict cleanly to avoid leaking memory forever.
                evict_entry(path, entry, "idle_expired_no_writer", false, state)

              writer ->
                {:reply, _, next_state} =
                  begin_save(path, entry, writer, nil, true, true, "idle_autosave", state)

                next_state
            end

          true ->
            evict_entry(path, entry, "idle_evict", false, state)
        end

      _ ->
        state
    end
  end

  def client_left(pid, state) do
    staging = state.ide_staging

    {files, changed_paths} =
      Enum.reduce(staging.files, {%{}, []}, fn
        {path, %{status: :loading} = entry}, {acc, changed} ->
          waiters = Enum.reject(entry.waiters, &(&1.pid == pid))
          {Map.put(acc, path, %{entry | waiters: waiters}), changed}

        {path, %{status: :staged} = entry}, {acc, changed} ->
          had = MapSet.member?(entry.editors, pid) or Map.has_key?(entry.awareness, pid)

          if had do
            updated = %{
              entry
              | editors: MapSet.delete(entry.editors, pid),
                awareness: Map.delete(entry.awareness, pid)
            }

            {Map.put(acc, path, updated), [{path, updated} | changed]}
          else
            {Map.put(acc, path, entry), changed}
          end
      end)

    staging = %{staging | files: files}
    state = %{state | ide_staging: staging}

    for {_path, entry} <- changed_paths do
      broadcast_status(entry, staging.idle_timeout_ms, state)
    end

    state
  end

  def handle_workspace_mutation(operation, path, target, state) when operation in ["delete", "rename"] do
    staging = state.ide_staging
    prefix = path <> "/"

    affected =
      for {staged_path, entry} <- staging.files,
          entry.status == :staged,
          staged_path == path or String.starts_with?(staged_path, prefix),
          do: {staged_path, entry}

    Enum.reduce(affected, state, fn {staged_path, entry}, acc ->
      if operation == "rename" and is_binary(target) and valid_path?(target) do
        suffix = String.slice(staged_path, String.length(path)..-1//1)
        next_path = target <> suffix
        cancel_timer(entry.idle_timer)
        moved = %{entry | path: next_path} |> reschedule_idle_timer(acc.ide_staging.idle_timeout_ms)

        next_files =
          acc.ide_staging.files
          |> Map.delete(staged_path)
          |> Map.put(next_path, moved)

        acc = %{acc | ide_staging: %{acc.ide_staging | files: next_files}}
        broadcast_all(acc, %{"type" => "ide_stage_evicted", "path" => staged_path, "reason" => "renamed", "target" => next_path, "saved" => false})
        broadcast_status(moved, acc.ide_staging.idle_timeout_ms, acc)
        acc
      else
        evict_entry(staged_path, entry, "deleted", false, acc)
      end
    end)
  end

  def handle_workspace_mutation(_, _, _, state), do: state

  # -- Internal load / save pipelines --

  defp start_load(client, path, request_id, state) do
    backend = Application.get_env(:agora_broker, :backend, AgoraBroker.Backend)
    vm_request_id = Policy.id()

    ws_event = %{
      "type" => "workspace_files",
      "request_id" => vm_request_id,
      "operation" => "read",
      "path" => path
    }

    input = %{
      "route" => Map.put(client.route, "request_id", vm_request_id),
      "identity" => Map.drop(client.identity, ["_group_index", "_read_mask"]),
      "ws_port" => client.ws_port,
      "event" => ws_event
    }

    try do
      task = Task.Supervisor.async_nolink(AgoraBroker.Tasks, fn -> backend.query(input) end)

      loading_entry = %{
        status: :loading,
        waiters: [%{pid: client.pid, request_id: request_id, client: client}],
        ref: task.ref,
        started_at: System.system_time(:millisecond)
      }

      staging = %{
        state.ide_staging
        | files: Map.put(state.ide_staging.files, path, loading_entry),
          tasks: Map.put(state.ide_staging.tasks, task.ref, {:load, path})
      }

      {:reply, :ok, %{state | ide_staging: staging}}
    rescue
      RuntimeError ->
        {:reply, {:error, "BROKER_BUSY"}, state}
    end
  end

  defp finish_load(path, result, state) do
    staging = state.ide_staging

    case Map.get(staging.files, path) do
      %{status: :loading, waiters: []} ->
        %{state | ide_staging: %{staging | files: Map.delete(staging.files, path)}}

      %{status: :loading, waiters: waiters} ->
        case extract_workspace_read(result) do
          {:ok, file_data} ->
            cond do
              is_nil(file_data.text) ->
                staging = %{staging | files: Map.delete(staging.files, path)}
                for w <- waiters, Map.has_key?(state.sessions, w.pid) do
                  deliver(w.pid, %{
                    "type" => "ide_stage_open_result",
                    "request_id" => w.request_id,
                    "ok" => false,
                    "path" => path,
                    "code" => "IDE_BINARY_UNSUPPORTED"
                  })
                end

                %{state | ide_staging: staging}

              true ->
                now = System.system_time(:millisecond)
                live_waiters = Enum.filter(waiters, &Map.has_key?(state.sessions, &1.pid))
                editors = MapSet.new(live_waiters, & &1.pid)

                writer =
                  Enum.find_value(live_waiters, fn w ->
                    c = state.sessions[w.pid]
                    if c && can_write?(c.identity), do: c
                  end)

                entry =
                  %{
                    status: :staged,
                    stage_id: Policy.id(),
                    path: path,
                    file_id: file_data.file_id,
                    etag: file_data.etag,
                    resource_id: file_data.resource_id,
                    mtime: file_data.mtime,
                    base_content: file_data.text,
                    current_content: file_data.text,
                    yjs_snapshot: nil,
                    yjs_updates: [],
                    yjs_bytes: 0,
                    dirty: false,
                    version: 1,
                    staged_at: now,
                    last_activity_at: now,
                    idle_token: nil,
                    idle_timer: nil,
                    editors: editors,
                    awareness: %{},
                    reader: hd(waiters).client,
                    last_writer: writer,
                    save_in_flight: nil
                  }
                  |> reschedule_idle_timer(staging.idle_timeout_ms)

                staging = %{staging | files: Map.put(staging.files, path, entry)}
                state = %{state | ide_staging: staging}

                live_waiters
                |> Enum.with_index()
                |> Enum.each(fn {w, idx} ->
                  deliver(
                    w.pid,
                    open_reply(entry, w.request_id, staging.idle_timeout_ms, idx == 0, state)
                  )
                end)

                broadcast_status(entry, staging.idle_timeout_ms, state)
                state
            end

          {:error, code} ->
            staging = %{staging | files: Map.delete(staging.files, path)}

            for w <- waiters, Map.has_key?(state.sessions, w.pid) do
              deliver(w.pid, %{
                "type" => "ide_stage_open_result",
                "request_id" => w.request_id,
                "ok" => false,
                "path" => path,
                "code" => code
              })
            end

            %{state | ide_staging: staging}
        end

      _ ->
        state
    end
  end

  defp begin_save(path, entry, writer_client, waiter, unstage_after, force, reason, state) do
    case entry.save_in_flight do
      %{waiters: waiters} = in_flight ->
        # Serialize concurrent save requests on the same staged file.
        next_waiters = if waiter, do: waiters ++ [waiter], else: waiters

        updated = %{
          entry
          | save_in_flight: %{
              in_flight
              | waiters: next_waiters,
                unstage_after: in_flight.unstage_after or unstage_after
            }
        }

        {:reply, :ok, %{state | ide_staging: put_in(state.ide_staging.files[path], updated)}}

      nil ->
        dispatch_vm_write(path, entry, writer_client, waiter, unstage_after, force, reason, state)
    end
  end

  defp dispatch_vm_write(path, entry, writer_client, waiter, unstage_after, force, reason, state) do
    backend = Application.get_env(:agora_broker, :backend, AgoraBroker.Backend)
    vm_request_id = Policy.id()
    saved_content = entry.current_content

    ws_event = %{
      "type" => "workspace_files",
      "request_id" => vm_request_id,
      "operation" => "write",
      "path" => path,
      "fileId" => entry.file_id,
      "etag" => entry.etag,
      "content" => Base.encode64(saved_content),
      "create" => true,
      "overwrite" => true
    }

    input = %{
      "route" => Map.put(writer_client.route, "request_id", vm_request_id),
      "identity" => Map.drop(writer_client.identity, ["_group_index", "_read_mask"]),
      "ws_port" => writer_client.ws_port,
      "event" => ws_event
    }

    try do
      task = Task.Supervisor.async_nolink(AgoraBroker.Tasks, fn -> backend.query(input) end)

      save_meta = %{
        ref: task.ref,
        waiters: if(waiter, do: [waiter], else: []),
        unstage_after: unstage_after,
        force: force,
        retried_conflict: false,
        reason: reason,
        writer: writer_client,
        saved_content: saved_content,
        target_version: entry.version
      }

      updated = %{entry | save_in_flight: save_meta}

      staging = %{
        state.ide_staging
        | files: Map.put(state.ide_staging.files, path, updated),
          tasks: Map.put(state.ide_staging.tasks, task.ref, {:save, path})
      }

      {:reply, :ok, %{state | ide_staging: staging}}
    rescue
      RuntimeError ->
        {:reply, {:error, "BROKER_BUSY"}, state}
    end
  end

  defp finish_save(path, result, state) do
    staging = state.ide_staging

    case Map.get(staging.files, path) do
      %{status: :staged, save_in_flight: save_meta} = entry when is_map(save_meta) ->
        case extract_workspace_write(result) do
          {:ok, write_res} ->
            still_dirty = entry.current_content != save_meta.saved_content

            updated =
              %{
                entry
                | file_id: write_res.file_id || entry.file_id,
                  etag: write_res.etag || entry.etag,
                  resource_id: write_res.resource_id || entry.resource_id,
                  base_content: save_meta.saved_content,
                  dirty: still_dirty,
                  save_in_flight: nil
              }
              |> touch_entry(staging.idle_timeout_ms)

            for w <- save_meta.waiters, Map.has_key?(state.sessions, w.pid) do
              deliver(w.pid, %{
                "type" => "ide_stage_save_result",
                "request_id" => w.request_id,
                "ok" => true,
                "path" => path,
                "stage_id" => updated.stage_id,
                "etag" => updated.etag,
                "file_id" => updated.file_id,
                "dirty" => updated.dirty,
                "saved" => true,
                "unstaged" => save_meta.unstage_after and not still_dirty
              })
            end

            broadcast_all(state, %{
              "type" => "workspace_files_changed",
              "path" => path,
              "operation" => "write",
              "created" => write_res.created == true,
              "request_id" => Policy.id()
            })

            broadcast_all(state, %{
              "type" => "ide_stage_saved",
              "path" => path,
              "stage_id" => updated.stage_id,
              "etag" => updated.etag,
              "file_id" => updated.file_id,
              "dirty" => updated.dirty,
              "reason" => save_meta.reason,
              "saved_at" => System.system_time(:millisecond)
            })

            if save_meta.unstage_after and not still_dirty do
              evict_entry(path, updated, save_meta.reason, true, state)
            else
              staging = put_in(staging.files[path], updated)
              state = %{state | ide_staging: staging}
              broadcast_status(updated, staging.idle_timeout_ms, state)
              state
            end

          {:error, code} when code in ["FILE_CONFLICT", "FILE_REPLACED"] and save_meta.force and not save_meta.retried_conflict ->
            # Refresh current VM fileId/etag once when force-saving or idle auto-saving.
            start_force_refresh(path, entry, save_meta, state)

          {:error, code} ->
            updated = %{entry | save_in_flight: nil}
            staging = put_in(staging.files[path], updated)
            state = %{state | ide_staging: staging}

            for w <- save_meta.waiters, Map.has_key?(state.sessions, w.pid) do
              deliver(w.pid, %{
                "type" => "ide_stage_save_result",
                "request_id" => w.request_id,
                "ok" => false,
                "path" => path,
                "code" => code
              })
            end

            if save_meta.reason == "idle_autosave" do
              # Keep entry staged and retry on next window instead of dropping unsaved work.
              updated = reschedule_idle_timer(updated, min(staging.idle_timeout_ms, 30_000))
              %{state | ide_staging: put_in(state.ide_staging.files[path], updated)}
            else
              state
            end
        end

      _ ->
        state
    end
  end

  defp start_force_refresh(path, entry, save_meta, state) do
    backend = Application.get_env(:agora_broker, :backend, AgoraBroker.Backend)
    vm_request_id = Policy.id()
    writer = save_meta.writer

    ws_event = %{
      "type" => "workspace_files",
      "request_id" => vm_request_id,
      "operation" => "read",
      "path" => path
    }

    input = %{
      "route" => Map.put(writer.route, "request_id", vm_request_id),
      "identity" => Map.drop(writer.identity, ["_group_index", "_read_mask"]),
      "ws_port" => writer.ws_port,
      "event" => ws_event
    }

    try do
      task = Task.Supervisor.async_nolink(AgoraBroker.Tasks, fn -> backend.query(input) end)
      next_meta = %{save_meta | ref: task.ref, retried_conflict: true}
      updated = %{entry | save_in_flight: next_meta}

      staging = %{
        state.ide_staging
        | files: Map.put(state.ide_staging.files, path, updated),
          tasks: Map.put(state.ide_staging.tasks, task.ref, {:force_refresh, path})
      }

      %{state | ide_staging: staging}
    rescue
      RuntimeError ->
        finish_save(path, {:error, "BROKER_BUSY"}, state)
    end
  end

  defp finish_force_refresh(path, result, state) do
    staging = state.ide_staging

    case Map.get(staging.files, path) do
      %{status: :staged, save_in_flight: save_meta} = entry when is_map(save_meta) ->
        case extract_workspace_read(result) do
          {:ok, file_data} ->
            refreshed = %{
              entry
              | file_id: file_data.file_id,
                etag: file_data.etag,
                resource_id: file_data.resource_id,
                save_in_flight: nil
            }

            {:reply, _, next_state} =
              dispatch_vm_write(
                path,
                refreshed,
                save_meta.writer,
                nil,
                save_meta.unstage_after,
                false,
                save_meta.reason,
                state
              )

            # Re-attach original waiters onto the retried save.
            case Map.get(next_state.ide_staging.files, path) do
              %{save_in_flight: retry_meta} = retry_entry when is_map(retry_meta) ->
                patched = %{retry_entry | save_in_flight: %{retry_meta | waiters: save_meta.waiters, retried_conflict: true}}
                %{next_state | ide_staging: put_in(next_state.ide_staging.files[path], patched)}

              _ ->
                next_state
            end

          {:error, code} ->
            finish_save(path, {:error, code}, state)
        end

      _ ->
        state
    end
  end

  defp evict_entry(path, entry, reason, saved, state) do
    cancel_timer(entry.idle_timer)
    staging = %{state.ide_staging | files: Map.delete(state.ide_staging.files, path)}
    state = %{state | ide_staging: staging}

    broadcast_all(state, %{
      "type" => "ide_stage_evicted",
      "path" => path,
      "stage_id" => entry.stage_id,
      "reason" => reason,
      "saved" => saved
    })

    state
  end

  # -- Helpers --

  defp extract_workspace_read({:ok, %{"response" => %{"type" => "workspace_files_result", "ok" => true, "result" => res}}})
       when is_map(res) do
    raw =
      case Base.decode64(res["content"] || "") do
        {:ok, bin} -> bin
        _ -> ""
      end

    text =
      if is_nil(res["document"]) and (String.contains?(raw, <<0>>) or not String.valid?(raw)) do
        nil
      else
        if String.valid?(raw) and not String.contains?(raw, <<0>>), do: raw, else: nil
      end

    {:ok,
     %{
       file_id: res["fileId"],
       etag: res["etag"],
       resource_id: res["resourceId"],
       mtime: res["mtime"],
       text: text
     }}
  end

  defp extract_workspace_read({:ok, %{"response" => %{"ok" => false, "code" => code}}}) when is_binary(code),
    do: {:error, code}

  defp extract_workspace_read({:error, code}) when is_binary(code), do: {:error, code}
  defp extract_workspace_read(_), do: {:error, "WORKSPACE_UNAVAILABLE"}

  defp extract_workspace_write({:ok, %{"response" => %{"type" => "workspace_files_result", "ok" => true, "result" => res}}})
       when is_map(res) do
    {:ok,
     %{
       file_id: res["fileId"],
       etag: res["etag"],
       resource_id: res["resourceId"],
       created: res["created"]
     }}
  end

  defp extract_workspace_write({:ok, %{"response" => %{"ok" => false, "code" => code}}}) when is_binary(code),
    do: {:error, code}

  defp extract_workspace_write({:error, code}) when is_binary(code), do: {:error, code}
  defp extract_workspace_write(_), do: {:error, "WORKSPACE_UNAVAILABLE"}

  defp pick_writer_client(entry, state) do
    active_writer =
      Enum.find_value(state.sessions, fn {_pid, client} ->
        if not client.rtc and can_write?(client.identity) and identity_unexpired?(client.identity),
          do: client
      end)

    cond do
      not is_nil(active_writer) ->
        active_writer

      not is_nil(entry.last_writer) and identity_unexpired?(entry.last_writer.identity) ->
        entry.last_writer

      true ->
        entry.last_writer
    end
  end

  defp identity_unexpired?(identity) do
    Map.get(identity, "expires_at", System.system_time(:second) + 1) > System.system_time(:second)
  end

  defp attach_editor(entry, client) do
    writer = if can_write?(client.identity), do: client, else: entry.last_writer
    %{entry | editors: MapSet.put(entry.editors, client.pid), last_writer: writer}
  end

  defp touch_entry(entry, idle_timeout_ms) do
    now = System.system_time(:millisecond)
    %{entry | last_activity_at: now} |> reschedule_idle_timer(idle_timeout_ms)
  end

  defp reschedule_idle_timer(entry, delay_ms) do
    cancel_timer(entry.idle_timer)
    token = make_ref()
    timer = Process.send_after(self(), {:ide_stage_idle, entry.path, token}, max(100, delay_ms))
    %{entry | idle_token: token, idle_timer: timer}
  end

  defp cancel_timer(nil), do: :ok
  defp cancel_timer(ref), do: Process.cancel_timer(ref)

  defp open_reply(entry, request_id, idle_timeout_ms, loaded_from_vm, state) do
    %{
      "type" => "ide_stage_open_result",
      "request_id" => request_id,
      "ok" => true,
      "path" => entry.path,
      "stage_id" => entry.stage_id,
      "file_id" => entry.file_id,
      "etag" => entry.etag,
      "base_content" => entry.base_content,
      "current_content" => entry.current_content,
      "yjs_snapshot" => entry.yjs_snapshot,
      "yjs_updates" => entry.yjs_updates,
      "dirty" => entry.dirty,
      "version" => entry.version,
      "staged_at" => entry.staged_at,
      "last_activity_at" => entry.last_activity_at,
      "idle_timeout_ms" => idle_timeout_ms,
      "expires_at" => entry.last_activity_at + idle_timeout_ms,
      "editors" => editor_list(entry, state),
      "awareness" => Map.values(entry.awareness),
      "loaded_from_vm" => loaded_from_vm
    }
  end

  defp summary(entry, idle_timeout_ms, state) do
    %{
      "path" => entry.path,
      "stage_id" => entry.stage_id,
      "dirty" => entry.dirty,
      "version" => entry.version,
      "staged_at" => entry.staged_at,
      "last_activity_at" => entry.last_activity_at,
      "idle_timeout_ms" => idle_timeout_ms,
      "expires_at" => entry.last_activity_at + idle_timeout_ms,
      "editors" => editor_list(entry, state),
      "saving" => not is_nil(entry.save_in_flight)
    }
  end

  defp list_summaries(staging, state) do
    staging.files
    |> Map.values()
    |> Enum.filter(&(&1.status == :staged))
    |> Enum.sort_by(& &1.path)
    |> Enum.map(&summary(&1, staging.idle_timeout_ms, state))
  end

  defp editor_list(entry, state) do
    entry.editors
    |> MapSet.to_list()
    |> Enum.map(&state.sessions[&1])
    |> Enum.reject(&is_nil/1)
    |> Enum.map(fn client ->
      %{
        "connection_id" => client.route["connection_id"],
        "nickname" => client.identity["nickname"],
        "tag_number" => client.identity["tag_number"]
      }
    end)
  end

  defp public_author(identity) do
    %{
      "nickname" => identity["nickname"],
      "tag_number" => identity["tag_number"]
    }
  end

  defp valid_cursor?(cursor) when is_map(cursor) do
    Enum.all?(~w(startLine startCol endLine endCol), fn key ->
      val = cursor[key]
      is_integer(val) and val >= 1 and val <= 1_000_000
    end)
  end

  defp valid_cursor?(_), do: false

  defp sanitize_cursor(cursor) do
    Map.take(cursor, ["startLine", "startCol", "endLine", "endCol"])
  end

  defp broadcast_status(entry, idle_timeout_ms, state) do
    broadcast_all(state, Map.put(summary(entry, idle_timeout_ms, state), "type", "ide_stage_status"))
  end

  defp broadcast_all(state, payload) do
    for {pid, client} <- state.sessions, not client.rtc do
      deliver(pid, payload)
    end
  end

  defp broadcast_others(sender_pid, state, payload) do
    for {pid, client} <- state.sessions, not client.rtc and pid != sender_pid do
      deliver(pid, payload)
    end
  end

  defp deliver(pid, payload) do
    case Process.info(pid, :message_queue_len) do
      {:message_queue_len, count} when count < 64 -> send(pid, {:deliver, payload})
      {:message_queue_len, _} -> send(pid, {:close, :slow_consumer})
      _ -> :ok
    end
  end
end
