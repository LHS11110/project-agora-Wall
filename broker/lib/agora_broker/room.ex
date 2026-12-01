defmodule AgoraBroker.Room do
  @default_voice_channel "general"
  use GenServer, restart: :temporary
  alias AgoraBroker.Policy
  @max_queue 128
  @max_bytes 16 * 1024 * 1024
  @retryable_save_errors ~w(BROKER_BUSY BROKER_BACKEND_UNAVAILABLE BROKER_QUEUE_FULL RATE_LIMITED QUERY_OUTCOME_UNKNOWN QUERY_UNAVAILABLE STORAGE_UNAVAILABLE CANVAS_WRITE_CONFLICT)
  def start_link(key),
    do:
      GenServer.start_link(__MODULE__, key,
        name: {:via, Registry, {AgoraBroker.RoomRegistry, key}}
      )

  def ensure({port, canvas}), do: ensure({port, "canvas", canvas})

  def ensure({_port, scope, _canvas} = key) when scope in ["canvas", "workspace"] do
    case Registry.lookup(AgoraBroker.RoomRegistry, key) do
      [{pid, _}] ->
        {:ok, pid}

      [] ->
        case DynamicSupervisor.start_child(AgoraBroker.RoomSupervisor, {__MODULE__, key}) do
          {:error, {:already_started, pid}} -> {:ok, pid}
          result -> result
        end
    end
  end

  def join(room, pid, state), do: GenServer.call(room, {:join, pid, state})
  def leave(room, pid), do: GenServer.cast(room, {:leave, pid})

  # Extends a live session with a freshly issued token instead of forcing a reconnect.
  def reauth(room, pid, principal, expiry) do
    GenServer.call(room, {:reauth, pid, principal, expiry})
  catch
    :exit, _ -> {:error, "AUTH_REFRESH_REJECTED"}
  end

  def submit(room, pid, event) do
    GenServer.call(room, {:event, pid, event}, 10_000)
  catch
    :exit, {:timeout, _} -> {:error, "QUERY_OUTCOME_UNKNOWN"}
    :exit, {:noproc, _} -> {:error, "BROKER_BACKEND_UNAVAILABLE"}
    :exit, _ -> {:error, "QUERY_OUTCOME_UNKNOWN"}
  end

  def control(id, command, scope \\ nil) do
    target_scope = scope || command["scope"]

    for {{_port, room_scope, canvas}, pid, _} <-
          Registry.select(AgoraBroker.RoomRegistry, [
            {{:"$1", :"$2", :"$3"}, [], [{{:"$1", :"$2", :"$3"}}]}
          ]),
        (is_nil(id) or canvas == id) and (is_nil(target_scope) or room_scope == target_scope),
        do: GenServer.cast(pid, {:control, command})

    :ok
  end

  def broadcast_workspace(id, payload, scope \\ nil) when is_map(payload) do
    target_scope = scope || payload["scope"]

    for {{_port, room_scope, canvas}, pid, _} <-
          Registry.select(AgoraBroker.RoomRegistry, [
            {{:"$1", :"$2", :"$3"}, [], [{{:"$1", :"$2", :"$3"}}]}
          ]),
        (is_nil(id) or canvas == id) and (is_nil(target_scope) or room_scope == target_scope),
        do: GenServer.cast(pid, {:workspace_broadcast, payload})

    :ok
  end

  def init(key) do
    Process.send_after(self(), :watermark, 1000)
    Process.send_after(self(), :lease, 30_000)

    {:ok,
     %{
       key: key,
       sessions: %{},
       refs: %{},
       peers: %{},
       revision: 0,
       settings_revision: nil,
       refresh_pending: 0,
       queue: :queue.new(),
       queued_bytes: 0,
       active: nil,
       runtime_tasks: %{},
       voice_checks: %{}
     }}
  end

  def handle_call({:join, pid, client}, from, state) do
    {port, scope, canvas} = state.key
    client_scope = client.route["scope"] || "canvas"
    identity_scope = client.identity["scope"] || "canvas"

    if client.ws_port == port and client.route["canvas_id"] == canvas and
         client.identity["canvas_id"] == canvas and
         client_scope == scope and identity_scope == scope do
      join_client(pid, client, from, state)
    else
      {:reply, {:error, "CANVAS_ROUTE_MISMATCH"}, state}
    end
  end

  def handle_call({:reauth, pid, principal, expiry}, _, state) do
    identity = state.sessions[pid] && state.sessions[pid].identity

    # The token must name the same member, login session and ACL revision this socket holds;
    # anything else (settings changed, different member) falls back to a full reconnect.
    if identity != nil and
         Enum.all?(~w(canvas_id nickname tag_number settings_revision session_id), &(principal[&1] == identity[&1])) and
         principal["scope"] == (identity["scope"] || "canvas") and
         expiry > Map.get(identity, "expires_at", 0) do
      {:reply, :ok, put_in(state.sessions[pid].identity["expires_at"], expiry)}
    else
      {:reply, {:error, "AUTH_REFRESH_REJECTED"}, state}
    end
  end

  def handle_call({:event, pid, event}, _, state) do
    case state.sessions[pid] do
      nil -> {:reply, {:error, "SESSION_NOT_FOUND"}, state}
      client -> handle_event(client, event, state)
    end
  end

  defp join_client(pid, client, _, state) do
    ref = Process.monitor(pid)
    hash = Policy.id()

    client =
      Map.merge(client, %{
        pid: pid,
        proof: hash,
        peer_id: nil,
        watch_id: Policy.id(),
        bound: nil,
        voice_active: false,
        voice_muted: false,
        screen_sharing: false,
        voice_channel: @default_voice_channel,
        voice_check: 0
      })

    state = %{
      state
      | sessions: Map.put(state.sessions, pid, client),
        refs: Map.put(state.refs, ref, pid)
    }

    if client.response["participant_joined"] == true do
      for {other_pid, other} <- state.sessions, other_pid != pid and not other.rtc,
        do: deliver(other_pid, %{"type" => "canvas_participants_changed"})
    end

    response =
      if client.rtc,
        do: %{"type" => "rtc_ready"},
        else:
          client.response
          |> Map.put("rtc_canvas_connection_id", client.route["connection_id"])
          |> Map.put("rtc_canvas_connection_hash", hash)

    state =
      if not client.rtc and not is_nil(state.settings_revision) and
           client.identity["settings_revision"] != state.settings_revision,
         do: enqueue_access_refresh(state, [client], true),
         else: state

    if not client.rtc and Map.has_key?(client, :sync_client_id) do
      # Register first, then serialize the snapshot with mutations. No join gap.
      event = %{
        "type" => "canvas_sync",
        "client_id" => client.sync_client_id,
        "request_id" => Policy.id()
      }

      if :queue.len(state.queue) >= @max_queue do
        send(pid, {:close, :slow_consumer})
        {:reply, :ok, state}
      else
        entry = %{client: client, event: event, bytes: 0, initial: response}
        {:reply, :ok, dispatch(%{state | queue: :queue.in(entry, state.queue)})}
      end
    else
      deliver(pid, response)
      {:reply, :ok, state}
    end
  end

  defp handle_event(client, %{"type" => "ping"}, state) do
    deliver(client.pid, %{"type" => "pong"})
    {:reply, :ok, state}
  end

  defp handle_event(_client, %{"type" => "pong"}, state), do: {:reply, :ok, state}

  defp handle_event(%{rtc: true, bound: bound} = client, %{"type" => "rtc_media_config"}, state) when not is_nil(bound) do
    deliver(client.pid, %{"type" => "rtc_media_config", "media_relay" => AgoraBroker.MediaRelay.config(client.identity)})
    {:reply, :ok, state}
  end

  defp handle_event(%{rtc: true} = client, %{"type" => "rtc_join"} = event, state) do
    bound =
      Enum.find_value(state.sessions, fn {pid, candidate} ->
        if not candidate.rtc and candidate.route["connection_id"] == event["canvas_connection_id"] and
             candidate.proof == event["canvas_connection_hash"] and
             candidate.identity["user_id"] == client.identity["user_id"],
           do: pid
      end)

    cond do
      is_nil(bound) or event["canvas_protocol"] != 2 ->
        {:reply, {:error, "RTC_CANVAS_CONNECTION_INVALID"}, state}

      event["canvas_transport"] != "broker-v1" ->
        {:reply, {:error, "RTC_CANVAS_TRANSPORT_REQUIRED"}, state}

      client.peer_id != nil ->
        {:reply, {:error, "RTC_ALREADY_JOINED"}, state}

      true ->
        id = Policy.id()

        acl =
          Map.take(state.sessions[bound].identity, [
            "groups",
            "member_groups",
            "write_groups",
            "execute_groups",
            "is_admin",
            "group_bits",
            "group_masks",
            "settings_revision"
          ])

        identity =
          client.identity
          |> Map.drop(["_group_index", "_read_mask"])
          |> Map.merge(acl)
          |> Policy.compile()

        client = %{client | peer_id: id, bound: bound, identity: identity}

        state =
          %{
            state
            | sessions: Map.put(state.sessions, client.pid, client),
              peers: Map.put(state.peers, id, client.pid)
          }

        list_peers(client, state, true)
        public = voice_public(client, id)

        for {_id, pid} <- state.peers,
            pid != client.pid,
            do: deliver(pid, %{"type" => "rtc_peer_joined", "peer" => public})

        {:reply, :ok, state}
    end
  end

  defp handle_event(%{rtc: true, peer_id: id} = client, %{"type" => "rtc_list"}, state)
       when is_binary(id) do
    list_peers(client, state)
    {:reply, :ok, state}
  end

  defp handle_event(%{rtc: true} = client, %{"type" => "rtc_disconnect"}, state) do
    state = detach(client.pid, state)
    deliver(client.pid, %{"type" => "rtc_disconnected"})
    {:reply, :ok, state}
  end

  defp handle_event(
         %{rtc: true, peer_id: id} = client,
         %{"type" => "voice_state", "active" => active, "muted" => muted} = event,
         state
       )
       when is_binary(id) and is_boolean(active) and is_boolean(muted) do
    # Clients without channel support stay in the default call channel.
    channel = voice_channel(Map.get(event, "channel"))
    # Every new request supersedes a permission check still in flight.
    client = Map.update(client, :voice_check, 1, &(&1 + 1))
    state = %{state | sessions: Map.put(state.sessions, client.pid, client)}

    already_admitted =
      Map.get(client, :voice_active, false) and Map.get(client, :voice_channel) == channel

    if active and channel != @default_voice_channel and not already_admitted do
      {:reply, :ok, start_voice_check(client, event, channel, :join, state)}
    else
      {:reply, :ok, apply_voice_state(client, event, channel, state)}
    end
  end

  # Call media runs through the broker SFU. Only members admitted to a call
  # channel reach that channel's media room; the SFU checks the session id.
  defp handle_event(%{rtc: true, peer_id: id} = client, %{"type" => "sfu_signal"} = event, state)
       when is_binary(id) do
    if Map.get(client, :voice_active, false) and event["action"] in ["answer", "candidate", "restart"] and
         is_binary(event["session"]) do
      AgoraBroker.Sfu.signal(state.key, client.voice_channel, id, client.pid, event)
      {:reply, :ok, state}
    else
      {:reply, {:error, "RTC_SIGNAL_INVALID"}, state}
    end
  end

  # The bound collaboration socket relays canvas data; sfu_signal is reserved
  # for call negotiation. Sender identity and room membership come from auth.
  defp handle_event(
         %{rtc: true, peer_id: id} = client,
         %{"type" => "canvas_relay", "payload" => payload} = event,
         state
       )
       when is_binary(id) and is_map(payload) do
    targets = Map.get(event, "peer_ids", Map.keys(state.peers) -- [id])
    ephemeral = payload["type"] in ["cursor", "laser", "editor_presence"]

    cond do
      state.refresh_pending > 0 ->
        {:reply, :ok, state}

      not Map.has_key?(state.sessions, client.bound) or state.peers[id] != client.pid ->
        {:reply, {:error, "CANVAS_RELAY_UNBOUND"}, state}

      not is_list(targets) or length(targets) > 512 or
          not Enum.all?(targets, &(is_binary(&1) and &1 != id)) ->
        {:reply, {:error, "CANVAS_RELAY_TARGET_INVALID"}, state}

      not ephemeral ->
        {:reply, {:error, "CANVAS_RELAY_TYPE_INVALID"}, state}

      not Enum.all?(targets, &Map.has_key?(state.peers, &1)) ->
        {:reply, {:error, "CANVAS_RELAY_TARGET_INVALID"}, state}

      ephemeral and byte_size(Jason.encode!(payload)) > 65_536 ->
        {:reply, {:error, "CANVAS_RELAY_TOO_LARGE"}, state}

      not relay_records_visible?(payload, targets, state) ->
        {:reply, {:error, "ITEM_ACCESS_DENIED"}, state}

      true ->
        frame = %{
          "type" => "canvas_relay",
          "peer" => Policy.public(client.identity, id),
          "payload" => payload
        }

        for target <- Enum.uniq(targets), do: deliver(state.peers[target], frame)
        {:reply, :ok, state}
    end
  end

  defp handle_event(%{rtc: false} = client, %{"type" => "canvas_watch"} = event, state), do: AgoraBroker.CanvasWatch.handle(client, event, state)

  defp handle_event(%{rtc: true}, _, state), do: {:reply, {:error, "RTC_SIGNAL_INVALID"}, state}

  defp handle_event(client, event, state) do
    type = event["type"]
    client = if type in ["canvas_sync", "canvas_ops"] and event["delta_commits"] == true,
      do: %{client | identity: Map.put(client.identity, "delta_commits", true)}, else: client
    state = if Map.has_key?(state.sessions, client.pid), do: put_in(state.sessions[client.pid], client), else: state

    cond do
      AgoraBroker.CanvasWatch.blocked?(client, event) ->
        {:reply, {:error, "WATCH_READ_ONLY"}, state}

      type not in [
        "canvas_ops",
        "canvas_sync",
        "workspace_ops",
        "workspace_sync",
        "workspace_files",
        "runtime_execute",
        "chat",
        "chat_history",
        "mentions_get",
        "mention_read",
        "canvas_settings_get",
        "canvas_settings_update"
      ] ->
        {:reply, {:error, "QUERY_TYPE_INVALID"}, state}

      true ->
        event =
          Map.drop(event, [
            "user_id",
            "userId",
            "sender_id",
            "senderId",
            "sender_user_id",
            "canvas_id",
            "capability",
            "identity",
            "principal",
            "token",
            "route"
          ])

        event = Map.put(event, "request_id", valid_id(event["request_id"]))
        size = byte_size(Jason.encode!(event))

        cond do
          type == "workspace_files" and not workspace_files_allowed?(client.identity, event, size) ->
            {:reply, {:error, "WORKSPACE_ACCESS_DENIED"}, state}

          type == "runtime_execute" and not runtime_request_valid?(event) ->
            {:reply, {:error, "RUNTIME_REQUEST_INVALID"}, state}

          type == "runtime_execute" and not runtime_allowed?(client.identity, event) ->
            {:reply, {:error, "RUNTIME_EXECUTION_DENIED"}, state}

          type == "runtime_execute" and size > 800_000 ->
            {:reply, {:error, "RUNTIME_REQUEST_TOO_LARGE"}, state}

          type == "runtime_execute" and runtime_busy?(event, state) ->
            code = if event["action"] == "agent", do: (if event["operation"] in ["status", "sessions", "session_get", "session_delete"], do: "AGENT_STATUS_BUSY", else: "AGENT_REQUEST_BUSY"), else: "RUNTIME_BUSY"
            {:reply, {:error, code}, state}

          type == "runtime_execute" ->
            {:reply, :ok, start_runtime_request(client, event, state)}

          true ->
            queue_event(client, event, size, state)
        end
    end
  end

  defp queue_event(client, event, size, state) do
    pending = pending_save(state, client, event)

    cond do
      pending == :same ->
        {:reply, :ok, state}

      pending == :mismatch ->
        {:reply, {:error, "CLIENT_REQUEST_MISMATCH"}, state}

      :queue.len(state.queue) >= @max_queue or state.queued_bytes + size > @max_bytes ->
        {:reply, {:error, "BROKER_BUSY"}, state}

      true ->
        entry = %{client: client, event: event, bytes: size}

        state =
          %{
            state
            | queue: :queue.in(entry, state.queue),
              queued_bytes: state.queued_bytes + size
          }
          |> dispatch()

        {:reply, :ok, state}
    end
  end

  defp runtime_category(%{"action" => "agent", "operation" => operation}) when operation in ["status", "sessions", "session_get", "session_delete"], do: "agent_status"
  defp runtime_category(%{"action" => action}) when action in ["agent", "service"], do: action
  defp runtime_category(_), do: "vm"

  defp runtime_busy?(event,state) do
    kind = runtime_category(event)
    limit = cond do
      kind in ["service", "agent_status"] -> 4
      kind == "agent" -> 2
      true -> 1
    end
    Enum.count(state.runtime_tasks, fn {_,entry} -> runtime_category(entry.event) == kind end) >= limit
  end

  defp workspace_files_allowed?(identity, event, size) do
    read = event["operation"] in ["stat", "list", "read"]
    allowed = event["operation"] in ["stat", "list", "read", "write", "mkdir", "rename", "delete"]
    allowed and size <= 700_000 and
      (identity["is_admin"] == true or
        ((identity["groups"] || []) != [] and (read or (identity["write_groups"] || []) != [])))
  end

  defp runtime_allowed?(identity, %{"action" => "agent"}) do
    identity["is_admin"] == true or (identity["groups"] || []) != []
  end

  defp runtime_allowed?(identity, event) do
    if event["action"]=="service" do
      request=event["service"]||%{}
      read=request["operation"]=="resource" or (request["operation"] in [nil,"api"] and (request["method"] in [nil,"GET"] or String.starts_with?(request["path"]||"", "/github") or request["path"] in ["/access","/link-preview"]))
      manager=String.starts_with?(request["path"]||"", "/bots") or request["path"] in ["/github/bind","/github/permissions","/people"] or (request["path"]=="" and request["method"]=="DELETE") or (request["path"]=="/image" and not read)
      identity["is_admin"]==true or (not manager and (if request["path"]=="/runtime/terminal/ticket",do: Policy.can_execute?(identity),else: (if read,do: (identity["groups"]||[])!=[],else: (identity["write_groups"]||[])!=[])))
    else
    if event["action"] == "manage" and get_in(event, ["management", "action"]) == "settings_get" do
      identity["is_admin"] == true or (identity["groups"] || []) != []
    else
      manage = event["action"] == "manage" or (event["action"] == "notebook" and event["operation"] == "prepare")
      Policy.can_execute?(identity) and (not manage or identity["is_admin"] == true or (identity["write_groups"] || []) != [])
    end
  end
  end

  defp agent_options_valid?(options) when is_map(options) do
    Enum.all?(options, fn
      {"provider", value} -> value == "local"
      {"model", value} -> value in ["", "qwen2.5:1.5b", "gemma4:12b"]
      {"reasoning_effort", value} -> value in ["low", "high", "max"]
      {"max_tokens", value} -> is_integer(value) and value in 512..32768
      {"max_steps", value} -> is_integer(value) and value in 1..12
      {"temperature", value} -> is_number(value) and value >= 0 and value <= 2
      {"top_p", value} -> is_number(value) and value >= 0.05 and value <= 1
      {"engine", value} -> value == "api"
      {"locale", value} -> value in ["ko", "en", "zh", "ja", "fr"]
      _ -> false
    end)
  end
  defp agent_options_valid?(_), do: false

  # Images ride along with a run as base64 JPEG/PNG/WebP; the 800 KB request cap bounds the total.
  defp agent_images_valid?(%{"images" => nil}), do: true
  defp agent_images_valid?(%{"images" => images} = event) when is_list(images) do
    event["operation"] in [nil, "run"] and length(images) <= 4 and
      Enum.all?(images, fn
        %{"name" => name, "media_type" => type, "data" => data} = image when map_size(image) == 3 ->
          is_binary(name) and byte_size(name) in 1..480 and
            type in ["image/jpeg", "image/png", "image/webp"] and
            is_binary(data) and byte_size(data) in 1..600_000

        _ ->
          false
      end)
  end
  defp agent_images_valid?(%{"images" => _}), do: false
  defp agent_images_valid?(_), do: true

  defp runtime_request_valid?(%{"action" => "agent"} = event) do
    not Map.has_key?(event, "api_key") and
    (event["operation"] not in [nil, "run"] or event["consent_version"] == "agent-local-v3") and
    agent_options_valid?(Map.get(event, "options", %{})) and
    event["operation"] in [nil, "run", "status", "sessions", "session_get", "session_delete"] and
      (is_nil(event["session_id"]) or (is_binary(event["session_id"]) and byte_size(event["session_id"]) in 1..128)) and
      (is_nil(event["turn_id"]) or (is_binary(event["turn_id"]) and byte_size(event["turn_id"]) in 1..128)) and
      event["include_history"] in [nil,true,false] and
      (is_nil(event["offset"]) or (is_integer(event["offset"]) and event["offset"] in 0..10000000)) and
      (is_nil(event["before"]) or (is_integer(event["before"]) and event["before"] >= 0)) and
      (is_nil(event["limit"]) or (is_integer(event["limit"]) and event["limit"] in 1..100)) and
      (event["operation"] in ["status", "sessions", "session_get", "session_delete"] or (is_binary(event["message"]) and byte_size(event["message"]) in 1..24_000)) and
      is_list(event["selected_ids"] || []) and length(event["selected_ids"] || []) <= 10 and
      Enum.all?(event["selected_ids"] || [], fn id -> is_binary(id) and byte_size(id) in 1..128 end) and
      agent_images_valid?(event) and
      is_list(event["history"] || []) and length(event["history"] || []) <= 12 and
      Enum.all?(event["history"] || [], fn h -> is_map(h) and h["role"] in ["user", "assistant"] and is_binary(h["content"]) and byte_size(h["content"]) <= 24_000 end) and
      is_nil(event["allow_delete"]) and
      (is_nil(event["confirmed_edit_id"]) or
        (event["operation"] in [nil, "run"] and is_binary(event["confirmed_edit_id"]) and
          is_nil(event["confirmed_delete_id"]) and event["selected_ids"] == [event["confirmed_edit_id"]])) and
      (is_nil(event["confirmed_delete_id"]) or
        (event["operation"] in [nil, "run"] and is_binary(event["confirmed_delete_id"]) and
          event["selected_ids"] == [event["confirmed_delete_id"]]))
  end

  defp runtime_request_valid?(event) do
    action = event["action"]
    code = event["code"]
    object_id = event["object_id"]
    if action=="service" do
      is_map(event["service"]) and is_binary(event["service"]["path"]) and byte_size(event["service"]["path"])<=2048 and event["service"]["operation"] in [nil,"api","resource","upload_begin","upload_chunk","upload_finish","upload_cancel"]
    else
    if action == "manage" do
      is_map(event["management"]) and event["management"]["action"] in ["settings_get", "settings_set", "resources_set", "disk_set", "java_dependencies", "reset"]
    else
      is_binary(action) and action in ["execute", "build", "notebook"] and
        is_binary(code) and byte_size(code) <= 65_536 and
        is_binary(object_id) and byte_size(object_id) in 1..128 and
        (action == "notebook" or event["language"] in ["python", "javascript", "c", "cpp", "bash", "java"]) and
        (action != "notebook" or
          (event["operation"] in [nil, "execute", "prepare", "reset"] and
           is_binary(event["notebook_id"]) and byte_size(event["notebook_id"]) in 1..128 and
           (event["operation"] in ["prepare", "reset"] or (is_binary(event["cell_id"]) and byte_size(event["cell_id"]) in 1..128)))) and
        (is_nil(event["stdin"]) or (is_binary(event["stdin"]) and byte_size(event["stdin"]) <= 65_536))
    end
  end
  end

  defp start_runtime_request(client, event, state) do
    backend = Application.get_env(:agora_broker, :backend, AgoraBroker.Backend)
    route = route(client, event)
    input = %{
      "route" => route,
      "identity" => Map.drop(client.identity, ["_group_index", "_read_mask"]),
      "ws_port" => client.ws_port,
      "runtime_sink" => self(),
      "event" => event
    }

    task =
      try do
        {:ok, Task.Supervisor.async_nolink(AgoraBroker.Tasks, fn -> backend.query(input) end)}
      rescue
        RuntimeError -> {:error, "BROKER_BUSY"}
      end

    case task do
      {:ok, task} ->
        task_info = %{client: client, event: Map.delete(event, "api_key"), route: route, pid: task.pid}
        put_in(state.runtime_tasks[task.ref], task_info)

      {:error, code} ->
        deliver(client.pid, request_error(event, code))
        state
    end
  end

  defp runtime_response(entry, {:ok, %{"route" => route, "response" => response}}) when is_map(response) do
    cond do
      route != entry.route -> runtime_error(entry.event, "QUERY_ROUTE_INVALID")
      response["type"] == "runtime_result" -> Map.put_new(response, "request_id", entry.event["request_id"])
      true -> runtime_error(entry.event, response["code"] || "QUERY_UNAVAILABLE")
    end
  end

  defp runtime_response(entry, {:error, code}) when is_binary(code),
    do: runtime_error(entry.event, code)

  defp runtime_response(entry, _), do: runtime_error(entry.event, "QUERY_OUTCOME_UNKNOWN")

  defp runtime_error(event, code),
    do: %{
      "type" => "runtime_result",
      "ok" => false,
      "code" => code,
      "request_id" => event["request_id"]
    }

  def handle_cast({:leave, pid}, state), do: {:noreply, remove(pid, state)}

  def handle_cast({:control, command}, state) do
    for {pid, client} <- state.sessions, revoked?(client.identity, command) do
      deliver(pid, %{
        "type" => "server_reconnect",
        "reason" => "access_revoked",
        "retry_after_ms" => 100
      })

      send(pid, {:close, :revoked})
    end

    {:noreply, state}
  end

  def handle_cast({:workspace_broadcast, payload}, state) when is_map(payload) do
    frame = Map.put_new(payload, "type", "workspace_commit")

    for {pid, client} <- state.sessions,
        not client.rtc do
      deliver(pid, frame)
    end

    {:noreply, state}
  end

  def handle_info({ref, result}, %{voice_checks: checks} = state) when is_map_key(checks, ref) do
    Process.demonitor(ref, [:flush])
    {check, checks} = Map.pop!(checks, ref)
    state = %{state | voice_checks: checks}

    state =
      case result do
        {:ok, %{"response" => %{"type" => "voice_channel_access", "ok" => true, "channel" => channel}}}
        when channel == check.channel ->
          voice_check_passed(check, state)

        _ ->
          voice_check_failed(check, state)
      end

    {:noreply, state}
  end

  def handle_info({:DOWN, ref, :process, _pid, _reason}, %{voice_checks: checks} = state)
      when is_map_key(checks, ref) do
    {check, checks} = Map.pop!(checks, ref)
    {:noreply, voice_check_failed(check, %{state | voice_checks: checks})}
  end

  def handle_info({:voice_revoke, broadcasts}, state),
    do: {:noreply, revoke_voice_channels(state, broadcasts)}

  def handle_info(:voice_recheck, state), do: {:noreply, recheck_voice_channels(state)}

  def handle_info(
        {ref, result},
        %{active: %{ref: ref, entry: %{access_refresh: true} = entry}} = state
      ) do
    Process.demonitor(ref, [:flush])
    route = route(entry.client, entry.event)
    state = %{state | active: nil}

    state =
      case result do
        {:ok,
         %{"route" => ^route, "identity" => identity, "response" => %{"settings" => settings}}}
        when is_map(identity) and is_map(settings) ->
          state = update_access(state, entry.client, identity, settings, entry.refresh_items)
          send(self(), :voice_recheck)
          %{state | refresh_pending: max(0, state.refresh_pending - 1)}

        {:ok, %{"response" => response}} ->
          refresh_failed(entry, response["code"] || "QUERY_UNAVAILABLE", state)

        {:error, code} when is_binary(code) ->
          refresh_failed(entry, code, state)

        _ ->
          refresh_failed(entry, "QUERY_OUTCOME_UNKNOWN", state)
      end

    if state.refresh_pending == 0 do
      for {_pid, client} <- state.sessions,
          client.rtc and not is_nil(client.peer_id),
          do: list_peers(client, state)
    end

    {:noreply, dispatch(state)}
  end

  def handle_info({ref, result}, %{active: %{ref: ref, entry: entry}} = state) do
    Process.demonitor(ref, [:flush])
    state = %{state | active: nil}
    route = route(entry.client, entry.event)

    state =
      case result do
        {:ok, %{"route" => ^route, "response" => response} = result} ->
          if retry_save?(entry, response["code"]) and response["ok"] != true do
            defer_save(entry, response["code"], state)
          else
            response =
              if Map.has_key?(entry, :initial) and response["type"] == "canvas_snapshot",
                do:
                  entry.initial
                  |> Map.merge(
                    Map.take(entry.client.identity, [
                      "groups",
                      "member_groups",
                      "write_groups",
                      "execute_groups",
                      "is_admin",
                      "group_bits",
                      "group_masks"
                    ])
                  )
                  |> Map.merge(Map.put(response, "type", "init_items")),
                else: response

            if Map.has_key?(entry, :initial) and response["type"] != "init_items",
              do: send(entry.client.pid, {:close, :snapshot_failed})

            state_revision =
              max(state.revision, response["server_revision"] || response["revision"] || 0)

            if Map.has_key?(state.sessions, entry.client.pid),
              do: deliver(entry.client.pid, response)

            for broadcast <- result["broadcasts"] || [],
                {pid, client} <- state.sessions,
                not client.rtc and
                  Policy.receives?(client.identity, broadcast) do
              deliver(pid, filtered_event(broadcast, client.identity))
              if broadcast["close"], do: send(pid, {:close, :settings_changed})
            end

            send(self(), {:voice_revoke, result["broadcasts"] || []})

            if entry.event["type"] == "canvas_ops" and Map.get(entry, :attempts, 0) > 0 and
                 response["ok"] != true,
               do: force_sync(state)

            state = %{state | revision: state_revision}

            if result["refresh_sessions"] == true do
              state = %{state | settings_revision: response["settings"]["settings_revision"]}

              if result["refresh_items"] == true or result["refresh_access"] == true do
                clients = for {_pid, client} <- state.sessions, not client.rtc, do: client
                enqueue_access_refresh(state, clients, result["refresh_items"] == true)
              else
                update_settings_in_place(state, response["settings"])
              end
            else
              state
            end
          end

        {:error, code} when is_binary(code) ->
          failed_query(entry, code, state)

        _ ->
          failed_query(entry, "QUERY_OUTCOME_UNKNOWN", state)
      end

    {:noreply, dispatch(state)}
  end

  def handle_info({ref, result}, %{runtime_tasks: runtime_tasks} = state)
      when is_map_key(runtime_tasks, ref) do
    Process.demonitor(ref, [:flush])
    {entry, runtime_tasks} = Map.pop!(runtime_tasks, ref)
    response = runtime_response(entry, result)
    if Map.has_key?(state.sessions, entry.client.pid), do: deliver(entry.client.pid, response)
    {:noreply, %{state | runtime_tasks: runtime_tasks}}
  end

  def handle_info(
        {:DOWN, ref, :process, _pid, _reason},
        %{active: %{ref: ref, entry: entry}} = state
      ) do
    {:noreply, dispatch(failed_query(entry, "QUERY_OUTCOME_UNKNOWN", %{state | active: nil}))}
  end

  def handle_info({:retry_save, token}, %{active: %{retry: token, entry: entry}} = state) do
    state = %{state | active: nil}

    if save_identity_valid?(entry) do
      {:noreply, start_entry(entry, state)}
    else
      state =
        if Map.get(entry, :access_refresh, false) do
          refresh_failed(entry, "QUERY_UNAUTHORIZED", state)
        else
          force_sync(state)
          deliver(entry.client.pid, request_error(entry.event, "QUERY_UNAUTHORIZED"))
          state
        end

      {:noreply, dispatch(state)}
    end
  end

  def handle_info({:retry_save, _}, state), do: {:noreply, state}

  def handle_info({:runtime_output, route, %{"type" => "runtime_output", "output" => output}}, state)
      when is_binary(output) do
    entry = Enum.find_value(state.runtime_tasks, fn {_ref, task} -> if task.route == route, do: task end)

    if entry && entry.event["action"] == "agent" do
      case Jason.decode(output) do
        {:ok, %{"agent_event" => "commits", "broadcasts" => broadcasts}} when is_list(broadcasts) ->
          for broadcast <- broadcasts,
              {pid, client} <- state.sessions,
              not client.rtc and Policy.receives?(client.identity, broadcast) do
            deliver(pid, filtered_event(broadcast, client.identity))
          end
          send(self(), {:voice_revoke, broadcasts})
          revision = Enum.reduce(broadcasts, state.revision, fn b, r -> max(r, get_in(b, ["event", "revision"]) || 0) end)
          {:noreply, %{state | revision: revision}}
        {:ok, %{"agent_event" => "progress", "text" => text}} when is_binary(text) ->
          if Map.has_key?(state.sessions, entry.client.pid), do: deliver(entry.client.pid, %{"type" => "runtime_output", "request_id" => entry.event["request_id"], "output" => text})
          {:noreply, state}
        _ -> {:noreply, state}
      end
    else
      if entry && Map.has_key?(state.sessions, entry.client.pid) do
        deliver(entry.client.pid, %{"type" => "runtime_output", "request_id" => entry.event["request_id"], "output" => output})
      end
      {:noreply, state}
    end
  end

  def handle_info({:DOWN, ref, :process, _pid, _reason}, %{runtime_tasks: runtime_tasks} = state)
      when is_map_key(runtime_tasks, ref) do
    {entry, runtime_tasks} = Map.pop!(runtime_tasks, ref)
    if Map.has_key?(state.sessions, entry.client.pid),
      do: deliver(entry.client.pid, runtime_error(entry.event, "QUERY_OUTCOME_UNKNOWN"))
    {:noreply, %{state | runtime_tasks: runtime_tasks}}
  end

  def handle_info({:DOWN, ref, :process, _pid, _reason}, state) do
    case Map.pop(state.refs, ref) do
      {nil, _} -> {:noreply, state}
      {pid, refs} -> {:noreply, remove(pid, %{state | refs: refs})}
    end
  end

  def handle_info(:watermark, state) do
    Process.send_after(self(), :watermark, 1000)

    for {pid, client} <- state.sessions,
        not client.rtc,
        do: deliver(pid, %{"type" => "canvas_watermark", "revision" => state.revision})

    {:noreply, state}
  end

  def handle_info(:lease, state) do
    Process.send_after(self(), :lease, 30_000)

    case Enum.find(state.sessions, fn {_pid, client} -> not client.rtc end) do
      nil ->
        if map_size(state.sessions) == 0 and is_nil(state.active),
          do: {:stop, :normal, state},
          else: {:noreply, state}

      {_pid, client} ->
        entry = %{
          client: client,
          event: %{"type" => "broker_lease", "request_id" => Policy.id()},
          bytes: 0
        }

        if :queue.len(state.queue) < @max_queue,
          do: {:noreply, dispatch(%{state | queue: :queue.in(entry, state.queue)})},
          else: {:noreply, state}
    end
  end

  defp update_settings_in_place(state, settings) do
    sessions =
      Map.new(state.sessions, fn {pid, client} ->
        identity = Map.put(client.identity, "settings_revision", settings["settings_revision"])

        if not client.rtc do
          personal = Map.put(settings, "can_manage", identity["is_admin"] == true)
          deliver(pid, %{"type" => "canvas_settings_changed", "settings" => personal})
        end

        {pid, %{client | identity: identity}}
      end)

    %{state | sessions: sessions}
  end

  defp enqueue_access_refresh(state, clients, refresh_items) do
    entries =
      for client <- clients,
          do: %{
            client: client,
            event: %{"type" => "canvas_access_refresh", "request_id" => Policy.id()},
            bytes: 0,
            access_refresh: true,
            refresh_items: refresh_items
          }

    %{
      state
      | queue: :queue.join(:queue.from_list(entries), state.queue),
        refresh_pending: state.refresh_pending + length(entries)
    }
  end

  defp update_access(state, source, identity, settings, refresh_items) do
    fields =
      Map.take(identity, [
        "groups",
        "member_groups",
        "write_groups",
        "execute_groups",
        "is_admin",
        "group_bits",
        "group_masks",
        "settings_revision"
      ])

    # Both transports retain their connection IDs and expiry, while sharing the new ACL.
    sessions =
      Map.new(state.sessions, fn {pid, client} ->
        if client.identity["user_id"] == source.identity["user_id"] do
          clean = Map.drop(client.identity, ["_group_index", "_read_mask"])
          {pid, %{client | identity: Policy.compile(Map.merge(clean, fields))}}
        else
          {pid, client}
        end
      end)

    state = %{state | sessions: sessions}

    if Map.has_key?(sessions, source.pid) do
      deliver(
        source.pid,
        Map.merge(fields, %{
          "type" => "canvas_access_changed",
          "settings" => settings,
          "refresh_items" => refresh_items
        })
      )

      if refresh_items,
        do:
          deliver(source.pid, %{
            "type" => "canvas_watermark",
            "revision" => state.revision,
            "force_sync" => true
          })
    end

    state
  end

  defp refresh_failed(entry, code, state) do
    transient =
      code in ["SETTINGS_STORAGE_ERROR", "CANVAS_NOT_READY"] and save_identity_valid?(entry)

    if transient or retry_save?(entry, code) do
      defer_save(entry, code, state)
    else
      clients =
        for {pid, client} <- state.sessions,
            client.identity["user_id"] == entry.client.identity["user_id"],
            do: pid

      state =
        Enum.reduce(clients, state, fn pid, current ->
          deliver(pid, %{"type" => "canvas_access_revoked", "code" => code})
          send(pid, {:close, :revoked})
          remove(pid, current)
        end)

      %{state | refresh_pending: max(0, state.refresh_pending - 1)}
    end
  end

  defp relay_records_visible?(%{"records" => records}, targets, state) when is_map(records) do
    Enum.all?(targets, fn target ->
      identity = state.sessions[state.peers[target]].identity

      Enum.all?(records, fn {_id, record} ->
        is_map(record) and
          Policy.visible?(
            identity,
            get_in(record, ["item", "permission"]) || record["permission"]
          )
      end)
    end)
  end

  defp relay_records_visible?(%{"records" => _}, _, _), do: false
  defp relay_records_visible?(_, _, _), do: true

  defp dispatch(%{active: active} = state) when not is_nil(active), do: state

  defp dispatch(state) do
    case :queue.out(state.queue) do
      {:empty, _} ->
        state

      {{:value, entry}, rest} ->
        state = %{state | queue: rest, queued_bytes: state.queued_bytes - entry.bytes}

        cond do
          not Map.has_key?(state.sessions, entry.client.pid) and
              Map.get(entry, :access_refresh, false) ->
            dispatch(%{state | refresh_pending: max(0, state.refresh_pending - 1)})

          not Map.has_key?(state.sessions, entry.client.pid) and
              entry.event["type"] != "canvas_ops" ->
            dispatch(state)

          true ->
            start_entry(entry, state)
        end
    end
  end

  defp start_entry(entry, state) do
    # Queued requests must use the current ACL, never the enqueue-time identity.
    entry = %{entry | client: Map.get(state.sessions, entry.client.pid, entry.client)}
    backend = Application.get_env(:agora_broker, :backend, AgoraBroker.Backend)

    task =
      try do
        {:ok,
         Task.Supervisor.async_nolink(AgoraBroker.Tasks, fn ->
           backend.query(%{
             "route" => route(entry.client, entry.event),
             "identity" => Map.drop(entry.client.identity, ["_group_index", "_read_mask"]),
             "ws_port" => entry.client.ws_port,
             "event" => entry.event
           })
         end)}
      rescue
        RuntimeError -> {:error, "BROKER_BUSY"}
      end

    case task do
      {:ok, task} -> %{state | active: %{ref: task.ref, entry: entry}}
      {:error, code} -> dispatch(failed_query(entry, code, state))
    end
  end

  defp save_identity_valid?(entry),
    do:
      Map.get(entry.client.identity, "expires_at", System.system_time(:second) + 1) >
        System.system_time(:second)

  defp retry_save?(entry, code),
    do:
      (entry.event["type"] == "canvas_ops" or Map.get(entry, :access_refresh, false)) and
        code in @retryable_save_errors and
        save_identity_valid?(entry)

  defp defer_save(entry, code, state) do
    deliver(entry.client.pid, request_error(entry.event, code))
    token = make_ref()
    Process.send_after(self(), {:retry_save, token}, 1000)

    %{
      state
      | active: %{ref: nil, entry: Map.update(entry, :attempts, 1, &(&1 + 1)), retry: token}
    }
  end

  defp failed_query(%{access_refresh: true} = entry, code, state),
    do: refresh_failed(entry, code, state)

  defp failed_query(entry, code, state) do
    if retry_save?(entry, code) do
      defer_save(entry, code, state)
    else
      deliver(entry.client.pid, request_error(entry.event, code))

      if entry.event["type"] == "canvas_ops" and Map.get(entry, :attempts, 0) > 0,
        do: force_sync(state)

      state
    end
  end

  defp force_sync(state) do
    for {pid, client} <- state.sessions,
        not client.rtc,
        do:
          deliver(pid, %{
            "type" => "canvas_watermark",
            "revision" => state.revision,
            "force_sync" => true
          })
  end

  defp pending_save(
         state,
         client,
         %{"type" => "canvas_ops", "client_id" => id, "request_count" => count} = event
       )
       when is_binary(id) and is_integer(count) do
    entries = if(state.active, do: [state.active.entry], else: []) ++ :queue.to_list(state.queue)

    match =
      Enum.find(entries, fn entry ->
        entry.event["type"] == "canvas_ops" and
          entry.client.identity["user_id"] == client.identity["user_id"] and
          entry.event["client_id"] == id and entry.event["request_count"] == count
      end)

    cond do
      is_nil(match) -> nil
      match.event == event -> :same
      true -> :mismatch
    end
  end

  defp pending_save(_, _, _), do: nil

  def format_status(status),
    do: Map.update(status, :state, %{}, &Map.drop(&1, [:sessions, :queue, :active, :runtime_tasks]))

  defp request_error(event, code),
    do: %{
      "type" => "error",
      "ok" => false,
      "code" => code,
      "request_id" => event["request_id"]
    }

  defp remove(pid, state) do
    state = detach(pid, state)

    for {other, client} <- state.sessions,
        client.bound == pid,
        do: send(other, {:close, :canvas_socket_closed})

    AgoraBroker.CanvasWatch.reconcile(%{state | sessions: Map.delete(state.sessions, pid)})
  end

  defp detach(pid, state) do
    case state.sessions[pid] do
      %{peer_id: id} = client when is_binary(id) ->
        was_voice = Map.get(client, :voice_active, false)
        was_channel = Map.get(client, :voice_channel, @default_voice_channel)

        state = %{
          state
          | peers: Map.delete(state.peers, id),
            sessions:
              Map.put(state.sessions, pid, %{
                client
                | peer_id: nil,
                  watch_id: Policy.id(),
                  bound: nil,
                  voice_active: false,
                  voice_muted: false,
                  screen_sharing: false,
                  voice_channel: @default_voice_channel,
                  voice_check: Map.get(client, :voice_check, 0) + 1
              })
        }

        for {_id, other} <- state.peers,
            do: deliver(other, %{"type" => "rtc_peer_left", "peer_id" => id})

        if was_voice do
          AgoraBroker.Sfu.leave(state.key, was_channel, id)
          broadcast_voice_notice(state, pid, id, "voice_leave", was_channel)
        end

        state

      _ ->
        state
    end
  end

  defp voice_notices(false, _prev_sharing, true, true),
    do: ["voice_join", "screen_share_start"]

  defp voice_notices(false, _prev_sharing, true, false),
    do: ["voice_join"]

  defp voice_notices(true, _prev_sharing, false, _next_sharing),
    do: ["voice_leave"]

  defp voice_notices(true, false, true, true),
    do: ["screen_share_start"]

  defp voice_notices(true, true, true, false),
    do: ["screen_share_stop"]

  defp voice_notices(_, _, _, _),
    do: []

  defp broadcast_voice_notice(state, sender_pid, peer_id, notice, channel) do
    payload = %{"type" => "voice_notice", "event" => notice, "peer_id" => peer_id, "channel" => channel}

    for {_other_id, pid} <- state.peers,
        pid != sender_pid,
        match?(%{voice_active: true}, state.sessions[pid]),
        Map.get(state.sessions[pid], :voice_channel, @default_voice_channel) == channel,
        do: deliver(pid, payload)
  end

  # Call channel ids are canvas item ids chosen by clients; anything else falls
  # back to the default channel rather than splitting peers on garbage input.
  defp voice_channel(value) when is_binary(value) do
    if Regex.match?(~r/\A[A-Za-z0-9_-]{1,96}\z/, value), do: value, else: @default_voice_channel
  end

  defp voice_channel(_), do: @default_voice_channel

  defp apply_voice_state(client, event, channel, state) do
    id = client.peer_id
    active = event["active"]
    sharing = Map.get(event, "screen_sharing", false)
    prev_active = Map.get(client, :voice_active, false)
    prev_sharing = Map.get(client, :screen_sharing, false)
    prev_channel = Map.get(client, :voice_channel, @default_voice_channel)
    next_sharing = active and sharing == true

    client = %{
      client
      | voice_active: active,
        voice_muted: active and event["muted"],
        screen_sharing: next_sharing,
        voice_channel: channel
    }

    state = %{state | sessions: Map.put(state.sessions, client.pid, client)}

    if prev_active and (not active or prev_channel != channel),
      do: AgoraBroker.Sfu.leave(state.key, prev_channel, id)

    # Idempotent: a repeated active state also restores a missing media session.
    if active, do: AgoraBroker.Sfu.join(state.key, channel, id, client.pid)

    for {_id, pid} <- state.peers,
        do:
          deliver(pid, %{
            "type" => "voice_state",
            "peer_id" => id,
            "active" => active,
            "muted" => client.voice_muted,
            "screen_sharing" => client.screen_sharing,
            "channel" => channel
          })

    if prev_active and active and prev_channel != channel do
      # Moving between call channels: the old channel hears a leave, the new one a join.
      broadcast_voice_notice(state, client.pid, id, "voice_leave", prev_channel)
      broadcast_voice_notice(state, client.pid, id, "voice_join", channel)
      if next_sharing, do: broadcast_voice_notice(state, client.pid, id, "screen_share_start", channel)
    else
      notice_channel = if active, do: channel, else: prev_channel

      for notice <- voice_notices(prev_active, prev_sharing, active, next_sharing),
          do: broadcast_voice_notice(state, client.pid, id, notice, notice_channel)
    end

    state
  end

  # Call channels are canvas items; the canvas server confirms that the item is
  # a voice channel this identity can read before the peer is admitted.
  defp start_voice_check(client, event, channel, mode, state) do
    backend = Application.get_env(:agora_broker, :backend, AgoraBroker.Backend)
    check = %{"type" => "voice_channel_access", "channel" => channel, "request_id" => Policy.id()}

    input = %{
      "route" => route(client, check),
      "identity" => Map.drop(client.identity, ["_group_index", "_read_mask"]),
      "ws_port" => client.ws_port,
      "event" => check
    }

    try do
      task = Task.Supervisor.async_nolink(AgoraBroker.Tasks, fn -> backend.query(input) end)

      put_in(state.voice_checks[task.ref], %{
        pid: client.pid,
        event: event,
        channel: channel,
        mode: mode,
        sequence: client.voice_check
      })
    rescue
      RuntimeError -> voice_check_failed(%{pid: client.pid, event: event, channel: channel, mode: mode, sequence: client.voice_check}, state)
    end
  end

  defp voice_check_passed(check, state) do
    case state.sessions[check.pid] do
      %{peer_id: id, voice_check: sequence} = client when is_binary(id) and sequence == check.sequence ->
        if check.mode == :join, do: apply_voice_state(client, check.event, check.channel, state), else: state

      _ ->
        state
    end
  end

  defp voice_check_failed(%{mode: :recheck} = check, state) do
    case state.sessions[check.pid] do
      %{peer_id: id} = client when is_binary(id) ->
        if Map.get(client, :voice_active, false) and Map.get(client, :voice_channel) == check.channel,
          do: revoke_voice(client, state),
          else: state

      _ ->
        state
    end
  end

  defp voice_check_failed(check, state) do
    case state.sessions[check.pid] do
      %{peer_id: id, voice_check: sequence} = client when is_binary(id) and sequence == check.sequence ->
        if check.mode == :join do
          deliver(client.pid, %{"type" => "error", "code" => "VOICE_CHANNEL_DENIED", "channel" => check.channel})
          state
        else
          revoke_voice(client, state)
        end

      _ ->
        state
    end
  end

  # Ends a peer's call in a channel it may no longer use; the client moves to
  # the default channel on "voice_channel_revoked".
  defp revoke_voice(client, state) do
    channel = Map.get(client, :voice_channel, @default_voice_channel)

    state =
      apply_voice_state(
        Map.update(client, :voice_check, 1, &(&1 + 1)),
        %{"active" => false, "muted" => false},
        @default_voice_channel,
        state
      )

    deliver(client.pid, %{"type" => "voice_channel_revoked", "channel" => channel})
    state
  end

  defp voice_channel_item?(item),
    do: is_map(item) and item["kind"] == "channel" and item["channelType"] == "voice"

  # A committed delete or permission change of a call channel removes peers who
  # can no longer read it.
  defp revoke_voice_channels(state, broadcasts) do
    in_use =
      for {_pid, client} <- state.sessions,
          client.rtc and is_binary(client.peer_id) and Map.get(client, :voice_active, false),
          channel = Map.get(client, :voice_channel, @default_voice_channel),
          channel != @default_voice_channel,
          into: MapSet.new(),
          do: channel

    if MapSet.size(in_use) == 0 do
      state
    else
      Enum.reduce(broadcasts, state, fn
        %{"event" => %{"type" => "canvas_commit", "items" => items}} = broadcast, acc when is_map(items) ->
          permissions = broadcast["permissions"] || %{}

          Enum.reduce(items, acc, fn {item_id, item}, acc ->
            if MapSet.member?(in_use, item_id) do
              Enum.reduce(acc.sessions, acc, fn {_pid, client}, acc ->
                if client.rtc and is_binary(client.peer_id) and Map.get(client, :voice_active, false) and
                     Map.get(client, :voice_channel) == item_id and
                     (not voice_channel_item?(item) or not Policy.visible?(client.identity, permissions[item_id])),
                   do: revoke_voice(client, acc),
                   else: acc
              end)
            else
              acc
            end
          end)

        _, acc ->
          acc
      end)
    end
  end

  # Group membership changes can remove access to a channel the peer is in.
  defp recheck_voice_channels(state) do
    Enum.reduce(state.sessions, state, fn {_pid, client}, acc ->
      channel = Map.get(client, :voice_channel, @default_voice_channel)

      if client.rtc and is_binary(client.peer_id) and Map.get(client, :voice_active, false) and
           channel != @default_voice_channel do
        start_voice_check(client, %{}, channel, :recheck, acc)
      else
        acc
      end
    end)
  end

  # Spring names a user, a login session, or a user minus the session that made the change.
  defp revoked?(identity, command) do
    (is_nil(command["user_id"]) or command["user_id"] == identity["user_id"]) and
      (is_nil(command["session_id"]) or command["session_id"] == identity["session_id"]) and
      (is_nil(command["keep_session_id"]) or command["keep_session_id"] != identity["session_id"])
  end

  defp voice_public(client, id) do
    Policy.public(client.identity, id)
    |> Map.put("voice_active", Map.get(client, :voice_active, false))
    |> Map.put("voice_muted", Map.get(client, :voice_muted, false))
    |> Map.put("screen_sharing", Map.get(client, :screen_sharing, false))
    |> Map.put("voice_channel", Map.get(client, :voice_channel, @default_voice_channel))
  end

  defp list_peers(client, state, include_relay \\ false) do
    peers =
      for {id, pid} <- state.peers,
          pid != client.pid,
          do: voice_public(state.sessions[pid], id)

    response = %{
      "type" => "rtc_peers",
      "self_peer_id" => client.peer_id,
      "peers" => peers,
      "canvas_protocol" => 2
    }
    response = if include_relay, do: Map.put(response, "media_relay", AgoraBroker.MediaRelay.config(client.identity)), else: response
    deliver(client.pid, response)
  end

  defp filtered_event(%{"event" => %{"type" => "canvas_commit"} = event} = broadcast, identity) do
    permissions = broadcast["permissions"] || %{}
    previous = broadcast["previous_permissions"] || %{}

    if Map.has_key?(event, "translations") do
      translations =
        for move <- event["translations"],
            ids = Enum.filter(move["ids"], &Policy.visible?(identity, permissions[&1])),
            ids != [],
            do: Map.put(move, "ids", ids)

      event |> Map.delete("deltas") |> Map.put("translations", translations)
    else
      items =
        Enum.reduce(event["items"] || %{}, %{}, fn {id, item}, result ->
          cond do
            not is_nil(item) and Policy.visible?(identity, permissions[id]) ->
              Map.put(result, id, item)

            Policy.visible?(identity, previous[id]) ->
              Map.put(result, id, nil)

            true ->
              result
          end
        end)

      deltas = event["deltas"] || %{}
      if identity["delta_commits"] == true do
        {full, patches} = Enum.reduce(items, {%{}, %{}}, fn {id, item}, {full, patches} ->
          if not is_nil(item) and Map.has_key?(deltas, id) and Policy.visible?(identity, previous[id]) do
            {full, Map.put(patches, id, deltas[id])}
          else
            {Map.put(full, id, item), patches}
          end
        end)
        event |> Map.delete("deltas") |> Map.put("items", full) |> Map.put("patches", patches)
      else
        event |> Map.delete("deltas") |> Map.put("items", items)
      end
    end
  end

  defp filtered_event(broadcast, _identity), do: broadcast["event"]

  defp route(client, event), do: Map.put(client.route, "request_id", event["request_id"])
  defp valid_id(id) when is_binary(id) and byte_size(id) in 1..128, do: id
  defp valid_id(_), do: Policy.id()

  defp deliver(pid, payload) do
    case Process.info(pid, :message_queue_len) do
      {:message_queue_len, count} when count < 64 -> send(pid, {:deliver, payload})
      {:message_queue_len, _} -> send(pid, {:close, :slow_consumer})
      _ -> :ok
    end
  end
end
