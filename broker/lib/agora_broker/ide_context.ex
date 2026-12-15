defmodule AgoraBroker.IdeContext do
  @moduledoc "Transient canvas context, IDE leases and explicit, recipient-bound sharing within one canvas room."
  alias AgoraBroker.{IdeStaging, Policy}
  @image_ms 60_000
  @max_image 600_000

  def handle(client, event, state) do
    creator = client.identity["service_creator"]
    service = is_integer(creator) and creator != 0
    querying = event["type"] in ["ide_context_get", "canvas_context_get"]
    canvas = String.starts_with?(event["type"], "canvas_")
    key = if canvas, do: :canvas_views, else: :ide_views

    if service == querying and IdeStaging.can_read?(client.identity) and
         (not querying or Map.get(state, :refresh_pending, 0) == 0) do
      apply_event(client, event, state, key)
    else
      {:reply, {:error, "WORKSPACE_ACCESS_DENIED"}, state}
    end
  end

  defp apply_event(client, %{"type" => type} = event, state, key)
       when type in ["ide_context_get", "canvas_context_get"] do
    now = System.monotonic_time(:millisecond)
    viewer = client.identity

    results =
      for {pid, context} <- state[key],
          source = state.sessions[pid],
          viewer["service_creator"] == source.identity["user_id"],
          context[:recipient] == to_string(viewer["user_id"]),
          viewer["is_admin"] == true or shared_group?(source.identity, viewer) or
            source.identity["is_admin"] == true,
          key == :ide_views or now - context.seen <= 10_000,
          event["userId"] in [nil, to_string(source.identity["user_id"])] do
        data =
          if key == :canvas_views do
            canvas_data(context, viewer)
          else
            %{
              "userId" => to_string(source.identity["user_id"]),
              "nickname" => source.identity["nickname"],
              "files" => context.files,
              "active" => context.active,
              "selection" => context.selection,
              "excerpt" => context.excerpt,
              "updatedAt" => context.updated
            }
          end

        if (event["image"] == true and context[:image]) && context.until > now do
          Map.merge(data, %{"image" => context.image, "capturedAt" => context.captured})
        else
          data
        end
      end

    send(
      client.pid,
      {:deliver,
       %{
         "type" =>
           if(key == :canvas_views, do: "canvas_context_result", else: "ide_context_result"),
         "request_id" => event["request_id"],
         "ok" => true,
         "views" => results
       }}
    )

    {:reply, :ok, state}
  end

  defp apply_event(client, %{"type" => type}, state, key)
       when type in ["canvas_context_close", "ide_context_close"] do
    {:reply, :ok, drop(state, client.pid, key)}
  end

  defp apply_event(client, %{"type" => type, "image" => image}, state, key)
       when type in ["canvas_context_image", "ide_context_image"] and is_binary(image) and
              byte_size(image) <= @max_image do
    pid = client.pid

    with %{recipient: target} = current when is_binary(target) <- state[key][pid],
         {:ok, <<255, 216, 255, _::binary>>} <- Base.decode64(image) do
      until = System.monotonic_time(:millisecond) + @image_ms
      Process.send_after(self(), {:expire_ide_image, pid, until, key}, @image_ms)

      next =
        Map.merge(current, %{
          image: image,
          until: until,
          captured: System.system_time(:millisecond)
        })

      {:reply, :ok, put_in(state[key][pid], next)}
    else
      _ -> {:reply, {:error, "IDE_SHARE_INVALID"}, state}
    end
  end

  defp apply_event(
         client,
         %{"type" => "canvas_context_set", "recipient" => recipient, "view" => view},
         state,
         :canvas_views
       )
       when is_binary(recipient) and is_map(view) do
    objects = view["objects"]

    if Regex.match?(~r/^[1-9][0-9]{0,9}$/, recipient) and is_map(objects) and
         map_size(objects) <= 4096 and :erlang.external_size(view) <= 512_000 do
      old = state.canvas_views[client.pid] || %{}
      base = if old[:recipient] == recipient, do: old, else: %{}

      next =
        Map.merge(base, %{
          recipient: recipient,
          view: view,
          seen: System.monotonic_time(:millisecond),
          updated: System.system_time(:millisecond),
          user: to_string(client.identity["user_id"])
        })

      {:reply, :ok, put_in(state.canvas_views[client.pid], next)}
    else
      {:reply, {:error, "CANVAS_SHARE_INVALID"}, state}
    end
  end

  defp apply_event(client, %{"type" => "ide_context_set"} = event, state, key) do
    files = event["files"] || []
    recipient = event["recipient"]
    selection = event["selection"]
    excerpt = event["excerpt"]
    active = event["active"]
    pid = client.pid

    if is_list(files) and length(files) <= 64 and Enum.all?(files, &IdeStaging.valid_path?/1) and
         (is_nil(active) or active in files) and valid_selection?(selection) and
         (is_nil(excerpt) or (is_binary(excerpt) and byte_size(excerpt) <= 8000)) and
         (is_nil(recipient) or
            (is_binary(recipient) and Regex.match?(~r/^[1-9][0-9]{0,9}$/, recipient))) do
      previous = state[key][pid]

      base =
        if previous && previous[:recipient] == recipient && previous[:active] == active,
          do: previous,
          else: %{}

      view =
        if recipient,
          do:
            Map.merge(base, %{
              recipient: recipient,
              files: files,
              active: active,
              selection: selection,
              excerpt: excerpt,
              updated: System.system_time(:millisecond)
            }),
          else: %{}

      state = put_in(state[key][pid], view)
      if is_nil(previous) and map_size(state.ide_views) == 1, do: renew(state)
      {:reply, :ok, state}
    else
      {:reply, {:error, "IDE_SHARE_INVALID"}, state}
    end
  end

  defp apply_event(_, _, state, _), do: {:reply, {:error, "IDE_SHARE_INVALID"}, state}

  defp canvas_data(context, viewer) do
    view = context.view

    visible =
      for {id, permission} <- view["objects"],
          Policy.visible?(viewer, permission),
          into: MapSet.new(),
          do: id

    ids =
      case view["selectedIds"] do
        ids when is_list(ids) -> Enum.filter(ids, &MapSet.member?(visible, &1))
        _ -> []
      end

    selection = view["selection"]
    pointer = view["pointer"]

    %{
      "userId" => context.user,
      "updatedAt" => context.updated,
      "viewport" => view["viewport"],
      "selectedIds" => ids,
      "dragging" => view["dragging"] == true,
      "selection" =>
        if(is_map(selection) and MapSet.member?(visible, selection["itemId"]), do: selection),
      "pointer" =>
        if(is_map(pointer),
          do:
            if(MapSet.member?(visible, pointer["itemId"]),
              do: pointer,
              else: Map.delete(pointer, "itemId")
            )
        )
    }
  end

  defp valid_selection?(nil), do: true

  defp valid_selection?(s) when is_map(s) and map_size(s) == 4 do
    Enum.all?(~w(startLine startCol endLine endCol), fn k ->
      is_integer(s[k]) and s[k] in 1..1_000_000
    end)
  end

  defp valid_selection?(_), do: false

  defp shared_group?(a, b) do
    groups = fn i ->
      MapSet.intersection(
        MapSet.new(i["groups"] || []),
        MapSet.new(i["member_groups"] || i["groups"] || [])
      )
    end

    not MapSet.disjoint?(groups.(a), groups.(b))
  end

  def drop(state, pid, key \\ :ide_views), do: Map.update!(state, key, &Map.delete(&1, pid))

  def expire(state, pid, until, key \\ :ide_views) do
    case state[key][pid] do
      %{until: ^until} = view ->
        put_in(state[key][pid], Map.drop(view, [:image, :until, :captured]))

      _ ->
        state
    end
  end

  def renew(state) do
    viewer =
      Enum.find_value(state.ide_views, fn {pid, _} ->
        case state.sessions[pid] do
          nil -> nil
          c -> if IdeStaging.can_read?(c.identity), do: c
        end
      end)

    staged = IdeStaging.has_staged?(state.ide_staging)

    client =
      viewer ||
        Enum.find_value(state.ide_staging.files, fn {_, file} ->
          file[:last_writer] || file[:reader]
        end)

    if client && (viewer || staged) do
      id = Policy.id()

      input = %{
        "route" => Map.put(client.route, "request_id", id),
        "ws_port" => client.ws_port,
        "identity" => Map.drop(client.identity, ["_group_index", "_read_mask"]),
        "event" => %{
          "type" => "ide_vm_lease",
          "request_id" => id,
          "open" => not is_nil(viewer),
          "staged" => staged
        }
      }

      backend = Application.get_env(:agora_broker, :backend, AgoraBroker.Backend)
      Task.Supervisor.start_child(AgoraBroker.Tasks, fn -> backend.query(input) end)
    end
  end
end
