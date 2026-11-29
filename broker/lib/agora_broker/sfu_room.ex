defmodule AgoraBroker.SfuRoom do
  @moduledoc """
  Selective forwarding for one call channel of one canvas room.

  The broker is always the offerer. Every member connection starts with three
  receive-only transceivers (`voice`, `screen`, `screen_audio`) that the browser
  answers as send-only, and gets one send-only transceiver per kind for every
  other member. Membership changes renegotiate from the server side only, so
  there is no offer glare to resolve. RTP is forwarded unchanged apart from
  SSRC/payload type rewriting by ExWebRTC; PLIs from subscribers are mapped
  back to the publishing member.
  """
  use GenServer, restart: :temporary
  require Logger

  alias AgoraBroker.Sfu
  alias ExRTCP.Packet.PayloadFeedback.PLI
  alias ExWebRTC.{ICECandidate, MediaStreamTrack, PeerConnection, SessionDescription}

  @kinds [voice: :audio, screen: :video, screen_audio: :audio]
  @answer_timeout 15_000
  @pli_interval 500
  @max_signal 262_144
  @idle_timeout 30_000

  def start_link({key, room}),
    do: GenServer.start_link(__MODULE__, {key, room}, name: {:via, Registry, {AgoraBroker.SfuRegistry, key}})

  @impl true
  def init({key, room}) do
    Process.flag(:trap_exit, true)

    {:ok,
     %{
       key: key,
       room: Process.monitor(room),
       peers: %{},
       pcs: %{},
       routes: %{},
       pli_routes: %{},
       last_pli: %{}
     }, {:continue, :arm_idle}}
  end

  @impl true
  def handle_continue(:arm_idle, state) do
    Process.send_after(self(), :idle_check, @idle_timeout)
    {:noreply, state}
  end

  @impl true
  def handle_cast({:join, id, socket}, state) do
    state =
      case state.peers[id] do
        %{socket: ^socket} -> state
        nil -> add_peer(state, id, socket)
        _stale -> state |> remove_peer(id) |> add_peer(id, socket)
      end

    {:noreply, state}
  end

  def handle_cast({:leave, id}, state), do: state |> remove_peer(id) |> stop_if_empty()

  def handle_cast({:signal, id, socket, event}, state) do
    case state.peers[id] do
      %{socket: ^socket, session: session} = peer ->
        if event["session"] == session and byte_size(Jason.encode!(event)) <= @max_signal,
          do: {:noreply, client_signal(state, peer, event)},
          else: {:noreply, state}

      _ ->
        {:noreply, state}
    end
  end

  @impl true
  def handle_info({:ex_webrtc, pc, message}, state) do
    case state.pcs[pc] do
      nil -> {:noreply, state}
      id -> {:noreply, pc_event(state, state.peers[id], message)}
    end
  end

  def handle_info({:answer_timeout, id, session}, state) do
    case state.peers[id] do
      %{session: ^session, negotiating: true} -> {:noreply, rebuild(state, id)}
      _ -> {:noreply, state}
    end
  end

  def handle_info(:idle_check, %{peers: peers} = state) when map_size(peers) == 0, do: {:stop, :normal, state}
  def handle_info(:idle_check, state), do: {:noreply, state}

  def handle_info({:DOWN, ref, :process, _, _}, %{room: ref} = state), do: {:stop, :normal, state}

  def handle_info({:DOWN, _ref, :process, pid, _}, state) do
    cond do
      id = state.pcs[pid] ->
        state = put_in(%{state | pcs: Map.delete(state.pcs, pid)}.peers[id].pc, nil)
        # A crashed connection is replaced; the member stays in the call.
        {:noreply, rebuild(state, id)}

      id = Enum.find_value(state.peers, fn {id, peer} -> if peer.socket == pid, do: id end) ->
        state |> remove_peer(id) |> stop_if_empty()

      true ->
        {:noreply, state}
    end
  end

  def handle_info({:EXIT, _, _}, state), do: {:noreply, state}
  def handle_info(_, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, state) do
    for {_id, peer} <- state.peers, do: stop_pc(peer.pc)
    :ok
  end

  ## Membership

  defp add_peer(state, id, socket) do
    case PeerConnection.start(Sfu.peer_connection_options() ++ [controlling_process: self()]) do
      {:ok, pc} ->
        Process.monitor(pc)

        publish =
          Map.new(@kinds, fn {kind, media} ->
            {:ok, tr} = PeerConnection.add_transceiver(pc, media, direction: :recvonly)
            {kind, %{transceiver_id: tr.id, track_id: tr.receiver.track.id}}
          end)

        peer = %{
          id: id,
          socket: socket,
          socket_ref: Process.monitor(socket),
          pc: pc,
          session: AgoraBroker.Policy.id(),
          publish: publish,
          senders: %{},
          negotiating: false,
          pending: false,
          restart: false,
          timer: nil
        }

        others = Map.values(state.peers)
        peer = Enum.reduce(others, peer, &subscribe(&2, &1.id))

        state = %{state | peers: Map.put(state.peers, id, peer), pcs: Map.put(state.pcs, pc, id)}

        state =
          Enum.reduce(others, state, fn other, acc ->
            update_in(acc.peers[other.id], &subscribe(&1, id)) |> negotiate(other.id)
          end)

        state |> rebuild_routes() |> negotiate(id)

      {:error, reason} ->
        Logger.warning("SFU peer connection failed to start: #{inspect(reason)}")
        state
    end
  end

  defp subscribe(subscriber, source_id) do
    Enum.reduce(@kinds, subscriber, fn {kind, media}, acc ->
      stream = if kind == :voice, do: "#{source_id}~voice", else: "#{source_id}~screen"
      track = MediaStreamTrack.new(media, [stream])

      case PeerConnection.add_transceiver(acc.pc, track, direction: :sendonly) do
        {:ok, tr} ->
          put_in(acc.senders[{source_id, kind}], %{transceiver_id: tr.id, track_id: track.id})

        _ ->
          acc
      end
    end)
  end

  defp remove_peer(state, id) do
    case Map.pop(state.peers, id) do
      {nil, _} ->
        state

      {peer, peers} ->
        Process.demonitor(peer.socket_ref, [:flush])
        if peer.timer, do: Process.cancel_timer(peer.timer)
        stop_pc(peer.pc)
        state = %{state | peers: peers, pcs: Map.delete(state.pcs, peer.pc)}

        Enum.reduce(Map.keys(peers), state, fn other, acc ->
          sub = acc.peers[other]

          {removed, kept} =
            Enum.split_with(sub.senders, fn {{source, _kind}, _} -> source == id end)

          for {_, sender} <- removed,
              do: PeerConnection.stop_transceiver(sub.pc, sender.transceiver_id)

          acc = put_in(acc.peers[other].senders, Map.new(kept))
          if removed == [], do: acc, else: negotiate(acc, other)
        end)
        |> rebuild_routes()
    end
  end

  # Replaces a member's connection; the browser follows the new session id.
  defp rebuild(state, id) do
    case state.peers[id] do
      nil -> state
      peer -> state |> remove_peer(id) |> add_peer(id, peer.socket)
    end
  end

  # Empty rooms linger briefly so a quick rejoin never races a stopping process.
  defp stop_if_empty(%{peers: peers} = state) when map_size(peers) == 0 do
    Process.send_after(self(), :idle_check, @idle_timeout)
    {:noreply, state}
  end

  defp stop_if_empty(state), do: {:noreply, state}

  defp stop_pc(nil), do: :ok

  defp stop_pc(pc) do
    if Process.alive?(pc), do: PeerConnection.stop(pc)
  catch
    :exit, _ -> :ok
  end

  ## Negotiation

  defp negotiate(state, id, opts \\ []) do
    peer = state.peers[id]

    cond do
      is_nil(peer) ->
        state

      peer.negotiating ->
        put_in(state.peers[id], %{peer | pending: true, restart: peer.restart or Keyword.get(opts, :restart, false)})

      true ->
        restart = peer.restart or Keyword.get(opts, :restart, false)

        with {:ok, offer} <- PeerConnection.create_offer(peer.pc, ice_restart: restart),
             :ok <- PeerConnection.set_local_description(peer.pc, offer) do
          deliver(peer.socket, offer_event(peer, offer))
          timer = Process.send_after(self(), {:answer_timeout, id, peer.session}, @answer_timeout)
          put_in(state.peers[id], %{peer | negotiating: true, pending: false, restart: false, timer: timer})
        else
          _ -> rebuild(state, id)
        end
    end
  end

  defp offer_event(peer, offer) do
    mids =
      for tr <- PeerConnection.get_transceivers(peer.pc), not tr.stopped and not tr.stopping and tr.mid,
          into: %{},
          do: {tr.id, tr.mid}

    publish = for {kind, p} <- peer.publish, mid = mids[p.transceiver_id], into: %{}, do: {Atom.to_string(kind), mid}

    tracks =
      for {{source, kind}, sender} <- peer.senders,
          mid = mids[sender.transceiver_id],
          into: %{},
          do: {mid, %{"peer_id" => source, "kind" => Atom.to_string(kind)}}

    %{
      "type" => "sfu_signal",
      "action" => "offer",
      "session" => peer.session,
      "description" => SessionDescription.to_json(offer),
      "publish" => publish,
      "tracks" => tracks
    }
  end

  defp client_signal(state, peer, %{"action" => "answer", "description" => %{"type" => "answer", "sdp" => sdp}})
       when is_binary(sdp) do
    if peer.negotiating do
      if peer.timer, do: Process.cancel_timer(peer.timer)

      case PeerConnection.set_remote_description(peer.pc, %SessionDescription{type: :answer, sdp: sdp}) do
        :ok ->
          state = put_in(state.peers[peer.id], %{peer | negotiating: false, timer: nil})
          state = request_keyframes(state, peer.id)
          if peer.pending, do: negotiate(state, peer.id), else: state

        {:error, reason} ->
          Logger.debug("SFU answer rejected: #{inspect(reason)}")
          rebuild(state, peer.id)
      end
    else
      state
    end
  end

  defp client_signal(state, peer, %{"action" => "candidate", "candidate" => candidate})
       when is_map(candidate) do
    with text when is_binary(text) and text != "" <- candidate["candidate"] do
      try do
        PeerConnection.add_ice_candidate(peer.pc, ICECandidate.from_json(Map.merge(%{"sdpMid" => nil, "sdpMLineIndex" => nil}, candidate)))
      rescue
        _ -> :ok
      end
    end

    state
  end

  defp client_signal(state, peer, %{"action" => "restart"} = event) do
    if event["rebuild"] == true, do: rebuild(state, peer.id), else: negotiate(state, peer.id, restart: true)
  end

  defp client_signal(state, _peer, _event), do: state

  ## Media

  defp pc_event(state, _peer, {:rtp, track_id, _rid, packet}) do
    for {pc, out} <- Map.get(state.routes, track_id, []), do: PeerConnection.send_rtp(pc, out, packet)
    state
  end

  defp pc_event(state, peer, {:rtcp, packets}) do
    Enum.reduce(packets, state, fn
      {track_id, %PLI{}}, acc when not is_nil(track_id) ->
        case acc.pli_routes[{peer.pc, track_id}] do
          {source_pc, source_track} -> send_pli(acc, source_pc, source_track)
          nil -> acc
        end

      _, acc ->
        acc
    end)
  end

  defp pc_event(state, peer, {:ice_candidate, candidate}) do
    deliver(peer.socket, %{
      "type" => "sfu_signal",
      "action" => "candidate",
      "session" => peer.session,
      "candidate" => ICECandidate.to_json(candidate)
    })

    state
  end

  defp pc_event(state, peer, {:connection_state_change, :connected}), do: request_keyframes(state, peer.id)
  defp pc_event(state, peer, {:connection_state_change, :failed}), do: rebuild(state, peer.id)
  defp pc_event(state, _peer, _message), do: state

  # Keyframes for every screen this member subscribes to, after (re)negotiation.
  defp request_keyframes(state, id) do
    case state.peers[id] do
      nil ->
        state

      peer ->
        Enum.reduce(peer.senders, state, fn
          {{source, :screen}, _}, acc ->
            case acc.peers[source] do
              nil -> acc
              src -> send_pli(acc, src.pc, src.publish.screen.track_id)
            end

          _, acc ->
            acc
        end)
    end
  end

  defp send_pli(state, pc, track_id) do
    now = System.monotonic_time(:millisecond)

    # Monotonic time may be negative, so "never sent" must not be a numeric default.
    last = Map.get(state.last_pli, track_id)

    if is_nil(last) or now - last >= @pli_interval do
      PeerConnection.send_pli(pc, track_id)
      put_in(state.last_pli[track_id], now)
    else
      state
    end
  end

  defp rebuild_routes(state) do
    entries =
      for {source_id, source} <- state.peers,
          {kind, published} <- source.publish,
          {sub_id, sub} <- state.peers,
          sub_id != source_id,
          sender = sub.senders[{source_id, kind}],
          do: {published.track_id, source.pc, sub.pc, sender.track_id}

    routes = Enum.group_by(entries, &elem(&1, 0), fn {_, _, sub_pc, out} -> {sub_pc, out} end)
    pli_routes = Map.new(entries, fn {in_track, source_pc, sub_pc, out} -> {{sub_pc, out}, {source_pc, in_track}} end)
    live = MapSet.new(entries, &elem(&1, 0))
    %{state | routes: routes, pli_routes: pli_routes, last_pli: Map.filter(state.last_pli, fn {k, _} -> MapSet.member?(live, k) end)}
  end

  defp deliver(pid, payload) do
    case Process.info(pid, :message_queue_len) do
      {:message_queue_len, count} when count < 64 -> send(pid, {:deliver, payload})
      {:message_queue_len, _} -> send(pid, {:close, :slow_consumer})
      _ -> :ok
    end
  end
end
