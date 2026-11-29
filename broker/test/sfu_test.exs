defmodule AgoraBroker.SfuTest do
  use ExUnit.Case, async: false
  alias AgoraBroker.Sfu
  alias ExWebRTC.{ICECandidate, MediaStreamTrack, PeerConnection, SessionDescription}

  # Each fake browser socket forwards broker frames to the test with its name.
  defp socket(name) do
    test = self()

    spawn_link(fn ->
      loop = fn loop ->
        receive do
          {:deliver, payload} -> send(test, {:frame, name, payload}) && loop.(loop)
          :stop -> :ok
        end
      end

      loop.(loop)
    end)
  end

  defp client(name) do
    {:ok, pc} = PeerConnection.start_link(audio_codecs: [:opus], video_codecs: [:vp8])
    %{name: name, socket: socket(name), pc: pc, voice: MediaStreamTrack.new(:audio), screen: MediaStreamTrack.new(:video), session: nil, tracks: %{}}
  end

  # Answers a server offer the way CanvasVoiceCall does: publish slots become send-only.
  defp answer(key, client, %{"session" => session, "description" => offer, "publish" => publish} = event) do
    :ok = PeerConnection.set_remote_description(client.pc, SessionDescription.from_json(offer))

    for {kind, track} <- [{"voice", client.voice}, {"screen", client.screen}],
        tr <- PeerConnection.get_transceivers(client.pc),
        tr.mid == publish[kind] do
      :ok = PeerConnection.set_transceiver_direction(client.pc, tr.id, :sendonly)
      :ok = PeerConnection.replace_track(client.pc, tr.sender.id, track)
    end

    {:ok, answer} = PeerConnection.create_answer(client.pc)
    :ok = PeerConnection.set_local_description(client.pc, answer)
    Sfu.signal(key, "general", client.name, client.socket, %{"action" => "answer", "session" => session, "description" => SessionDescription.to_json(answer)})
    %{client | session: session, tracks: event["tracks"]}
  end

  # Runs signaling for every client until `done?` holds over the client map.
  defp pump(key, clients, done?, deadline \\ System.monotonic_time(:millisecond) + 10_000) do
    if done?.(clients) do
      clients
    else
      remaining = deadline - System.monotonic_time(:millisecond)
      if remaining <= 0, do: flunk("SFU signaling did not settle")

      receive do
        {:frame, name, %{"type" => "sfu_signal", "action" => "offer"} = event} ->
          pump(key, Map.update!(clients, name, &answer(key, &1, event)), done?, deadline)

        {:frame, name, %{"type" => "sfu_signal", "action" => "candidate", "candidate" => c}} ->
          PeerConnection.add_ice_candidate(clients[name].pc, ICECandidate.from_json(c))
          pump(key, clients, done?, deadline)

        {:ex_webrtc, pc, {:ice_candidate, c}} ->
          {name, client} = Enum.find(clients, fn {_, cl} -> cl.pc == pc end)
          Sfu.signal(key, "general", name, client.socket, %{"action" => "candidate", "session" => client.session, "candidate" => ICECandidate.to_json(c)})
          pump(key, clients, done?, deadline)

        {:ex_webrtc, pc, {:connection_state_change, state}} ->
          {name, client} = Enum.find(clients, fn {_, cl} -> cl.pc == pc end)
          pump(key, Map.put(clients, name, Map.put(client, :state, state)), done?, deadline)

        _ ->
          pump(key, clients, done?, deadline)
      after
        remaining -> flunk("SFU signaling did not settle")
      end
    end
  end

  test "members exchange voice RTP only through the server connection" do
    key = {{8002, "canvas", :erlang.unique_integer([:positive])}, "general"}
    room_key = elem(key, 0)
    a = client("a")
    b = client("b")
    Sfu.join(room_key, "general", "a", a.socket)
    Sfu.join(room_key, "general", "b", b.socket)

    connected = fn clients ->
      Enum.all?(clients, fn {_, c} -> Map.get(c, :state) == :connected end) and
        Enum.all?(clients, fn {name, c} -> Enum.any?(c.tracks, fn {_, t} -> t["kind"] == "voice" and t["peer_id"] != name end) end)
    end

    clients = pump(room_key, %{"a" => a, "b" => b}, connected)
    # Late renegotiations must settle too before media is checked.
    clients = pump(room_key, clients, connected, System.monotonic_time(:millisecond) + 300) |> then(&flush_offers(room_key, &1))

    voice_mid = Enum.find_value(clients["b"].tracks, fn {mid, t} -> if t["peer_id"] == "a" and t["kind"] == "voice", do: mid end)
    assert voice_mid
    receiver = Enum.find(PeerConnection.get_transceivers(clients["b"].pc), &(&1.mid == voice_mid)).receiver.track.id

    payload = :crypto.strong_rand_bytes(40)

    for seq <- 1..50 do
      packet = ExRTP.Packet.new(payload, sequence_number: seq, timestamp: seq * 960)
      PeerConnection.send_rtp(clients["a"].pc, clients["a"].voice.id, packet)
    end

    b_pc = clients["b"].pc
    assert_receive {:ex_webrtc, ^b_pc, {:rtp, ^receiver, nil, %ExRTP.Packet{payload: ^payload}}}, 5_000

    # A subscriber's keyframe request reaches the screen publisher.
    screen_mid = Enum.find_value(clients["b"].tracks, fn {mid, t} -> if t["peer_id"] == "a" and t["kind"] == "screen", do: mid end)
    screen_receiver = Enum.find(PeerConnection.get_transceivers(b_pc), &(&1.mid == screen_mid)).receiver.track.id

    for seq <- 1..5,
        do: PeerConnection.send_rtp(clients["a"].pc, clients["a"].screen.id, ExRTP.Packet.new(<<0x10, 0, 0, 0>>, sequence_number: seq, timestamp: seq * 3000))

    assert_receive {:ex_webrtc, ^b_pc, {:rtp, ^screen_receiver, nil, _}}, 5_000
    # Past the SFU's per-track PLI throttle (it already asked once on connect).
    Process.sleep(600)
    PeerConnection.send_pli(b_pc, screen_receiver)
    a_pc = clients["a"].pc
    a_screen = clients["a"].screen.id
    assert_pli(a_pc, a_screen)

    # Leaving removes the member's tracks from everyone else.
    Sfu.leave(room_key, "general", "a")
    assert_receive {:frame, "b", %{"type" => "sfu_signal", "action" => "offer", "tracks" => tracks}}, 5_000
    refute Enum.any?(tracks, fn {_, t} -> t["peer_id"] == "a" end)
  end

  defp assert_pli(pc, track, deadline \\ System.monotonic_time(:millisecond) + 5_000) do
    remaining = max(0, deadline - System.monotonic_time(:millisecond))

    receive do
      {:ex_webrtc, ^pc, {:rtcp, packets}} ->
        if Enum.any?(packets, &match?({^track, %ExRTCP.Packet.PayloadFeedback.PLI{}}, &1)),
          do: :ok,
          else: assert_pli(pc, track, deadline)
    after
      remaining -> flunk("publisher never received the forwarded PLI")
    end
  end

  defp flush_offers(key, clients) do
    receive do
      {:frame, name, %{"type" => "sfu_signal", "action" => "offer"} = event} ->
        flush_offers(key, Map.update!(clients, name, &answer(key, &1, event)))
    after
      300 -> clients
    end
  end

  test "stale sessions and foreign sockets cannot drive a member connection" do
    room_key = {8002, "canvas", :erlang.unique_integer([:positive])}
    a = client("a")
    Sfu.join(room_key, "general", "a", a.socket)
    assert_receive {:frame, "a", %{"type" => "sfu_signal", "action" => "offer", "session" => session} = offer}, 5_000
    answer(room_key, a, offer)
    intruder = socket("x")
    Sfu.signal(room_key, "general", "a", intruder, %{"action" => "restart", "session" => session})
    Sfu.signal(room_key, "general", "a", a.socket, %{"action" => "restart", "session" => "old"})
    refute_receive {:frame, "a", %{"action" => "offer"}}, 300
    Sfu.signal(room_key, "general", "a", a.socket, %{"action" => "restart", "session" => session})
    assert_receive {:frame, "a", %{"action" => "offer", "session" => ^session}}, 5_000
  end
end
