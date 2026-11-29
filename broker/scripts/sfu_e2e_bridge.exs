# Test-only bridge: lets a browser harness drive AgoraBroker.Sfu exactly as Room does,
# without user accounts. One connection, then it exits (and the SFU room with it).
defmodule SfuE2EBridge do
  def start(port) do
    spawn(fn ->
      {:ok, listen} = :gen_tcp.listen(port, [:binary, packet: :line, active: false, reuseaddr: true, buffer: 4_194_304, recbuf: 4_194_304])
      {:ok, socket} = :gen_tcp.accept(listen, 180_000)
      :gen_tcp.close(listen)
      room = {0, "canvas", "sfu-e2e-#{System.unique_integer([:positive])}"}
      write(socket, %{"relay" => AgoraBroker.MediaRelay.config(%{"canvas_id" => "sfu-e2e"})})
      Process.send_after(self(), :expire, 300_000)
      loop(socket, room, %{})
    end)
  end

  defp write(socket, map), do: :gen_tcp.send(socket, Jason.encode!(map) <> "\n")

  defp proxy(socket, peer) do
    spawn_link(fn -> forward(socket, peer) end)
  end

  defp forward(socket, peer) do
    receive do
      {:deliver, payload} -> write(socket, %{"peer" => peer, "payload" => payload}); forward(socket, peer)
      _ -> forward(socket, peer)
    end
  end

  defp loop(socket, room, proxies) do
    receive do
      :expire -> exit(:normal)
    after
      0 -> :ok
    end

    case :gen_tcp.recv(socket, 0, 1_000) do
      {:ok, line} ->
        %{"peer" => peer, "event" => event} = Jason.decode!(line)
        proxies = Map.put_new_lazy(proxies, peer, fn -> proxy(socket, peer) end)
        pid = proxies[peer]

        case event do
          %{"type" => "voice_state", "active" => true} -> AgoraBroker.Sfu.join(room, "general", peer, pid)
          %{"type" => "voice_state", "active" => false} -> AgoraBroker.Sfu.leave(room, "general", peer)
          %{"type" => "sfu_signal"} -> AgoraBroker.Sfu.signal(room, "general", peer, pid, event)
          _ -> :ok
        end

        loop(socket, room, proxies)

      {:error, :timeout} -> loop(socket, room, proxies)
      {:error, _} -> exit(:normal)
    end
  end
end

SfuE2EBridge.start(47000)
