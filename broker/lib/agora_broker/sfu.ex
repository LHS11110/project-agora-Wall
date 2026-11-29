defmodule AgoraBroker.Sfu do
  @moduledoc """
  Server-side call media. Each voice-active RTC member keeps exactly one
  WebRTC connection to the broker; one `AgoraBroker.SfuRoom` per canvas room
  and call channel forwards every member's RTP to the other members.

  Room processes remain the single authority for who may be in a channel:
  they call `join/4` and `leave/3` whenever voice membership changes, and
  only forward `sfu_signal` events from members admitted to that channel.
  """
  alias AgoraBroker.SfuRoom

  @doc "Admits a peer into the channel's media room (idempotent)."
  def join(room_key, channel, peer_id, socket) do
    case ensure({room_key, channel}) do
      {:ok, pid} -> GenServer.cast(pid, {:join, peer_id, socket})
      _ -> :error
    end
  end

  def leave(room_key, channel, peer_id) do
    case lookup({room_key, channel}) do
      nil -> :ok
      pid -> GenServer.cast(pid, {:leave, peer_id})
    end
  end

  def signal(room_key, channel, peer_id, socket, event) do
    case lookup({room_key, channel}) do
      nil -> :ok
      pid -> GenServer.cast(pid, {:signal, peer_id, socket, event})
    end
  end

  def lookup(key) do
    case Registry.lookup(AgoraBroker.SfuRegistry, key) do
      [{pid, _}] -> pid
      [] -> nil
    end
  end

  defp ensure(key) do
    case lookup(key) do
      nil ->
        case DynamicSupervisor.start_child(AgoraBroker.SfuSupervisor, {SfuRoom, {key, self()}}) do
          {:error, {:already_started, pid}} -> {:ok, pid}
          result -> result
        end

      pid ->
        {:ok, pid}
    end
  end

  @doc false
  def peer_connection_options do
    config = Application.get_env(:agora_broker, :sfu, %{})

    filter =
      case config[:ice_ip] do
        ip when is_tuple(ip) -> fn candidate -> candidate == ip end
        _ -> fn _ -> true end
      end

    [
      ice_servers: [],
      ice_ip_filter: filter,
      audio_codecs: [:opus],
      # One codec keeps every subscriber able to decode the forwarded stream.
      video_codecs: [:vp8]
    ] ++ if(config[:ice_ports], do: [ice_port_range: config[:ice_ports]], else: [])
  end
end
