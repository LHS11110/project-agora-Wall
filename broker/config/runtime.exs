import Config

if config_env() != :test do
  required = fn key ->
    value = System.fetch_env!(key)
    if byte_size(value) < 32, do: raise("#{key} must be at least 32 bytes")
    value
  end

  relay_secret = required.("MEDIA_RELAY_SECRET")
  relay_urls = Jason.decode!(System.fetch_env!("MEDIA_RELAY_URLS"))
  if not is_list(relay_urls) or relay_urls == [] or Enum.any?(relay_urls, fn url -> not is_binary(url) or not String.starts_with?(url, "turns:") end),
    do: raise("MEDIA_RELAY_URLS must be a non-empty list of TLS TURN URLs")
  config :agora_broker, :media_relay, %{secret: relay_secret, urls: relay_urls}

  # The SFU gathers host candidates only on the isolated media network that
  # the TURN relay may reach; browsers never see any other broker address.
  sfu_ip =
    case System.get_env("SFU_ICE_IP", "") do
      "" ->
        nil

      value ->
        case :inet.parse_ipv4strict_address(String.to_charlist(value)) do
          {:ok, ip} -> ip
          _ -> raise("SFU_ICE_IP must be an IPv4 address")
        end
    end

  sfu_ports =
    case Regex.run(~r/\A(\d{4,5})-(\d{4,5})\z/, System.get_env("SFU_ICE_PORTS", "")) do
      [_, low, high] ->
        {low, high} = {String.to_integer(low), String.to_integer(high)}
        if low < 1024 or high > 65535 or low > high, do: raise("SFU_ICE_PORTS must be a valid port range")
        low..high

      nil ->
        nil
    end

  config :agora_broker, :sfu, %{ice_ip: sfu_ip, ice_ports: sfu_ports}

  token = required.("CPP_INTERNAL_API_TOKEN")

  if not Regex.match?(~r/^[\x21-\x7E]+$/, token),
    do: raise("CPP_INTERNAL_API_TOKEN must contain visible ASCII only")

  targets =
    Jason.decode!(System.get_env("BROKER_CPP_TARGETS", ~s({"8002":"wss://agora-cpp:8002"})))

  for {port, target} <- targets do
    uri = URI.parse(target)

    if not Regex.match?(~r/^80(?:0[2-9]|[1-9][0-9])$/, port) or uri.scheme != "wss" or
         is_nil(uri.host) or not is_nil(uri.userinfo) or not is_nil(uri.query) or
         not is_nil(uri.fragment) or uri.path not in [nil, ""],
       do: raise("BROKER_CPP_TARGETS requires logical WS ports mapped to WSS origins")
  end

  identities = System.get_env("BROKER_CPP_IDENTITIES", "{}") |> Jason.decode!()

  identities =
    Map.new(targets, fn {port, target} ->
      host = identities[port] || URI.parse(target).host
      if not is_binary(host) or host == "", do: raise("Invalid registered C++ identity")
      {port, host}
    end)

  origins =
    String.split(
      System.get_env("BROKER_ALLOWED_ORIGINS", "https://localhost:8443,https://127.0.0.1:8443"),
      ",",
      trim: true
    )

  if Enum.any?(origins, &(URI.parse(&1).scheme != "https")),
    do: raise("Only HTTPS origins are allowed")

  config :agora_broker,
    targets: targets,
    server_identities: identities,
    trusted_proxy_ips:
      String.split(System.get_env("BROKER_TRUSTED_PROXY_IPS", "172.21.0.250"), ",", trim: true),
    jwt_secret: required.("JWT_SECRET"),
    internal_token: token,
    tls_ca: System.fetch_env!("SERVICE_TLS_CA"),
    backend: AgoraBroker.Backend

  config :agora_broker, AgoraBroker.Endpoint,
    server: true,
    url: [host: System.get_env("BROKER_HOST", "agora-broker"), scheme: "https", port: 4443],
    secret_key_base: required.("BROKER_SECRET_KEY_BASE"),
    check_origin: origins,
    https: [
      ip: {0, 0, 0, 0},
      port: 4443,
      certfile: System.fetch_env!("SERVICE_TLS_CERT"),
      keyfile: System.fetch_env!("SERVICE_TLS_KEY"),
      thousand_island_options: [transport_options: [versions: [:"tlsv1.3"]]]
    ]
end
