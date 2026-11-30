defmodule AgoraBroker.RouterDisconnectTest do
  use ExUnit.Case, async: false
  import Plug.Test
  import Plug.Conn

  @token String.duplicate("t", 32)

  setup do
    previous = Application.get_env(:agora_broker, :internal_token)
    Application.put_env(:agora_broker, :internal_token, @token)
    on_exit(fn -> Application.put_env(:agora_broker, :internal_token, previous) end)
  end

  defp disconnect(body, token \\ @token) do
    conn(:post, "/internal/disconnect", Jason.encode!(body))
    |> put_req_header("content-type", "application/json")
    |> put_req_header("x-agora-internal-token", token)
    |> AgoraBroker.Router.call(AgoraBroker.Router.init([]))
  end

  test "accepts a login session, a user, or a user minus the kept session" do
    assert disconnect(%{"session_id" => "session-1"}).status == 202
    assert disconnect(%{"user_id" => 7}).status == 202
    assert disconnect(%{"user_id" => 7, "keep_session_id" => "session-1"}).status == 202
  end

  test "rejects malformed targets and a kept session with nobody named" do
    assert disconnect(%{"session_id" => 5}).status == 400
    assert disconnect(%{"session_id" => String.duplicate("s", 129)}).status == 400
    # Without a user this would close every socket on the server except one session.
    assert disconnect(%{"keep_session_id" => "session-1"}).status == 400
  end

  test "requires the internal token" do
    assert disconnect(%{"user_id" => 7}, String.duplicate("x", 32)).status == 401
  end
end
