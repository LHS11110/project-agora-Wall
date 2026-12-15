defmodule AgoraBroker.IdeContextTest do
  use ExUnit.Case, async: false
  alias AgoraBroker.IdeContext

  defp client(id, group),
    do: %{
      pid: self(),
      identity: %{
        "user_id" => id,
        "service_creator" => if(id == 5, do: 0, else: 5),
        "groups" => [group]
      },
      route: %{},
      ws_port: 8002
    }

  test "recipient, canvas membership, capture expiry and disconnect" do
    owner = client(5, "a")

    state = %{
      ide_views: %{self() => %{}},
      sessions: %{self() => owner},
      ide_staging: %{files: %{}}
    }

    event = %{
      "type" => "ide_context_set",
      "recipient" => "7",
      "files" => ["/code.py"],
      "active" => "/code.py"
    }

    {:reply, :ok, state} = IdeContext.handle(owner, event, state)

    assert {:reply, {:error, _}, _} =
             IdeContext.handle(owner, Map.put(event, "files", ["/../etc"]), state)

    image = Base.encode64(<<255, 216, 255, 217>>)

    {:reply, :ok, state} =
      IdeContext.handle(owner, %{"type" => "ide_context_image", "image" => image}, state)

    query = %{"type" => "ide_context_get", "image" => true, "userId" => "5"}
    assert {:reply, {:error, _}, _} = IdeContext.handle(owner, query, state)

    assert {:reply, {:error, _}, _} =
             IdeContext.handle(client(7, "a"), query, Map.put(state, :refresh_pending, 1))

    for other <- [client(7, "b"), client(8, "a")] do
      IdeContext.handle(other, query, state)
      assert_receive {:deliver, %{"views" => []}}
    end

    IdeContext.handle(client(7, "a"), query, state)
    assert_receive {:deliver, %{"views" => [%{"image" => ^image, "active" => "/code.py"}]}}
    clean = IdeContext.expire(state, self(), state.ide_views[self()].until)
    refute clean.ide_views[self()][:image]
    assert IdeContext.drop(state, self()).ide_views == %{}
  end
end
