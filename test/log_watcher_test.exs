defmodule LogWatcherTest do
  use ExUnit.Case
  doctest LogWatcher

  test "greets the world" do
    assert LogWatcher.hello() == :world
  end
end
