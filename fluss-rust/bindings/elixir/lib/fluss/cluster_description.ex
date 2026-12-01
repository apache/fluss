# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

defmodule Fluss.ClusterDescription do
  @moduledoc """
  Coordinators, live tablet servers, and per-tablet-server replica counts.
  Loads may include offline servers with assigned replicas. A missing load is unknown.
  """

  @enforce_keys [
    :coordinator_server,
    :coordinator_standbys,
    :tablet_servers,
    :tablet_server_loads
  ]
  defstruct @enforce_keys

  @type described_server :: %{
          node: Fluss.ServerNode.t(),
          rack: String.t() | nil,
          server_tag: :permanent_offline | :temporary_offline | nil,
          software_version: String.t() | nil
        }

  @type tablet_server_load :: %{
          num_replicas: non_neg_integer(),
          in_sync_replicas: non_neg_integer(),
          num_leader_replicas: non_neg_integer(),
          active_leader_replicas: non_neg_integer(),
          leaderless_replicas: non_neg_integer()
        }

  @type t :: %__MODULE__{
          coordinator_server: described_server() | nil,
          coordinator_standbys: [described_server()],
          tablet_servers: %{integer() => described_server()},
          tablet_server_loads: %{integer() => tablet_server_load()}
        }
end
