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

defmodule Fluss.Integration.SaslAuthTest do
  use Fluss.Test.IntegrationCase, async: false

  setup_all do
    {:ok, servers} = Cluster.ensure_started_sasl()
    %{sasl_servers: servers}
  end

  describe "security_sasl_authorization_id" do
    test "an empty or own authorization ID keeps the authenticated user", %{sasl_servers: servers} do
      for authorization_id <- ["", "admin"] do
        conn = Fluss.Connection.new!(admin_config(servers, authorization_id))
        admin = Fluss.Admin.new!(conn)

        assert {:ok, databases} = Fluss.Admin.list_databases(admin)
        assert is_list(databases)
      end
    end

    test "acting as another user without a proxy grant is rejected", %{sasl_servers: servers} do
      assert {:error, %Fluss.Error{code: :authenticate_exception}} =
               Fluss.Connection.new(admin_config(servers, "alice"))
    end

    test "a NUL byte is rejected on connect", %{sasl_servers: servers} do
      assert {:error, %Fluss.Error{message: message}} =
               Fluss.Connection.new(admin_config(servers, "ali\0ce"))

      assert message =~ "security_sasl_authorization_id must not contain NUL bytes"
    end
  end

  defp admin_config(servers, authorization_id) do
    servers
    |> Fluss.Config.new()
    |> Fluss.Config.set_security_protocol("sasl")
    |> Fluss.Config.set_security_sasl_mechanism("PLAIN")
    |> Fluss.Config.set_security_sasl_username("admin")
    |> Fluss.Config.set_security_sasl_password("admin-secret")
    |> Fluss.Config.set_security_sasl_authorization_id(authorization_id)
  end
end
