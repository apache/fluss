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

defmodule Fluss.MixProject do
  use Mix.Project

  @version "1.0.0"
  @source_url "https://github.com/apache/fluss"

  def project do
    [
      app: :fluss,
      version: @version,
      elixir: "~> 1.15",
      start_permanent: Mix.env() == :prod,
      elixirc_paths: elixirc_paths(Mix.env()),
      aliases: aliases(),
      deps: deps(),
      description: "Elixir client for Apache Fluss",
      name: "Fluss",
      source_url: @source_url,
      homepage_url: "https://fluss.apache.org",
      docs: docs(),
      dialyzer: [
        plt_add_apps: [:ex_unit, :mix],
        plt_file: {:no_warn, "priv/plts/dialyzer.plt"},
        list_unused_filters: true
      ],
      package: package()
    ]
  end

  def application do
    [
      extra_applications: [:logger]
    ]
  end

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_), do: ["lib"]

  defp deps do
    [
      {:rustler, "~> 0.38"},
      {:ex_doc, "~> 0.31", only: :dev, runtime: false},
      {:credo, "~> 1.7", only: [:dev, :test], runtime: false},
      {:dialyxir, "~> 1.4", only: [:dev, :test], runtime: false}
    ]
  end

  defp aliases do
    [
      check: static_checks()
    ]
  end

  defp static_checks do
    [
      "format --check-formatted",
      "credo --strict",
      "compile --warnings-as-errors",
      "dialyzer"
    ]
  end

  defp docs do
    [
      main: "readme",
      extras: ["README.md", "guides/log_tables.md", "guides/data_types.md"],
      groups_for_extras: [Guides: ~r{guides/}],
      # The binding lives in a monorepo subdirectory.
      source_url_pattern: "#{@source_url}/blob/main/fluss-rust/bindings/elixir/%{path}#L%{line}",
      groups_for_modules: [
        "Connection & Configuration": [Fluss, Fluss.Config, Fluss.Connection, Fluss.Error],
        Admin: [
          Fluss.Admin,
          Fluss.Column,
          Fluss.DatabaseDescriptor,
          Fluss.DatabaseInfo,
          Fluss.PartitionInfo,
          Fluss.Schema,
          Fluss.SchemaInfo,
          Fluss.ServerNode,
          Fluss.TableDescriptor,
          Fluss.TableInfo
        ],
        "Log Tables": [
          Fluss.Table,
          Fluss.AppendWriter,
          Fluss.WriteHandle,
          Fluss.LogScanner,
          Fluss.ScanRecords,
          Fluss.TableBucket
        ]
      ]
    ]
  end

  defp package do
    [
      licenses: ["Apache-2.0"],
      links: %{
        "GitHub" => "https://github.com/apache/fluss"
      }
    ]
  end
end
