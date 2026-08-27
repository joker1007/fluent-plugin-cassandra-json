#
# Copyright 2018- joker1007
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

require "fluent/plugin/output"
require "ilios"
require "oj"

module Fluent
  module Plugin
    class CassandraJsonOutput < Fluent::Plugin::Output
      Fluent::Plugin.register_output("cassandra_json", self)

      helpers :inject, :formatter

      DEDICATED_CLUSTER_OPTIONS = {
        hosts: "hosts", port: "port", keyspace: "keyspace",
        consistency: "consistency", credentials: "username/password",
      }.freeze

      # The cpp-driver holds pending requests in a fixed-size queue
      # (queue_size_io, default 8192), so await in windows smaller than that
      # to keep a large chunk from overflowing it and failing the excess
      # inserts client-side
      EXECUTION_WINDOW_SIZE = 1000

      config_param :hosts, :array,
        desc: "The entire list of cluster members for initial lookup"
      config_param :port, :integer, default: 9042,
        desc: "Cassandra native protocol port"
      config_param :username, :string, default: nil,
        desc: "Cluster username"
      config_param :password, :string, default: nil, secret: true,
        desc: "Cluster password"
      config_param :cluster_options, :hash, symbolize_keys: true, default: {},
        desc: "Other Ilios::Cassandra::Cluster options. Each key is a method name of the cluster and each value is its argument. Use an array for an option that takes several arguments, and null for one that takes none. Options covered by a dedicated parameter (hosts, port, keyspace, consistency, credentials) are rejected; use the dedicated parameter instead"

      config_param :consistency, :enum, list: [:any, :one, :two, :three, :quorum, :all, :local_quorum,
:each_quorum, :serial, :local_serial, :local_one], default: :one,
        desc: "Set consistency level"

      config_param :keyspace, :string,
        desc: "Target keyspace name"
      config_param :table, :string,
        desc: "Target table name"

      config_param :if_not_exists, :bool, default: false,
        desc: "Use IF NOT EXIST option on INSERT"
      config_param :ttl, :integer, default: nil,
        desc: "Use TTL option on INSERT"
      config_param :idempotent, :bool, default: true,
        desc: "Specify whether this statement can be retried safely on timeout"
      config_param :default_unset, :bool, default: false,
        desc: "Specify whether column not defined in the JSON is set to null or is ignored (If false, column not defined in the JSON is set to null. It is cassandra default)"

      config_param :skip_invalid_rows, :bool, default: true,
        desc: "Treat request as success, even if invalid rows exist"

      ## Formatter
      config_section :format do
        config_set_default :@type, 'json'
      end

      def configure(conf)
        super

        if @hosts.empty?
          raise Fluent::ConfigError, "`hosts` has at least one host"
        end

        if @username.nil? ^ @password.nil?
          raise Fluent::ConfigError, "`username` and `password` must be set together"
        end

        collisions = @cluster_options.keys & DEDICATED_CLUSTER_OPTIONS.keys
        unless collisions.empty?
          hints = collisions.map {|name| "`#{DEDICATED_CLUSTER_OPTIONS[name]}`" }.uniq
          raise Fluent::ConfigError, %Q!`cluster_options` must not contain #{collisions.join(", ")}. Use the dedicated parameter(s) #{hints.join(", ")} instead!
        end

        supported_options = Ilios::Cassandra::Cluster.instance_methods(false) - [:connect] - DEDICATED_CLUSTER_OPTIONS.keys
        unknown_options = @cluster_options.keys - supported_options
        unless unknown_options.empty?
          raise Fluent::ConfigError, %Q!`cluster_options` has unsupported option: #{unknown_options.join(", ")}!
        end

        formatter_config = conf.elements("format")[0]
        @formatter = formatter_create(usage: 'out_cassandra_for_insert', type: 'json', conf: formatter_config)
      end

      def start
        super

        @cluster = new_cluster
        @cluster.hosts(@hosts)
        @cluster.port(@port)
        @cluster.keyspace(@keyspace)
        @cluster.consistency(@consistency)
        @cluster.credentials(@username, @password) if @username
        @cluster_options.each do |name, value|
          @cluster.__send__(name, *Array(value))
        end
      end

      # Seam for tests to observe or replace the cluster
      def new_cluster
        Ilios::Cassandra::Cluster.new
      end

      def session
        Thread.current[:"session_#{plugin_id}"] ||= @cluster.connect
      end

      def prepared_statement(cql)
        cache = Thread.current[:"prepared_statements_#{plugin_id}"] ||= {}
        cache[cql] ||= session.prepare(cql).tap {|statement| statement.idempotent = @idempotent }
      end

      def format(tag, time, record)
        record = inject_values_to_record(tag, time, record)
        @formatter.format(tag, time, record)
      end

      def multi_workers_ready?
        true
      end

      def terminate
        @cluster = nil
        super
      end

      def try_write(chunk)
        if chunk.empty?
          commit_write(chunk.unique_id)
          return
        end
        keyspace = extract_placeholders(@keyspace, chunk.metadata)
        table = extract_placeholders(@table, chunk.metadata)

        cql = "INSERT INTO #{keyspace}.#{table} JSON :json_data"
        cql << " DEFAULT UNSET" if @default_unset
        cql << " IF NOT EXISTS" if @if_not_exists
        cql << " USING TTL #{@ttl}" if @ttl && @ttl > 0
        @log.debug(cql)

        begin
          statement = prepared_statement(cql)
        rescue Ilios::Cassandra::ExecutionError => e
          raise unless @skip_invalid_rows

          @log.warn("failed to prepare statement. discarding chunk", cql:, error: e)
          commit_write(chunk.unique_id)
          return
        end

        succeeded = true
        futures = []
        chunk.open do |io|
          io.each do |line|
            line.chomp!
            statement.bind({ json_data: line })
            future = session.execute_async(statement)
            future.on_failure do |error|
              succeeded = false
              if @skip_invalid_rows
                @log.warn("failed to insert", record: line, error: error)
              else
                @log.error("failed to insert", record: line, error: error)
              end
            end
            futures << future
            if futures.size >= EXECUTION_WINDOW_SIZE
              futures.each(&:await)
              futures.clear
            end
          end
        end
        futures.each(&:await)

        if succeeded || @skip_invalid_rows
          commit_write(chunk.unique_id)
        else
          rollback_write(chunk.unique_id)
        end
      end
    end
  end
end
