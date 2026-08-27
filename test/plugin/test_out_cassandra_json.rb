require "helper"
require "fluent/plugin/out_cassandra_json.rb"

class CassandraJsonOutputTest < Test::Unit::TestCase
  setup do
    Fluent::Test.setup
    @cluster = Ilios::Cassandra::Cluster.new
    @cluster.hosts([ENV.fetch("CASSANDRA_HOST", "127.0.0.1")])
    @session = @cluster.connect
    [
      "CREATE KEYSPACE IF NOT EXISTS test_keyspace WITH REPLICATION = { 'class' :'SimpleStrategy', 'replication_factor': 1 }",
      "DROP TABLE IF EXISTS test_keyspace.test_table",
      "CREATE TABLE test_keyspace.test_table (id bigint, col1 text, col2 timestamp, col3 boolean, col4 double, col5 list<int>, col6 set<text>, col7 map<text, text>, PRIMARY KEY (id))",
    ].each do |cql|
      execute_cql(cql)
    end
  end

  CONFIG = %[
    hosts #{ENV.fetch("CASSANDRA_HOST", "127.0.0.1")}
    port #{ENV.fetch("CASSANDRA_PORT", "9042")}
    keyspace test_keyspace
    table test_table
    idempotent true
  ]

  test "write data" do
    driver = create_driver
    time = Time.local(2018, 5, 8, 14, 10, 5)
    data = {
      "id" => 1,
      "col1" => "textdata",
      "col2" => time,
      "col3" => true,
      "col4" => 1.23,
      "col5" => [1, 2, 3],
      "col6" => ["one", "two", "three"],
      "col7" => {"key1" => "val1", "key2" => "val2"},
    }
    invalid_data = data.merge("id" => "invalid")
    driver.run do
      driver.feed("tag", Time.now.to_i, data)
      driver.feed("tag", Time.now.to_i, data)
      driver.feed("tag", Time.now.to_i, invalid_data)
    end
    rows = select_all_rows
    assert { rows.size == 1 }

    first = rows.first
    expected = data.dup
    expected["col6"] = Set.new(data["col6"])
    assert { first["id"] == expected["id"] }
    (1..7).each do |i|
      assert { first["col#{i}"] == expected["col#{i}"] }
    end
  end

  test "quoted data" do
    driver = create_driver
    time = Time.local(2018, 5, 8, 14, 10, 5)
    data = {
      "id" => 1,
      "col1" => "text'data",
      "col2" => time,
      "col3" => true,
      "col4" => 1.23,
      "col5" => [1, 2, 3],
      "col6" => ["one", "t\"wo", "th'r''ee"],
      "col7" => {"key1" => "val1", "key2" => "val2"},
    }
    invalid_data = data.merge("id" => "invalid")
    driver.run do
      driver.feed("tag", Time.now.to_i, data)
      driver.feed("tag", Time.now.to_i, data)
      driver.feed("tag", Time.now.to_i, invalid_data)
    end
    rows = select_all_rows
    assert { rows.size == 1 }

    first = rows.first
    data["col6"] = Set.new(data["col6"])
    assert { first["id"] == data["id"] }
    (1..7).each do |i|
      assert { first["col#{i}"] == data["col#{i}"] }
    end
  end

  test "write data (if not exist)" do
    driver = create_driver(CONFIG + %[
      if_not_exists true
    ])
    time = Time.local(2018, 5, 8, 14, 10, 5)
    data = {
      "id" => 1,
      "col1" => "textdata",
      "col2" => time,
      "col3" => true,
      "col4" => 1.23,
      "col5" => [1, 2, 3],
      "col6" => ["one", "two", "three"],
      "col7" => {"key1" => "val1", "key2" => "val2"},
    }
    driver.run do
      driver.feed("tag", Time.now.to_i, data)
    end
    rows = select_all_rows
    assert { rows.size == 1 }

    first = rows.first
    data["col6"] = Set.new(data["col6"])
    assert { first["id"] == data["id"] }
    (1..7).each do |i|
      assert { first["col#{i}"] == data["col#{i}"] }
    end
  end

  test "write data (ttl)" do
    driver = create_driver(CONFIG + %[
      ttl 30
    ])
    time = Time.local(2018, 5, 8, 14, 10, 5)
    data = {
      "id" => 1,
      "col1" => "textdata",
      "col2" => time,
      "col3" => true,
      "col4" => 1.23,
      "col5" => [1, 2, 3],
      "col6" => ["one", "two", "three"],
      "col7" => {"key1" => "val1", "key2" => "val2"},
    }
    driver.run do
      driver.feed("tag", Time.now.to_i, data)
    end
    rows = select_all_rows
    assert { rows.size == 1 }

    first = rows.first
    data["col6"] = Set.new(data["col6"])
    assert { first["id"] == data["id"] }
    (1..7).each do |i|
      assert { first["col#{i}"] == data["col#{i}"] }
    end
  end

  test "write data (default_unset is false)" do
    driver = create_driver(CONFIG + %[
      default_unset false
    ])
    time = Time.local(2018, 5, 8, 14, 10, 5)
    data = {
      "id" => 1,
      "col1" => "textdata",
      "col2" => time,
      "col3" => true,
      "col4" => 1.23,
      "col5" => [1, 2, 3],
      "col6" => ["one", "two", "three"],
      "col7" => {"key1" => "val1", "key2" => "val2"},
    }
    data2 = {
      "id" => 1,
      "col1" => "textdata2",
    }
    driver.run do
      driver.feed("tag", Time.now.to_i, data)
      driver.flush
      assert { select_all_rows.size == 1 }
      driver.feed("tag", Time.now.to_i, data2)
    end

    rows = select_all_rows
    assert { rows.size == 1 }

    first = rows.first
    assert { first["id"] == 1 }
    assert { first["col1"] == "textdata2" }
    (2..7).each do |i|
      assert { first["col#{i}"].nil? }
    end
  end

  test "write data (default_unset is true)" do
    driver = create_driver(CONFIG + %[
      default_unset true
    ])
    time = Time.local(2018, 5, 8, 14, 10, 5)
    data = {
      "id" => 1,
      "col1" => "textdata",
      "col2" => time,
      "col3" => true,
      "col4" => 1.23,
      "col5" => [1, 2, 3],
      "col6" => ["one", "two", "three"],
      "col7" => {"key1" => "val1", "key2" => "val2"},
    }
    data2 = {
      "id" => 1,
      "col1" => "textdata2",
    }
    driver.run do
      driver.feed("tag", Time.now.to_i, data)
      driver.flush
      assert { select_all_rows.size == 1 }
      driver.feed("tag", Time.now.to_i, data2)
    end

    rows = select_all_rows
    assert { rows.size == 1 }

    first = rows.first
    expected = data.dup
    expected["col1"] = "textdata2"
    expected["col6"] = Set.new(data["col6"])
    assert { first["id"] == expected["id"] }
    (1..7).each do |i|
      assert { first["col#{i}"] == expected["col#{i}"] }
    end
  end

  test "logs why a record failed to insert" do
    driver = create_driver
    driver.run do
      driver.feed("tag", Time.now.to_i, {"id" => "invalid", "col1" => "textdata"})
    end

    logged = driver.logs.find { |log| log.include?("failed to insert") }
    assert { logged&.include?("Ilios::Cassandra::ExecutionError") }
  end

  test "prepares the INSERT statement only once per chunk" do
    driver = create_driver
    prepared_cqls = watch_prepared_cqls(driver)
    driver.run do
      (1..10).each do |i|
        driver.feed("tag", Time.now.to_i, {"id" => i, "col1" => "text#{i}"})
      end
    end

    assert { prepared_cqls.size == 1 }
  end

  test "reuses the prepared statement across chunks" do
    driver = create_driver(CONFIG + %[
      <buffer>
        chunk_limit_records 1
      </buffer>
    ])
    prepared_cqls = watch_prepared_cqls(driver)
    driver.run do
      driver.feed("tag", Time.now.to_i, {"id" => 1, "col1" => "text1"})
      driver.feed("tag", Time.now.to_i, {"id" => 2, "col1" => "text2"})
    end

    assert { prepared_cqls.size == 1 }
  end

  test "inserts all records of a chunk larger than the await window" do
    record_count = Fluent::Plugin::CassandraJsonOutput::EXECUTION_WINDOW_SIZE + 200
    driver = create_driver
    driver.run do
      record_count.times do |i|
        driver.feed("tag", Time.now.to_i, {"id" => i, "col1" => "text#{i}"})
      end
    end

    count = execute_cql("SELECT COUNT(*) FROM test_keyspace.test_table").first["count"]
    assert { count == record_count }
  end

  test "does not commit the chunk when a record fails to insert" do
    driver = create_driver(CONFIG + %[
      skip_invalid_rows false
      <buffer>
        retry_max_times 0
      </buffer>
    ])
    decisions = watch_commit_decisions(driver)
    driver.run(shutdown: false) do
      driver.feed("tag", Time.now.to_i, {"id" => "invalid", "col1" => "textdata"})
    end

    assert { !decisions.include?(:commit) }
  end

  test "does not commit the chunk when the statement cannot be prepared" do
    driver = create_driver(CONFIG + %[
      table missing_table
      skip_invalid_rows false
      <buffer>
        retry_max_times 0
      </buffer>
    ])
    decisions = watch_commit_decisions(driver)
    reporting = Thread.report_on_exception
    Thread.report_on_exception = false
    begin
      assert_raise(Ilios::Cassandra::ExecutionError) do
        driver.run(shutdown: false) do
          driver.feed("tag", Time.now.to_i, {"id" => 1, "col1" => "textdata"})
        end
      end
    ensure
      Thread.report_on_exception = reporting
    end

    assert { !decisions.include?(:commit) }
  end

  test "commits the chunk when the statement cannot be prepared and skip_invalid_rows is true" do
    driver = create_driver(CONFIG + %[
      table missing_table
    ])
    decisions = watch_commit_decisions(driver)
    driver.run(shutdown: false) do
      driver.feed("tag", Time.now.to_i, {"id" => 1, "col1" => "textdata"})
    end

    assert { decisions.include?(:commit) }
    assert { driver.logs.any? { |log| log.include?("failed to prepare statement") } }
  end

  test "passes username and password to the cluster as credentials" do
    driver = create_driver(CONFIG + %[
      username cassandra
      password secret
    ])
    calls = watch_cluster_calls(driver)
    driver.run {}

    assert { calls.include?([:credentials, "cassandra", "secret"]) }
  end

  test "rejects a username without a password" do
    assert_raise(Fluent::ConfigError) do
      create_driver(CONFIG + %[
        username cassandra
      ])
    end
  end

  test "applies the configured consistency level to the cluster" do
    driver = create_driver(CONFIG + %[
      consistency local_quorum
    ])
    calls = watch_cluster_calls(driver)
    driver.run {}

    assert { calls.include?([:consistency, :local_quorum]) }
  end

  test "passes a cluster option that takes several arguments" do
    driver = create_driver(CONFIG + %[
      cluster_options {"tcp_keepalive": [true, 1800]}
    ])
    calls = watch_cluster_calls(driver)
    driver.run {}

    assert { calls.include?([:tcp_keepalive, true, 1800]) }
  end

  test "passes a cluster option that takes no argument" do
    driver = create_driver(CONFIG + %[
      cluster_options {"load_balance_round_robin": null}
    ])
    calls = watch_cluster_calls(driver)
    driver.run {}

    assert { calls.include?([:load_balance_round_robin]) }
  end

  test "rejects a cluster_options key the cluster does not understand" do
    assert_raise(Fluent::ConfigError) do
      create_driver(CONFIG + %[
        cluster_options {"no_such_option": 1}
      ])
    end
  end

  test "rejects a cluster_options key that is a method but not an option" do
    assert_raise(Fluent::ConfigError) do
      create_driver(CONFIG + %[
        cluster_options {"connect": null}
      ])
    end
  end

  test "rejects a cluster_options key that duplicates a dedicated parameter" do
    assert_raise(Fluent::ConfigError) do
      create_driver(CONFIG + %[
        cluster_options {"keyspace": "other_keyspace"}
      ])
    end
  end

  private

  def create_driver(conf = CONFIG)
    Fluent::Test::Driver::Output.new(Fluent::Plugin::CassandraJsonOutput).configure(conf)
  end

  def execute_cql(cql)
    @session.execute(@session.prepare(cql))
  end

  def select_all_rows
    execute_cql("SELECT * FROM test_keyspace.test_table").to_a
  end

  # Prepare runs on fluentd's flush threads, hence the mutex.
  def watch_prepared_cqls(driver)
    cqls = []
    mutex = Mutex.new
    recorder = Module.new do
      define_method(:prepare) do |cql|
        mutex.synchronize { cqls << cql }
        super(cql)
      end
    end
    spied_session_ids = {}
    session_hook = Module.new do
      define_method(:session) do
        super().tap do |session|
          mutex.synchronize do
            unless spied_session_ids[session.object_id]
              spied_session_ids[session.object_id] = true
              session.singleton_class.prepend(recorder)
            end
          end
        end
      end
    end
    driver.instance.singleton_class.prepend(session_hook)
    cqls
  end

  # Cluster options cannot be read back from the driver, so tests assert on
  # the calls themselves.
  def watch_cluster_calls(driver)
    calls = []
    mutex = Mutex.new
    recorder = Module.new do
      (Ilios::Cassandra::Cluster.instance_methods(false) - [:connect]).each do |name|
        define_method(name) do |*args|
          mutex.synchronize { calls << [name, *args] }
          super(*args)
        end
      end
    end
    cluster_hook = Module.new do
      define_method(:new_cluster) do
        super().tap {|cluster| cluster.singleton_class.prepend(recorder) }
      end
    end
    driver.instance.singleton_class.prepend(cluster_hook)
    calls
  end

  def watch_commit_decisions(driver)
    decisions = []
    recorder = Module.new do
      define_method(:commit_write) do |*args, **kwargs|
        decisions << :commit
        super(*args, **kwargs)
      end

      define_method(:rollback_write) do |*args, **kwargs|
        decisions << :rollback
        super(*args, **kwargs)
      end
    end
    driver.instance.singleton_class.prepend(recorder)
    decisions
  end
end
