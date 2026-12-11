require "minitest/autorun"
require "time"
require "active_support/time"

require_relative "../../lib/clockwork"
require_relative "../../lib/clockwork/database_events"

RECONCILE_BASE_TIME = Time.local(2026, 12, 12, 9, 59, 50)
RECONCILE_NEXT_DAY_TEN = Time.local(2026, 12, 13, 10, 0, 0)

class ReconcileTodo
  class ConnectionLost < StandardError; end

  @@items = []
  @@next_id = 1
  @@failures = 0

  def self.reset
    @@items.clear
    @@next_id = 1
    @@failures = 0
  end

  def self.all
    if @@failures > 0
      @@failures -= 1
      raise ConnectionLost, "database connection lost"
    end
    @@items.dup
  end

  def self.create(attributes = {})
    new(attributes).tap { |todo| @@items << todo }
  end

  def self.fail_next!(count = 1)
    @@failures += count
  end

  attr_accessor :id, :description, :frequency, :at, :payload, :if_state

  def initialize(attributes = {})
    @id = attributes[:id] || @@next_id
    @@next_id += 1
    attributes.each do |key, value|
      setter = "#{key}="
      send(setter, value) if respond_to?(setter)
    end
  end

  def update(attributes = {})
    attributes.each do |key, value|
      send("#{key}=", value)
    end
    self
  end

  def attributes
    {
      "id" => id,
      "description" => description,
      "frequency" => frequency,
      "at" => at,
      "payload" => payload
    }
  end

  def name
    description.to_s
  end

  def if?(_time)
    @if_state
  end
end

describe Clockwork::DatabaseEvents::Synchronizer do
  before do
    ReconcileTodo.reset
    @events_run = []
    Clockwork.manager = @manager = Clockwork::DatabaseEvents::Manager.new
    class << @manager
      def log(_msg); end
      def log_error(_error); end
    end
  end

  after do
    Clockwork.clear!
    ReconcileTodo.reset
  end

  def setup_reconcile_sync(ledger = Clockwork::DatabaseEvents::TaskLedger.new)
    store = Clockwork::DatabaseEvents::Synchronizer.setup(
      model: ReconcileTodo,
      every: 1.minute,
      ledger: ledger
    ) do |todo, scheduled_at|
      @events_run << {
        id: todo.id,
        description: todo.description,
        payload: todo.payload,
        scheduled_at: scheduled_at
      }
    end

    [store, ledger]
  end

  def database_events(store)
    @manager.events.select do |event|
      event.is_a?(Clockwork::DatabaseEvents::Event)
    end
  end

  def advance_seconds(start, seconds)
    (0..seconds).each { |offset| @manager.tick(start + offset) }
  end

  it "updates description in place, does not replay the old hour, and keeps original input" do
    ReconcileTodo.create(
      id: 1, description: "旧说明", payload: "old-params",
      frequency: 1.day, at: "10:00"
    )
    store, ledger = setup_reconcile_sync

    @manager.tick(RECONCILE_BASE_TIME)
    advance_seconds(RECONCILE_BASE_TIME, 10) # reaches 10:00:00

    assert_equal 1, @events_run.length
    assert_equal "旧说明", @events_run.first[:description]
    first_record = ledger.succeeded.first
    assert_equal "旧说明", first_record.input["description"]
    assert_equal RECONCILE_BASE_TIME + 10, first_record.scheduled_at

    todo = ReconcileTodo.all.first
    todo.update(description: "新说明", payload: "new-params")

    # The next sync happens at 10:00:50, after the scheduled minute.
    @manager.tick(RECONCILE_BASE_TIME + 60)

    assert_equal 1, @events_run.length
    events = database_events(store)
    assert_equal 1, events.length
    assert_same events.first, store.related_events[1].events.first
    assert_equal "新说明", events.first.job.description

    # The ledger snapshot must not alias the live, later-mutated row.
    todo.update(description: "稍后又改")
    assert_equal "旧说明", first_record.input["description"]
    todo.update(description: "新说明")

    @manager.tick(RECONCILE_NEXT_DAY_TEN)

    assert_equal ["旧说明", "新说明"], @events_run.map { |run| run[:description] }
    assert_equal [RECONCILE_BASE_TIME + 10, RECONCILE_NEXT_DAY_TEN],
                 ledger.records.map(&:scheduled_at)
    assert_equal "新说明", ledger.succeeded.last.input["description"]
  end

  it "does not reregister the large unchanged population on later syncs" do
    300.times do |index|
      ReconcileTodo.create(
        id: index + 1,
        description: "todo-#{index}",
        frequency: 10
      )
    end
    store, _ledger = setup_reconcile_sync

    registrations = 0
    original_register = Clockwork::DatabaseEvents::EventStore.instance_method(
      :register_with_manager
    )
    store.define_singleton_method(:register_with_manager) do |model, *args|
      registrations += 1
      original_register.bind(self).call(model, *args)
    end

    @manager.tick(RECONCILE_BASE_TIME)
    assert_equal 300, registrations
    events = database_events(store)
    assert_equal 300, events.length
    original_events = events.dup

    @manager.tick(RECONCILE_BASE_TIME + 60)

    assert_equal 300, registrations
    assert_equal 301, @manager.events.length
    original_events.each do |event|
      assert_includes @manager.events, event
    end
  end

  it "records multiple triggers for different todos in the same scheduled minute separately" do
    ReconcileTodo.create(id: 1, description: "第一个", frequency: 1.day, at: "10:00")
    ReconcileTodo.create(id: 2, description: "第二个", frequency: 1.day, at: "10:00")
    _store, ledger = setup_reconcile_sync

    @manager.tick(RECONCILE_BASE_TIME)
    @manager.tick(Time.local(2026, 12, 12, 10, 0, 0))

    assert_equal [1, 2], @events_run.map { |run| run[:id] }
    assert_equal [1, 2], ledger.records.map(&:model_id)
    assert_equal 2, ledger.records.length
    assert_equal 2, ledger.records.map(&:occurrence_key).uniq.length
    assert ledger.records.all?(&:succeeded?)
  end

  it "applies a genuine frequency and parameter update without replaying the old tick" do
    ReconcileTodo.create(
      id: 1, description: "旧周期", payload: "old-params", frequency: 10
    )
    store, ledger = setup_reconcile_sync

    @manager.tick(RECONCILE_BASE_TIME)
    @manager.tick(RECONCILE_BASE_TIME + 1)
    @manager.tick(RECONCILE_BASE_TIME + 11)
    assert_equal 2, @events_run.length
    @events_run.clear

    todo = ReconcileTodo.all.first
    todo.update(frequency: 5, payload: "new-params", description: "新周期")

    # At this tick the old generation is selected together with the sync.
    # Reconciliation replaces it first; the removed stale event must not run.
    @manager.tick(RECONCILE_BASE_TIME + 60)
    advance_seconds(RECONCILE_BASE_TIME + 61, 5)

    assert_equal ["new-params", "new-params"], @events_run.map { |run| run[:payload] }
    assert_equal [RECONCILE_BASE_TIME + 61, RECONCILE_BASE_TIME + 66],
                 @events_run.map { |run| run[:scheduled_at] }
    assert_equal 4, ledger.for_model(1).length
    assert_equal 5, store.related_events[1].events.first.frequency
  end

  it "keeps the existing generation through database failures and reconciles after reconnect" do
    ReconcileTodo.create(
      id: 1, description: "断线前", frequency: 1.day, at: "10:00"
    )
    store, ledger = setup_reconcile_sync

    @manager.tick(RECONCILE_BASE_TIME)
    advance_seconds(RECONCILE_BASE_TIME, 10)
    assert_equal 1, @events_run.length

    ReconcileTodo.fail_next!(2)
    @manager.tick(RECONCILE_BASE_TIME + 60)
    @manager.tick(RECONCILE_BASE_TIME + 120)

    assert_equal 1, @events_run.length
    assert_equal 2, @manager.events.length
    events = database_events(store)
    assert_equal 1, events.length
    assert_same events.first, store.related_events[1].events.first

    ReconcileTodo.all.first.update(description: "重连后")
    @manager.tick(RECONCILE_BASE_TIME + 180)

    assert_equal 1, @events_run.length
    assert_equal "重连后", events.first.job.description
    assert_equal 2, @manager.events.length

    @manager.tick(RECONCILE_NEXT_DAY_TEN)

    assert_equal 2, @events_run.length
    assert_equal "重连后", @events_run.last[:description]
    assert_equal 2, ledger.records.length
    assert ledger.records.all?(&:succeeded?)
  end

  it "preserves the previous schedule when a replacement is invalid" do
    ReconcileTodo.create(
      id: 1, description: "非法时间", frequency: 1.day, at: "10:00"
    )
    store, _ledger = setup_reconcile_sync

    @manager.tick(RECONCILE_BASE_TIME)
    todo = ReconcileTodo.all.first
    todo.update(at: "not-a-time")
    @manager.tick(RECONCILE_BASE_TIME + 60)

    event = store.related_events[1].events.first
    assert_includes @manager.events, event
    assert_equal 10, event.at.hour
    assert_equal 0, event.at.min

    todo.update(at: "11:00")
    @manager.tick(RECONCILE_BASE_TIME + 120)

    new_event = store.related_events[1].events.first
    assert_equal 11, new_event.at.hour
    assert_equal 0, new_event.at.min
  end

  it "stores an independent input snapshot and supports concurrent ledger writes" do
    ledger = Clockwork::DatabaseEvents::TaskLedger.new
    todo = ReconcileTodo.create(description: "原始输入", frequency: 1)

    record = ledger.start(job: todo, scheduled_at: RECONCILE_BASE_TIME)
    todo.update(description: "事后修改")
    assert_equal "原始输入", record.input["description"]
    ledger.finish(record)

    threads = 50.times.map do |index|
      Thread.new do
        concurrent_record = ledger.start(
          job: todo,
          scheduled_at: RECONCILE_BASE_TIME + index,
          occurrence_key: "concurrent-#{index}"
        )
        ledger.finish(concurrent_record)
      end
    end
    threads.each(&:join)

    assert_equal 51, ledger.records.length
    assert_equal 51, ledger.succeeded.length
    assert_equal 1, ledger.find(record.id).id
  end
end
