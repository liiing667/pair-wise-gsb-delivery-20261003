require 'thread'

require_relative 'task_record'

module Clockwork

  module DatabaseEvents

    # Thread-safe in-memory reconciliation ledger for database-backed triggers.
    #
    # The ledger has two jobs:
    #   1. Retain one record per actual invocation, including a snapshot of the
    #      model input used when that invocation started.
    #   2. Remember wall-clock occurrence keys so replacing an event group after
    #      a sync cannot make the same scheduled occurrence run a second time.
    class TaskLedger

      attr_reader :records

      def initialize
        @mutex = Mutex.new
        @records = []
        @occurrences = {}
        @next_id = 1
      end

      def start(job:, scheduled_at: nil, occurrence_key: nil, input: nil)
        snapshot = input || snapshot_attributes(job)
        record = nil

        @mutex.synchronize do
          id = @next_id
          @next_id += 1

          record = TaskRecord.new(
            id: id,
            model_id: model_id(job),
            model_class: job.class.name,
            name: task_name(job),
            occurrence_key: occurrence_key,
            scheduled_at: scheduled_at,
            started_at: Time.now,
            started_monotonic: monotonic_time,
            input: snapshot
          )

          @records << record
          @occurrences[occurrence_key] = record.id if occurrence_key
        end

        record
      end

      def finish(record, error: nil)
        duration_ms = ((monotonic_time - record.started_monotonic) * 1000).round
        record.finish!(error: error, duration_ms: duration_ms)
        record
      end

      def find(id)
        @mutex.synchronize { @records.find { |record| record.id == id } }
      end

      def for_model(model_id)
        @mutex.synchronize { @records.select { |record| record.model_id == model_id } }
      end

      def running
        @mutex.synchronize { @records.select(&:running?) }
      end

      def succeeded
        @mutex.synchronize { @records.select(&:succeeded?) }
      end

      def failed
        @mutex.synchronize { @records.select(&:failed?) }
      end

      def occurrence_seen?(key)
        return false if key.nil?

        @mutex.synchronize { @occurrences.key?(key) }
      end

      def occurrence_record(key)
        return nil if key.nil?

        record_id = @mutex.synchronize { @occurrences[key] }
        find(record_id)
      end

      def clear!
        @mutex.synchronize do
          @records.clear
          @occurrences.clear
          @next_id = 1
        end
      end

      private

      def monotonic_time
        Process.clock_gettime(Process::CLOCK_MONOTONIC)
      end

      def model_id(job)
        job.respond_to?(:id) ? job.id : nil
      end

      def task_name(job)
        if job.respond_to?(:name)
          job.name
        else
          job.class.name
        end
      rescue StandardError
        job.class.name
      end

      def snapshot_attributes(job)
        return nil unless job.respond_to?(:attributes)

        deep_copy(job.attributes)
      end

      def deep_copy(value)
        case value
        when Hash
          value.each_with_object({}) do |(key, item), copy|
            copy[key] = deep_copy(item)
          end
        when Array
          value.map { |item| deep_copy(item) }
        when String
          value.dup
        else
          value
        end
      end
    end

  end

end
