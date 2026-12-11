module Clockwork

  module DatabaseEvents

    # An immutable-at-start record for one actual database-event trigger.
    #
    # The scheduler may reconcile a model while a previous execution is still
    # running.  Keeping the input snapshot and scheduled time on this record
    # lets operators reconcile that execution against the version of the task
    # which started it, even after the database row or live event changes.
    class TaskRecord

      attr_reader :id, :model_id, :model_class, :name, :occurrence_key,
                  :scheduled_at, :started_at, :finished_at, :duration_ms,
                  :status, :input, :error_class, :error_message, :thread_id,
                  :started_monotonic

      def initialize(id:, model_id:, model_class:, name:, occurrence_key:,
                     scheduled_at:, started_at:, started_monotonic:, input:)
        @id = id
        @model_id = model_id
        @model_class = model_class
        @name = name
        @occurrence_key = occurrence_key
        @scheduled_at = scheduled_at
        @started_at = started_at
        @started_monotonic = started_monotonic
        @input = input
        @status = :running
        @finished_at = nil
        @duration_ms = nil
        @error_class = nil
        @error_message = nil
        @thread_id = Thread.current.object_id
      end

      def running?
        @status == :running
      end

      def succeeded?
        @status == :succeeded
      end

      def failed?
        @status == :failed
      end

      def finish!(error: nil, finished_at: Time.now, duration_ms: nil)
        @finished_at = finished_at
        @duration_ms = duration_ms
        if error
          @status = :failed
          @error_class = error.class.name
          @error_message = error.message
        else
          @status = :succeeded
        end
        self
      end

      def to_h
        {
          id: id,
          model_id: model_id,
          model_class: model_class,
          name: name,
          occurrence_key: occurrence_key,
          scheduled_at: scheduled_at,
          started_at: started_at,
          finished_at: finished_at,
          duration_ms: duration_ms,
          status: status,
          input: input,
          error_class: error_class,
          error_message: error_message,
          thread_id: thread_id
        }
      end
    end

  end

end
