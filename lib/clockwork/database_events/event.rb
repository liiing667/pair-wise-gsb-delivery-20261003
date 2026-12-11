module Clockwork

  module DatabaseEvents

    class Event < Clockwork::Event

      attr_accessor :event_store, :model_attributes

      def initialize(manager, period, job, block, event_store, model_attributes, options={})
        super(manager, period, job, block, options)
        @event_store = event_store
        @event_store.register(self, job)
        @model_attributes = model_attributes
      end

      def name
        (job_has_name? && job.name) ? job.name : "#{job.class}:#{job.id}"
      end

      def job_has_name?
        job.respond_to?(:name)
      end

      def to_s
        name
      end

      def frequency
        @period
      end

      def refresh_model!(model, attributes)
        self.job = model
        @model_attributes = attributes

        if model.respond_to?(:if?)
          @if = ->(time) { model.if?(time) }
        else
          @if = nil
        end
      end

      def run_now?(t)
        return false unless super

        # The ledger remembers a wall-clock occurrence across an in-place or
        # replacement reconciliation.  This prevents a re-registered group
        # from claiming the same scheduled minute after the old generation ran.
        !event_store.ledger.occurrence_seen?(occurrence_key(t))
      end

      def occurrence_key(t)
        scheduled_time = convert_timezone(t)
        at = @at

        if at
          spec = [at.wday, at.hour, at.min].join(',')
          slot = [scheduled_time.year, scheduled_time.month,
                  scheduled_time.day, scheduled_time.hour,
                  scheduled_time.min].join(',')
          "at:#{job&.id}:#{spec}:#{slot}"
        else
          "period:#{job&.id}:#{@period}:#{scheduled_time.to_i}"
        end
      end
    end

  end
end
