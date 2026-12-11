module Clockwork

  module DatabaseEvents

    class Synchronizer

      def self.setup(options={}, &block_to_perform_on_event_trigger)
        model_class = options.fetch(:model) { raise KeyError, ":model must be set to the model class" }
        every = options.fetch(:every) { raise KeyError, ":every must be set to the database sync frequency" }

        ledger = options[:ledger] || TaskLedger.new
        event_store = EventStore.new(
          block_to_perform_on_event_trigger,
          ledger: ledger
        )

        # create event that syncs clockwork events with events coming from database-backed model
        sync_event = Clockwork.manager.every every, "sync_database_events_for_model_#{model_class}" do
          event_store.update(model_class.all)
        end
        sync_event.database_event_store = event_store

        event_store
      end
    end

  end
end
