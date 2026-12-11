require_relative './event_collection'
require_relative './task_ledger'

# How EventStore and Clockwork manager events are kept in sync...
#
# The normal Clockwork::Manager is responsible for keeping track of
# Clockwork events, and ensuring they are scheduled at the correct time.
# It has an @events array for this purpose.

# For keeping track of Database-backed events though, we need to keep
# track of more information about the events, e.g. the block which should
# be triggered when they are run, which model the event comes from, the
# model ID it relates to etc. Therefore, we devised a separate mechanism
# for keeping track of these database-backed events: the per-model EventStore.

# Having two classes responsible for keeping track of events though leads to
# a slight quirk, in that these two have to be kept in sync. The way this is
# done is by letting the EventStore largely defer to the Clockwork Manager.

# 1. When the EventStore wishes to recreate events:
#   - it asks the Clockwork.manager to do this for it
#   - by calling Clockwork.manager.every

# 2. When the DatabaseEvents::Manager creates events (via its #register)
#   - it creates a new DatabaseEvents::Event
#   - DatabaseEvents::Event#initialize registers it with the EventStore
module Clockwork

  module DatabaseEvents

    class EventStore

      attr_reader :related_events, :ledger

      def initialize(block_to_perform_on_event_trigger, ledger: TaskLedger.new)
        @related_events = {}
        @block_to_perform_on_event_trigger = block_to_perform_on_event_trigger
        @ledger = ledger
      end

      # DatabaseEvents::Manager#register creates a new DatabaseEvents::Event, whose
      # #initialize method registers the new database event with the EventStore by
      # calling this method.
      def register(event, model)
        related_events_for(model.id).add(event)
      end

      def update(current_model_objects)
        current_ids = current_model_objects.collect(&:id)
        unregister_all_except(current_model_objects)

        current_model_objects.each do |model|
          if registered?(model)
            reconcile_registered_model(model)
          else
            register_with_manager(model)
          end
        end
      end

      def unregister_all_except(model_objects)
        ids = model_objects.collect(&:id)
        (@related_events.keys - ids).each { |id| unregister(id) }
      end

      private

      def reconcile_registered_model(model)
        collection = related_events_for(model.id)
        attributes = self.class.attributes_for(model)
        signature = schedule_signature(model)

        if collection.schedule_signature != signature
          replace_registered_model(model, collection, attributes, signature)
        elsif collection.model_attributes != attributes
          # Description/business-parameter changes do not require a new
          # scheduler generation.  Update the live events and preserve their
          # last-run state so the current schedule slot is not replayed.
          collection.update_model(model, attributes, signature)
        end
      end

      def replace_registered_model(model, collection, attributes, signature)
        # Validate the complete new schedule before removing the old group.
        # A malformed replacement therefore leaves the previous schedule live.
        validate_schedule!(model)

        old_events = collection.events.dup
        unregister(model.id)
        register_with_manager(model, attributes, signature)
        carry_last_state(old_events, related_events_for(model.id).events)
      end

      def registered?(model)
        collection = @related_events[model.id]
        !collection.nil? && collection.present?
      end

      def related_events_for(id)
        related_events[id] ||= EventCollection.new
      end

      def unregister(id)
        related_events_for(id).unregister
        related_events.delete(id)
      end

      # When re-creating events, the Clockwork.manager must be used to
      # create them, as it is ultimately responsible for ensuring that
      # the events actually get run when they should. We call its #every
      # method, which will result in DatabaseEvent::Manager#register being
      # called, which creates a new DatabaseEvent::Event, which will be
      # registered with the EventStore on #initialize.
      def register_with_manager(model, attributes = nil, signature = nil)
        attributes ||= self.class.attributes_for(model)
        signature ||= schedule_signature(model)

        Clockwork.manager.
          every(model.frequency, model, options(model, attributes),
                &wrap_trigger_block)

        related_events_for(model.id).set_metadata(attributes, signature)
      end

      def wrap_trigger_block
        user_block = @block_to_perform_on_event_trigger
        ledger = @ledger

        ->(job, scheduled_at) do
          event = Clockwork::Event.current
          occurrence_key =
            if event.respond_to?(:occurrence_key)
              event.occurrence_key(scheduled_at)
            end

          record = ledger.start(
            job: job,
            scheduled_at: scheduled_at,
            occurrence_key: occurrence_key
          )

          begin
            result = user_block.call(job, scheduled_at)
            ledger.finish(record)
            result
          rescue => error
            ledger.finish(record, error: error)
            raise
          end
        end
      end

      def options(model, attributes)
        options = {
          :from_database => true,
          :synchronizer => self,
          :ignored_attributes => [],
          :model_attributes => attributes,
        }

        options[:at] = at_strings_for(model) if model.respond_to?(:at)
        options[:if] = ->(time) { model.if?(time) } if model.respond_to?(:if?)
        options[:tz] = model.tz if model.respond_to?(:tz)
        options[:ignored_attributes] = model.ignored_attributes if model.respond_to?(:ignored_attributes)
        options[:skip_first_run] = model.skip_first_run if model.respond_to?(:skip_first_run)

        options
      end

      def at_strings_for(model)
        return nil unless model.respond_to?(:at)
        return nil if model.at.to_s.empty?

        model.at.split(',').map(&:strip)
      end

      def schedule_signature(model)
        {
          :frequency => model.frequency,
          :at => at_strings_for(model),
          :tz => model.respond_to?(:tz) ? model.tz : nil,
          :if? => model.respond_to?(:if?),
          :skip_first_run => model.respond_to?(:skip_first_run) ? model.skip_first_run : nil,
          :ignored_attributes => model.respond_to?(:ignored_attributes) ? model.ignored_attributes : [],
        }
      end

      def validate_schedule!(model)
        Array(at_strings_for(model)).each do |at|
          Clockwork::At.parse(at)
        end

        if model.respond_to?(:frequency) && model.frequency.nil?
          raise ArgumentError, "database event #{model.id.inspect} has no frequency"
        end
      end

      # Preserve the scheduling position of the previous generation when a
      # genuine schedule change requires new Clockwork events.  The new event
      # still uses the new period/at value, but is not treated as having never
      # run and therefore does not immediately replay the old occurrence.
      def carry_last_state(old_events, new_events)
        return if old_events.empty? || new_events.empty?

        if old_events.length == new_events.length
          old_events.zip(new_events).each do |old_event, new_event|
            new_event.last = old_event.last if old_event.last
          end
        else
          new_events.each do |new_event|
            old_event = old_events.find { |event| event.at == new_event.at } || old_events.first
            new_event.last = old_event.last if old_event&.last
          end
        end
      end

      def self.attributes_for(model)
        ignored_attributes = model.ignored_attributes if model.respond_to?(:ignored_attributes)
        ignored_attributes ||= []
        ignored_keys = ignored_attributes.map(&:to_sym)

        model.attributes.select do |key, _|
          not ignored_keys.include?(key.to_sym)
        end
      end

    end

  end

end
