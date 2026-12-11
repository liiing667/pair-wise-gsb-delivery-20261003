module Clockwork
  module DatabaseEvents
    class EventCollection

      def initialize(manager=Clockwork.manager)
        @events = []
        @manager = manager
        @model_attributes = {}
        @schedule_signature = nil
      end

      def add(event)
        @events << event
      end

      attr_reader :events, :model_attributes, :schedule_signature

      def empty?
        @events.empty?
      end

      def present?
        !empty?
      end

      def set_metadata(attributes, signature)
        @model_attributes = attributes
        @schedule_signature = signature
      end

      # Business-only changes can be applied to the live event group without
      # tearing down Clockwork events and resetting their schedule state.
      def update_model(model, attributes, signature)
        @model_attributes = attributes
        @schedule_signature = signature
        @events.each do |event|
          event.refresh_model!(model, attributes) if event.respond_to?(:refresh_model!)
        end
      end

      def has_changed?(model)
        return true if event.nil?

        ignored_attributes = model.ignored_attributes if model.respond_to?(:ignored_attributes)
        ignored_attributes ||= []

        model_attributes = model.attributes.select do |k, _|
          not ignored_attributes.include?(k.to_sym)
        end

        event.model_attributes != model_attributes
      end

      def unregister
        events.each{|e| manager.unregister(e) }
        events.clear
      end

      private

      attr_reader :manager

      # All events in the same collection (for a model instance) are equivalent
      # so we can use any of them. Only their @at variable will be different,
      # but we don't care about that here.
      def event
        events.first
      end
    end
  end
end
