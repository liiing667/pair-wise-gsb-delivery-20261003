module Clockwork
  class Event
    attr_accessor :job, :last
    attr_accessor :at, :database_event_store

    def self.current
      Thread.current[:clockwork_current_event]
    end

    def initialize(manager, period, job, block, options={})
      validate_if_option(options[:if])
      @manager = manager
      @period = period
      @job = job
      @at = At.parse(options[:at])
      @block = block
      @if = options[:if]
      @thread = options.fetch(:thread, @manager.config[:thread])
      @timezone = options.fetch(:tz, @manager.config[:tz])
      @skip_first_run = options[:skip_first_run]
      @last = @skip_first_run ? convert_timezone(Time.now) : nil
    end

    def convert_timezone(t)
      @timezone ? t.in_time_zone(@timezone) : t
    end

    def run_now?(t)
      t = convert_timezone(t)
      return false unless elapsed_ready?(t)
      return false unless run_at?(t)
      return false unless run_if?(t)
      true
    end

    def thread?
      @thread
    end

    def run(t)
      @manager.log "Triggering '#{self}'"
      scheduled_at = convert_timezone(t)
      execution_job = @job
      @last = scheduled_at
      if thread?
        if @manager.thread_available?
          thread = Thread.new do
            execute(execution_job, scheduled_at)
          end
          thread['creator'] = @manager
        else
          @manager.log_error "Threads exhausted; skipping #{self}"
        end
      else
        execute(execution_job, scheduled_at)
      end
    end

    def to_s
      job.to_s
    end

    private
    def execute(job = @job, scheduled_at = @last)
      start = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      error = nil
      previous_current_event = Thread.current[:clockwork_current_event]
      Thread.current[:clockwork_current_event] = self

      @block.call(job, scheduled_at)
    rescue => e
      error = e
      @manager.log_error e
      @manager.handle_error e
    ensure
      Thread.current[:clockwork_current_event] = previous_current_event
      finish = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      duration = ((finish - start) * 1000).round # milliseconds

      @manager.log "Finished '#{self}' duration_ms=#{duration} error=#{error.inspect}"
    end

    def elapsed_ready?(t)
      # We only need to calculate this if the period is >= 1 day. The UTC offset check only makes sense
      # for periods >= 1.day since these are the shortest period where increasing the date by a day, may not
      # exactly match the exact elapsed time.
      change_in_utc_offset = if @period >= 1.day
        t.utc_offset - (t - @period).utc_offset
      else
        0
      end
      @last.nil? || (t - @last.to_i).to_i >= (@period - change_in_utc_offset)
    end

    def run_at?(t)
      @at.nil? || @at.ready?(t)
    end

    def run_if?(t)
      @if.nil? || @if.call(t)
    end

    def validate_if_option(if_option)
      if if_option && !if_option.respond_to?(:call)
        raise ArgumentError.new(':if expects a callable object, but #{if_option} does not respond to call')
      end
    end
  end
end
