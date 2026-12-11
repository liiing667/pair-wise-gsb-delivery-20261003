# frozen_string_literal: true

module HTTParty
  # Stores complete, already parsed responses and revalidates them with
  # conditional requests (If-None-Match / If-Modified-Since).
  #
  # A cache entry always keeps the response it was built from together with the
  # body and the parsed object produced for the request that fetched it. When a
  # server answers a revalidation with 304 Not Modified, the stored entry is
  # reused verbatim, so a body that arrived under one parsing contract is never
  # handed to the parser of a different request, and large bodies are neither
  # downloaded nor parsed again.
  #
  # Entries are keyed by the full request URI, which keeps the caches of two
  # partners (separate Cache instances or separate HTTParty classes) from ever
  # being mixed together.
  class Cache
    # Conditional request headers copied from a stored entry's validators.
    CONDITIONAL_HEADERS = {
      'etag' => 'If-None-Match',
      'last-modified' => 'If-Modified-Since'
    }.freeze

    # @return [Hash] the underlying store, keyed by request URI
    attr_reader :store

    # @param store [Hash] object used to keep entries; a plain Hash by default
    def initialize(store = {})
      @store = store
    end

    # @param uri [URI, String] the full request URI, including the query string
    # @return [Entry, nil] the stored entry, or nil when nothing is cached
    def [](uri)
      @store[key_for(uri)]
    end

    # Stores a fresh response together with everything needed to reuse it after
    # a 304 without downloading or parsing its body again.
    #
    # @param request [HTTParty::Request] the request that fetched the response
    # @param response [HTTParty::Response] the response to cache
    # @return [Entry] the stored entry
    def store(request, response)
      entry = Entry.new(
        uri: key_for(request.last_uri),
        response: response,
        body: response.body,
        parsed_response: response.parsed_response,
        validators: validators_from(response)
      )
      @store[entry.uri] = entry
    end

    # Adds the cached entry's validators to the outgoing request so the server
    # can answer with 304 when the representation is unchanged.
    #
    # @param raw_request [Net::HTTPGenericRequest] the request about to be sent
    # @param uri [URI, String] the request URI
    # @return [void]
    def apply_conditional_headers(raw_request, uri)
      entry = self[uri]
      return unless entry

      entry.validators.each do |header_name, value|
        conditional_name = CONDITIONAL_HEADERS[header_name]
        next unless conditional_name
        # Never overwrite a validator the caller set explicitly.
        raw_request[conditional_name] ||= value
      end
    end

    # Refreshes the stored entry's validators from a 304 response. A 304 carries
    # no body, but updated ETag/Last-Modified headers must be used for the next
    # revalidation (RFC 9110, section 15.4.6).
    #
    # @param uri [URI, String] the request URI
    # @param http_response [Net::HTTPResponse] the 304 response
    # @return [Entry, nil] the updated entry, or nil when nothing was cached
    def revalidate(uri, http_response)
      entry = self[uri]
      return unless entry

      entry.validators = entry.validators.merge(validators_from_headers(http_response))
      entry
    end

    # @return [Integer] number of stored entries
    def size
      @store.size
    end

    # Removes every stored entry.
    #
    # @return [void]
    def clear
      @store.clear
    end

    private

    def key_for(uri)
      uri.to_s
    end

    def validators_from(response)
      validators_from_headers(response.response)
    end

    def validators_from_headers(http_response)
      validators = {}
      CONDITIONAL_HEADERS.each_key do |header_name|
        value = http_response[header_name]
        validators[header_name] = value if value && !value.empty?
      end
      validators
    end

    # A single cached representation. Holds the parsed object alongside the raw
    # body so the parser of a later, differently configured request never gets
    # involved when the server confirms the representation is unchanged.
    class Entry
      # @return [String] full request URI the entry is keyed by
      attr_reader :uri
      # @return [HTTParty::Response] the response the entry was built from
      attr_reader :response
      # @return [String, nil] the body as delivered to the caller
      attr_reader :body
      # @return [Object] the result of parsing the body for the original request
      attr_reader :parsed_response
      # @return [Hash] ETag/Last-Modified validators used for revalidation
      attr_accessor :validators

      def initialize(uri:, response:, body:, parsed_response:, validators:)
        @uri = uri
        @response = response
        @body = body
        @parsed_response = parsed_response
        @validators = validators
      end
    end
  end
end
