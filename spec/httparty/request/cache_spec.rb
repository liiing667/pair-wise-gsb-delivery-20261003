require 'spec_helper'

RSpec.describe HTTParty::Request, 'conditional-request caching' do
  let(:url) { 'http://partner.example.com/applications/42' }
  let(:cache) { HTTParty::Cache.new }

  def request_for(uri = url, **options)
    described_class.new(Net::HTTP::Get, uri, { cache: cache }.merge(options))
  end

  def request_headers
    WebMock::RequestRegistry.instance.requested_signatures.keys.map(&:headers)
  end

  def sent_header?(name)
    request_headers.any? do |headers|
      headers.any? { |key, _| key.casecmp?(name) }
    end
  end

  describe 'the first fetch' do
    before do
      stub_request(:get, url)
        .to_return(
          status: 200,
          headers: { 'Content-Type' => 'application/json', 'ETag' => '"v1"' },
          body: '{"summary":"old conclusion"}'
        )
    end

    it 'stores the response and its parsed object under the request URI' do
      response = request_for(format: :json).perform

      expect(response.code).to eq(200)
      expect(response.parsed_response).to eq('summary' => 'old conclusion')
      expect(cache[url]).not_to be_nil
      expect(cache[url].parsed_response).to eq('summary' => 'old conclusion')
    end

    it 'does not send conditional headers on the first request' do
      request_for.perform

      expect(sent_header?('If-None-Match')).to be(false)
      expect(sent_header?('If-Modified-Since')).to be(false)
    end

    it 'does not cache responses without a validator' do
      stub_request(:get, 'http://partner.example.com/no-validator')
        .to_return(status: 200, body: 'plain', headers: { 'Content-Type' => 'text/plain' })

      described_class.new(
        Net::HTTP::Get,
        'http://partner.example.com/no-validator',
        cache: cache,
        format: :plain
      ).perform

      expect(cache.size).to eq(0)
    end
  end

  describe 'revalidation with a 304' do
    before do
      stub_request(:get, url)
        .to_return(
          { status: 200, headers: { 'Content-Type' => 'application/json', 'ETag' => '"v1"' },
            body: '{"summary":"old conclusion"}' },
          { status: 304, headers: { 'ETag' => '"v1"' }, body: '' }
        )
    end

    it 'sends the stored ETag on the second request' do
      request_for(format: :json).perform
      request_for(format: :json).perform

      expect(a_request(:get, url).with(headers: { 'If-None-Match' => '"v1"' }))
        .to have_been_made.once
    end

    it 'reuses the old body instead of the empty 304 body' do
      request_for(format: :json).perform
      response = request_for(format: :json).perform

      expect(response.code).to eq(200)
      expect(response.body).to eq('{"summary":"old conclusion"}')
      expect(response.parsed_response).to eq('summary' => 'old conclusion')
      expect(response.headers['etag']).to eq('"v1"')
    end

    it 'does not parse the body again for the revalidated response' do
      parse_calls = 0
      parser = lambda do |body, format|
        parse_calls += 1
        HTTParty::Parser.call(body, format)
      end

      request_for(format: :json, parser: parser).perform
      response = request_for(format: :json, parser: parser).perform

      expect(response.parsed_response).to eq('summary' => 'old conclusion')
      expect(parse_calls).to eq(1)
    end

    it 'revalidates with a single conditional request and no second body fetch' do
      request_for(format: :json).perform
      request_for(format: :json).perform

      expect(a_request(:get, url).with(headers: { 'If-None-Match' => '"v1"' }))
        .to have_been_made.once
      expect(a_request(:get, url)).to have_been_made.twice
    end

    it 'uses an updated ETag from the 304 for the next revalidation' do
      stub_request(:get, url)
        .to_return(
          { status: 200, headers: { 'ETag' => '"v1"' }, body: 'payload' },
          { status: 304, headers: { 'ETag' => '"v2"' }, body: '' },
          { status: 304, headers: { 'ETag' => '"v2"' }, body: '' }
        )

      request_for(format: :plain).perform
      request_for(format: :plain).perform
      request_for(format: :plain).perform

      expect(a_request(:get, url).with(headers: { 'If-None-Match' => '"v2"' }))
        .to have_been_made.once
    end

    it 'revalidates with If-Modified-Since when only Last-Modified is present' do
      last_modified = 'Wed, 21 Oct 2015 07:28:00 GMT'
      stub_request(:get, url)
        .to_return(
          { status: 200, headers: { 'Last-Modified' => last_modified }, body: 'payload' },
          { status: 304, headers: { 'Last-Modified' => last_modified }, body: '' }
        )

      request_for(format: :plain).perform
      response = request_for(format: :plain).perform

      expect(a_request(:get, url).with(headers: { 'If-Modified-Since' => last_modified }))
        .to have_been_made.once
      expect(response.body).to eq('payload')
    end
  end

  describe 'a 304 without a cached entry' do
    it 'keeps the existing 304 behavior with an empty body' do
      stub_request(:get, url).to_return(status: 304, body: '')

      response = request_for(format: :json).perform

      expect(response.code).to eq(304)
      expect(response.body).to eq('')
    end
  end

  describe 'format changes between requests' do
    it 'reparses a freshly downloaded body with the new parser' do
      stub_request(:get, url)
        .to_return(
          { status: 200, headers: { 'Content-Type' => 'application/json', 'ETag' => '"v1"' },
            body: '{"summary":"old conclusion"}' },
          { status: 200, headers: { 'Content-Type' => 'application/json', 'ETag' => '"v2"' },
            body: '{"summary":"new conclusion"}' }
        )

      first = request_for(format: :json).perform
      second = request_for(format: :json, parser: ->(body, _) { "parsed:#{body}" }).perform

      expect(first.parsed_response).to eq('summary' => 'old conclusion')
      expect(second.parsed_response).to eq('parsed:{"summary":"new conclusion"}')
    end

    it 'keeps the original parsed object on a 304 even if the parser changed' do
      stub_request(:get, url)
        .to_return(
          { status: 200, headers: { 'Content-Type' => 'application/json', 'ETag' => '"v1"' },
            body: '{"summary":"old conclusion"}' },
          { status: 304, headers: { 'ETag' => '"v1"' }, body: '' }
        )

      request_for(format: :json).perform
      # The second application uses a different parsing contract for the same URL.
      response = request_for(
        format: :plain,
        parser: ->(_body, _) { raise 'must not parse' }
      ).perform

      expect(response.parsed_response).to eq('summary' => 'old conclusion')
      expect(response.body).to eq('{"summary":"old conclusion"}')
    end
  end

  describe 'empty stored bodies' do
    it 'never replaces a stored body with the empty body of a 304' do
      stub_request(:get, url)
        .to_return(
          { status: 200, headers: { 'ETag' => '"v1"' }, body: 'payload' },
          { status: 304, headers: { 'ETag' => '"v1"' }, body: '' }
        )

      request_for(format: :plain).perform
      response = request_for(format: :plain).perform

      expect(response.body).to eq('payload')
    end
  end

  describe 'cache isolation between partners' do
    it 'does not reuse entries from a different cache instance' do
      other_cache = HTTParty::Cache.new
      stub_request(:get, url)
        .to_return(
          { status: 200, headers: { 'ETag' => '"v1"' }, body: 'payload' },
          { status: 200, headers: { 'ETag' => '"v2"' }, body: 'payload-2' }
        )

      request_for(format: :plain, cache: cache).perform
      response = request_for(format: :plain, cache: other_cache).perform

      expect(response.body).to eq('payload-2')
      expect(other_cache[url]).not_to be_nil
      expect(cache[url]).not_to be_nil
    end

    it 'keys entries by the full URI including the query string' do
      stub_request(:get, "#{url}?id=1")
        .to_return(status: 200, headers: { 'ETag' => '"id=1"' }, body: 'id=1')
      stub_request(:get, "#{url}?id=2")
        .to_return(status: 200, headers: { 'ETag' => '"id=2"' }, body: 'id=2')

      one = request_for("#{url}?id=1", format: :plain).perform
      two = request_for("#{url}?id=2", format: :plain).perform

      expect(one.body).to eq('id=1')
      expect(two.body).to eq('id=2')
      expect(cache["#{url}?id=1"].body).to eq('id=1')
      expect(cache["#{url}?id=2"].body).to eq('id=2')
    end
  end

  describe 'non-GET and streamed requests' do
    it 'does not send conditional headers for POST requests' do
      stub_request(:post, url).to_return(status: 200, body: 'ok')

      described_class.new(Net::HTTP::Post, url, cache: cache, body: 'data').perform

      expect(sent_header?('If-None-Match')).to be(false)
      expect(cache[url]).to be_nil
    end

    it 'does not cache GETs consumed through a streaming block' do
      stub_request(:get, url).to_return(
        status: 200, headers: { 'ETag' => '"v1"' }, body: 'chunked'
      )
      chunks = []
      request_for.perform { |fragment| chunks << fragment }

      expect(chunks.join).to include('chunked')
      expect(cache[url]).to be_nil
    end
  end
end
