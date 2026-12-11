require 'spec_helper'

RSpec.describe HTTParty::Cache do
  subject(:cache) { described_class.new }

  let(:uri) { 'http://partner.example.com/docs/1' }

  let(:request) do
    HTTParty::Request.new(Net::HTTP::Get, uri, format: :json)
  end

  def build_response(body:, code: '200', headers: {}, parsed: nil)
    raw = Net::HTTPResponse::CODE_TO_OBJ[code].new('1.1', code, body)
    allow(raw).to receive(:body).and_return(body)
    headers.each { |name, value| raw[name] = value }
    parsed_block = parsed.nil? ? -> { body } : -> { parsed }
    HTTParty::Response.new(request, raw, parsed_block, body: body)
  end

  describe '#store and #[]' do
    it 'stores an entry keyed by the full request URI' do
      response = build_response(body: '{"a":1}', headers: { 'etag' => '"v1"' })
      allow(request).to receive(:last_uri).and_return(URI(uri))

      cache.store(request, response)

      expect(cache[uri]).to be_a(HTTParty::Cache::Entry)
      expect(cache.size).to eq(1)
    end

    it 'keeps the parsed object together with the body and validators' do
      parsed = { 'a' => 1 }
      response = build_response(
        body: '{"a":1}',
        headers: { 'etag' => '"v1"', 'last-modified' => 'Wed, 21 Oct 2015 07:28:00 GMT' },
        parsed: parsed
      )
      allow(request).to receive(:last_uri).and_return(URI(uri))

      entry = cache.store(request, response)

      expect(entry.body).to eq('{"a":1}')
      expect(entry.parsed_response).to equal(parsed)
      expect(entry.validators).to eq(
        'etag' => '"v1"',
        'last-modified' => 'Wed, 21 Oct 2015 07:28:00 GMT'
      )
      expect(entry.response).to equal(response)
    end

    it 'returns nil for URIs that were never stored' do
      expect(cache['http://other.example.com/x']).to be_nil
    end
  end

  describe '#apply_conditional_headers' do
    let(:raw_request) { Net::HTTP::Get.new('/docs/1') }

    before do
      response = build_response(
        body: '{"a":1}',
        headers: { 'etag' => '"v1"', 'last-modified' => 'Wed, 21 Oct 2015 07:28:00 GMT' }
      )
      allow(request).to receive(:last_uri).and_return(URI(uri))
      cache.store(request, response)
    end

    it 'copies the stored validators onto the outgoing request' do
      cache.apply_conditional_headers(raw_request, uri)

      expect(raw_request['If-None-Match']).to eq('"v1"')
      expect(raw_request['If-Modified-Since']).to eq('Wed, 21 Oct 2015 07:28:00 GMT')
    end

    it 'does nothing when the URI has no entry' do
      cache.apply_conditional_headers(raw_request, 'http://other.example.com/x')

      expect(raw_request['If-None-Match']).to be_nil
      expect(raw_request['If-Modified-Since']).to be_nil
    end

    it 'never overwrites a validator set by the caller' do
      raw_request['If-None-Match'] = '"caller-value"'

      cache.apply_conditional_headers(raw_request, uri)

      expect(raw_request['If-None-Match']).to eq('"caller-value"')
    end
  end

  describe '#revalidate' do
    it 'refreshes validators from a 304 and keeps the stored representation' do
      response = build_response(body: '{"a":1}', headers: { 'etag' => '"v1"' })
      allow(request).to receive(:last_uri).and_return(URI(uri))
      entry = cache.store(request, response)

      not_modified = Net::HTTPNotModified.new('1.1', '304', '')
      not_modified['etag'] = '"v2"'

      result = cache.revalidate(uri, not_modified)

      expect(result).to equal(entry)
      expect(entry.validators['etag']).to eq('"v2"')
      expect(entry.body).to eq('{"a":1}')
    end

    it 'returns nil when nothing is cached for the URI' do
      not_modified = Net::HTTPNotModified.new('1.1', '304', '')

      expect(cache.revalidate('http://missing.example.com', not_modified)).to be_nil
    end
  end

  describe '#clear' do
    it 'removes every entry' do
      response = build_response(body: '{}', headers: { 'etag' => '"v1"' })
      allow(request).to receive(:last_uri).and_return(URI(uri))
      cache.store(request, response)

      cache.clear

      expect(cache.size).to eq(0)
      expect(cache[uri]).to be_nil
    end
  end

  describe 'cache isolation' do
    it 'keeps two cache instances independent' do
      other_cache = described_class.new
      response = build_response(body: '{}', headers: { 'etag' => '"v1"' })
      allow(request).to receive(:last_uri).and_return(URI(uri))
      cache.store(request, response)

      expect(other_cache[uri]).to be_nil
    end
  end
end
