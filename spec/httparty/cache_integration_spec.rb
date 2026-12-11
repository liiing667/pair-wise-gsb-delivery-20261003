require 'spec_helper'

RSpec.describe HTTParty, '.cache class configuration' do
  let(:url) { 'http://partner.example.com/history/7' }

  def build_partner(cache)
    Class.new do
      include HTTParty
      base_uri 'http://partner.example.com'
      format :json
      cache cache
    end
  end

  it 'revalidates through the class-level cache and returns the stored content on 304' do
    cache = HTTParty::Cache.new
    partner = build_partner(cache)

    stub_request(:get, url)
      .to_return(
        { status: 200, headers: { 'Content-Type' => 'application/json', 'ETag' => '"v1"' },
          body: '{"body":"historical text"}' },
        { status: 304, headers: { 'ETag' => '"v1"' }, body: '' }
      )

    first = partner.get('/history/7')
    second = partner.get('/history/7')

    expect(first.parsed_response).to eq('body' => 'historical text')
    expect(second.body).to eq('{"body":"historical text"}')
    expect(second.parsed_response).to eq('body' => 'historical text')
    expect(a_request(:get, url).with(headers: { 'If-None-Match' => '"v1"' }))
      .to have_been_made.once
  end

  it 'keeps the caches of two partner classes separate' do
    partner_a = build_partner(HTTParty::Cache.new)
    partner_b = build_partner(HTTParty::Cache.new)

    stub_request(:get, url)
      .to_return(
        { status: 200, headers: { 'ETag' => '"a1"' }, body: 'from-a' },
        { status: 200, headers: { 'ETag' => '"b1"' }, body: 'from-b' }
      )

    expect(partner_a.get('/history/7').body).to eq('from-a')
    expect(partner_b.get('/history/7').body).to eq('from-b')

    expect(a_request(:get, url)).to have_been_made.twice
  end
end
