$LOAD_PATH.unshift(File.expand_path('../lib', __dir__))
require 'httparty'

# Each partner gets its own cache. Successful GET responses that carry an
# ETag or Last-Modified validator are stored with their parsed body. Later
# requests revalidate them with If-None-Match/If-Modified-Since, and a 304
# Not Modified answer reuses the stored body and parsed object: the body is
# neither downloaded nor parsed again, and the empty 304 body never replaces
# the stored content.
class PartnerApi
  include HTTParty
  base_uri 'https://partner.example.com'
  format :json
  cache HTTParty::Cache.new
end

# First request downloads and parses the body, then stores it.
history = PartnerApi.get('/applications/42/history')
puts history.parsed_response

# When the server answers 304, the response still exposes the original body
# and the object parsed under the original format.
revalidated = PartnerApi.get('/applications/42/history')
puts revalidated.code           # 200, from the stored representation
puts revalidated.body
puts revalidated.parsed_response
