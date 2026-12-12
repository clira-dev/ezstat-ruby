Gem::Specification.new do |spec|
  spec.name          = 'ezstat'
  spec.version       = '0.4.1'
  spec.authors       = ['SOLO Labs']
  spec.email         = ['hello@ezstat.dev']

  spec.summary       = 'Simple stat tracking for your Ruby apps'
  spec.description   = 'A minimal Ruby SDK for tracking stats with EzStat'
  spec.homepage      = 'https://ezstat.dev'
  spec.license       = 'MIT'

  spec.required_ruby_version = '>= 2.5.0'

  spec.files         = ['lib/ezstat.rb', 'README.md']
  spec.require_paths = ['lib']

  spec.metadata['homepage_uri'] = spec.homepage
  spec.metadata['source_code_uri'] = 'https://github.com/clira-dev/ezstat-ruby'
end
