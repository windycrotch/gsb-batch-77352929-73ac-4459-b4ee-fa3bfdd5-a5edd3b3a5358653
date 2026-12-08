connection "hypothesis" {
  plugin = "hypothesis"

  # Get your API token from https://hypothes.is/account/developer (you must be logged in to Hypothesis to view this page)
  # This token is optional. If provided, queries will also return profile and private information.
  # Can also be set with the H_TOKEN environment variable; the connection config takes precedence.
  #token = "6879-35....3df5"

  # API base URL. Defaults to https://hypothes.is.
  # Can also be set with the HYPOTHESIS_API_BASE environment variable; the connection config takes precedence.
  # Point this at a local mock (see mock/) to test without touching the public API.
  #base_url = "http://127.0.0.1:9999"
}
