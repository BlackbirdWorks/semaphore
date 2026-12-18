# OpenFeature Python SDK

Uses `openfeature-provider-ofrep` 0.3.0 with `openfeature-sdk` 0.11.0. The provider talks to the relay over OFREP.

```shell
pip install openfeature-sdk==0.11.0 openfeature-provider-ofrep==0.3.0
```

## The flag

The snippet evaluates this flag. Put it in a flag file of the relay, see [getting started](../relay-proxy/getting-started.md):

```yaml
static_boolean:
  variations: {on: true, off: false}
  defaultRule: {variation: on}
```

## Evaluate a flag

```python
import time

from openfeature import api
from openfeature.contrib.provider.ofrep import OFREPProvider
from openfeature.evaluation_context import EvaluationContext
from openfeature.provider import ProviderStatus

api.set_provider(OFREPProvider("http://localhost:1031"))
client = api.get_client()
while client.get_provider_status() != ProviderStatus.READY:
    time.sleep(0.1)

context = EvaluationContext(targeting_key="user-123", attributes={"plan": "pro"})
details = client.get_boolean_details("static_boolean", False, context)

print(details.value)
api.shutdown()
```

It prints `True`.

## With an API key

Pass a headers factory to the provider.

```python
OFREPProvider("http://localhost:1031", headers_factory=lambda: {"X-API-Key": "<your-api-key>"})
```

A flag set without API keys is public and needs no key, see [public flag sets](../relay-proxy/public-flag-sets.md).

## Good to know

- Evaluate only once the client reports `ProviderStatus.READY`, as the snippet waits for. Before that the SDK answers the default value.
- The provider evaluates one flag per call over OFREP. It sends no bulk request and opens no change stream.
- Caching and `ETag` are for the browser provider, see [client caching](client-caching.md).

Other languages: [OFREP from an SDK](ofrep.md).
