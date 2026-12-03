Report Type: Finish

You are correct: **Memvache is materially affected**, so I am revising the earlier assessment. The SDK upgrade is a **medium-sized migration**, not a small compatibility fix.

## Confirmed failure

I ran `GroupDaoTest` against SDK 5.2.1 after applying the two previously identified temporary compatibility changes. Both tests failed immediately in Memvache:

```text
NoSuchMethodError: KeyTranslator.createFromPb(
  com.google.storage.onestore.v3.OnestoreEntity$Reference)
```

Call path:

```text
PutCacheStrategy → PbKeyUtil → KeyTranslatorPublic → KeyTranslator
```

SDK 4.0+ changed this method to accept the new byte-safe, shaded proto2 `Reference`. Therefore, the existing Memvache binary can package successfully but fails at runtime on ordinary Datastore writes.

## Scope of the Memvache migration

The bundled fork has approximately:

- **4,369 lines** of Java
- **12 protobuf-sensitive files / 2,601 lines**
- Direct dependencies on removed/changed internals:
  - `com.google.apphosting.api.DatastorePb`
  - `com.google.storage.onestore.v3.OnestoreEntity`
  - `EntityTranslator` and `KeyTranslator`
  - mutable proto APIs such as constructors, `mergeFrom`, `set*`, `add*`, `remove*`, and `clear*`

The new SDK uses immutable proto2 messages under `DatastoreV3Pb` and builder APIs. This is not solvable by import changes alone—the RPC parser and response reconstruction logic must be rewritten.

The production filter actively installs three affected strategies:

1. `ResetDateStrategy`
2. `QueryKeysOnlyStrategy`
3. `PutCacheStrategy`

`GetPutCacheDaoBase` also assumes Memvache stores old `DatastorePb.GetResponse.Entity` objects in Memcache.

The other bundled `DatastoreCacheProxyHook` and `MemcacheProxyHook` appear unused, so they do not need migration unless the fork is kept generally reusable.

## Additional deployment risk

Existing Memcache entries contain old protobuf-backed Java objects. After migration, they may fail deserialization or type casts. The release must **invalidate/version all affected cache entries** rather than allowing old and new formats to coexist.

## Upstream status

I found no compatible Memvache release or branch. The current `0.3.9-p3` fork explicitly targets SDK 3.0.3. Also, Google documents `ApiProxy.setDelegate` as something user code should not use, so even a successful port continues depending on an unsupported internal interception point.
(My decision: I take the risk mentioned above and keep using unsupported internal interception. Google does not turn down this feature)

## Effort estimate

**8–12 engineering days, plus 3–5 days of regression/performance validation.**

Work includes converting RPC parsing and mutation to proto2 builders, updating key/entity translation, changing cached representations, rebuilding the fork, adding focused tests for get/put/delete/query/cursors/transactions, and validating production-like cache behavior.
