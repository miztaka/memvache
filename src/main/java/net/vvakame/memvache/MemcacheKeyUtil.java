package net.vvakame.memvache;

import com.google.appengine.api.datastore.Key;
import com.google.appengine.api.datastore.KeyFactory;
import com.google.appengine.api.memcache.MemcacheService;
import com.google.apphosting.datastore_bytes.proto2api.DatastoreV3Pb.GetResponse.Entity;
import com.google.apphosting.datastore_bytes.proto2api.DatastoreV3Pb.Query;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.logging.Logger;

public class MemcacheKeyUtil {

  static final Logger logger = Logger.getLogger(MemcacheKeyUtil.class.getName());
  static final String ENTITY_KEY_PREFIX = "memvache:entity:v2:";

  public static String createKindKey(StringBuilder builder, String namespace, String kind) {
    builder.append(namespace).append("@");
    builder.append(kind);

    return builder.toString();
  }

  public static String createKindKey(StringBuilder builder, Query requestPb) {
    final String kind = requestPb.getKind();
    final String namespace = requestPb.getNameSpace();

    return createKindKey(builder, namespace, kind);
  }

  public static String createQueryKey(MemcacheService memcache, Query requestPb) {
    StringBuilder builder = new StringBuilder();
    createKindKey(builder, requestPb);

    final long counter;
    {
      Object obj = memcache.get(builder.toString());
      if (obj == null) {
        counter = 0;
      } else {
        counter = (Long) obj;
      }
    }
    builder.append("@").append(requestPb.hashCode());
    builder.append("@").append(counter);

    return builder.toString();
  }

  public static String createEntityKey(Key key) {
    return ENTITY_KEY_PREFIX + KeyFactory.keyToString(key);
  }

  public static Map<Key, Entity> getEntities(MemcacheService memcache, Collection<Key> keys) {
    Map<String, Key> cacheKeys = new LinkedHashMap<String, Key>(keys.size());
    for (Key key : keys) {
      cacheKeys.put(createEntityKey(key), key);
    }

    Map<String, Object> cached = memcache.getAll(cacheKeys.keySet());
    Map<Key, Entity> entities = new HashMap<Key, Entity>();
    if (cached == null) {
      logger.severe("cached entity map is null.");
      return entities;
    }
    cached.forEach(
        (cacheKey, cacheValue) -> {
          Key key = cacheKeys.get(cacheKey);
          Entity entity = CachedEntity.decode(cacheValue);
          if (key == null || entity == null || !entity.hasEntity()) {
            logger.warning(
                "Ignoring incompatible cached entity. " + cacheKey + " cachedValue:" + cacheValue);
            memcache.delete(cacheKey);
          } else {
            entities.put(key, entity);
          }
        });
    return entities;
  }

  public static void putEntities(MemcacheService memcache, Map<Key, Entity> entities) {
    Map<String, byte[]> encoded = new HashMap<String, byte[]>(entities.size());
    for (Map.Entry<Key, Entity> entry : entities.entrySet()) {
      Entity entity = entry.getValue();
      if (entity == null || !entity.hasEntity()) {
        continue;
      }
      encoded.put(createEntityKey(entry.getKey()), CachedEntity.encode(entity));
    }
    if (!encoded.isEmpty()) {
      memcache.putAll(encoded);
    }
  }

  public static void deleteEntities(MemcacheService memcache, Collection<Key> keys) {
    memcache.deleteAll(keys.stream().map(k -> createEntityKey(k)).toList());
  }
}
