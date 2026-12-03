package net.vvakame.memvache;

import com.google.appengine.api.datastore.Key;
import com.google.appengine.api.memcache.MemcacheService;
import com.google.apphosting.datastore_bytes.proto2api.DatastoreV3Pb.GetResponse.Entity;
import com.google.apphosting.datastore_bytes.proto2api.DatastoreV3Pb.Query;
import java.util.HashMap;
import java.util.Map;
import java.util.logging.Logger;

class MemcacheKeyUtil {

  static final Logger logger = Logger.getLogger(MemcacheKeyUtil.class.getName());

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

  public static Map<Key, Entity> conv(Map<Key, Object> map) {
    Map<Key, Entity> newMap = new HashMap<Key, Entity>();
    if (map == null) {
      logger.severe("cached entity map is null.");
      return newMap;
    }
    for (Map.Entry<Key, Object> entry : map.entrySet()) {
      Entity entity = CachedEntity.decode(entry.getValue());
      if (entity == null || !entity.hasEntity()) {
        logger.fine("Ignoring incompatible cached entity. " + entry.getKey());
      } else {
        newMap.put(entry.getKey(), entity);
      }
    }
    return newMap;
  }

  public static Map<Key, byte[]> encode(Map<Key, Entity> map) {
    Map<Key, byte[]> encoded = new HashMap<Key, byte[]>(map.size());
    for (Map.Entry<Key, Entity> entry : map.entrySet()) {
      encoded.put(entry.getKey(), CachedEntity.encode(entry.getValue()));
    }
    return encoded;
  }
}
