package net.vvakame.memvache;

import com.google.appengine.repackaged.com.google.protobuf.InvalidProtocolBufferException;
import com.google.apphosting.datastore_bytes.proto2api.DatastoreV3Pb.GetResponse.Entity;
import java.util.logging.Logger;

/** Encodes cached datastore entities without Java-serializing SDK protobuf classes. */
public final class CachedEntity {

  static final Logger logger = Logger.getLogger(CachedEntity.class.getName());

  private CachedEntity() {}

  public static byte[] encode(Entity entity) {
    if (entity == null) {
      throw new IllegalArgumentException("entity must not be null");
    }
    return entity.toByteArray();
  }

  /** Returns the entity, or {@code null} when the value is incompatible or malformed. */
  public static Entity decode(Object value) {
    if (!(value instanceof byte[])) {
      return null;
    }
    try {
      return Entity.parseFrom((byte[]) value);
    } catch (InvalidProtocolBufferException e) {
      logger.warning("Entity.parseFrom failed: " + e.getMessage());
      return null;
    }
  }
}
