package net.vvakame.memvache;

import com.google.appengine.repackaged.com.google.protobuf.InvalidProtocolBufferException;
import com.google.apphosting.datastore_bytes.proto2api.DatastoreV3Pb.GetResponse.Entity;
import java.util.Arrays;

/** Encodes cached datastore entities without Java-serializing SDK protobuf classes. */
public final class CachedEntity {

  private static final byte[] HEADER = {'M', 'V', 'C', 'E', 1};

  private CachedEntity() {}

  public static byte[] encode(Entity entity) {
    if (entity == null) {
      throw new IllegalArgumentException("entity must not be null");
    }
    byte[] entityBytes = entity.toByteArray();
    byte[] encoded = Arrays.copyOf(HEADER, HEADER.length + entityBytes.length);
    System.arraycopy(entityBytes, 0, encoded, HEADER.length, entityBytes.length);
    return encoded;
  }

  /** Returns the entity, or {@code null} when the value is legacy, incompatible, or malformed. */
  public static Entity decode(Object value) {
    if (!(value instanceof byte[])) {
      return null;
    }
    byte[] encoded = (byte[]) value;
    if (encoded.length <= HEADER.length) {
      return null;
    }
    for (int i = 0; i < HEADER.length; i++) {
      if (encoded[i] != HEADER[i]) {
        return null;
      }
    }
    try {
      return Entity.parseFrom(Arrays.copyOfRange(encoded, HEADER.length, encoded.length));
    } catch (InvalidProtocolBufferException e) {
      return null;
    }
  }
}
