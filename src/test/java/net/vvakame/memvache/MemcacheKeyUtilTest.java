package net.vvakame.memvache;

import static org.hamcrest.CoreMatchers.*;
import static org.junit.Assert.*;

import com.google.appengine.api.datastore.EntityTranslatorPublic;
import com.google.appengine.api.datastore.Key;
import com.google.apphosting.datastore_bytes.proto2api.DatastoreV3Pb.GetResponse;
import java.util.HashMap;
import java.util.Map;
import org.junit.Test;
import org.slim3.datastore.Datastore;
import org.slim3.tester.AppEngineTestCase;

public class MemcacheKeyUtilTest extends AppEngineTestCase {

  @Test
  public void conv_nullMap() {
    assertThat(MemcacheKeyUtil.conv(null).isEmpty(), is(true));
  }

  @Test
  public void conv_emptyPropertyEntityIsValid() {
    Key key = Datastore.createKey("hoge", 1);
    com.google.appengine.api.datastore.Entity entity =
        new com.google.appengine.api.datastore.Entity(key);
    GetResponse.Entity cached =
        GetResponse.Entity.newBuilder()
            .setEntity(EntityTranslatorPublic.convertToPb(entity))
            .build();

    Map<Key, Object> map = new HashMap<Key, Object>();
    map.put(key, CachedEntity.encode(cached));

    Map<Key, GetResponse.Entity> converted = MemcacheKeyUtil.conv(map);

    assertThat(converted.size(), is(1));
    assertThat(converted.get(key), is(cached));
  }

  @Test
  public void conv_legacyAndMalformedValuesAreMisses() {
    Key legacyKey = Datastore.createKey("hoge", 1);
    Key malformedKey = Datastore.createKey("hoge", 2);
    Map<Key, Object> map = new HashMap<Key, Object>();
    GetResponse.Entity legacyValue = GetResponse.Entity.newBuilder().build();
    map.put(legacyKey, legacyValue);
    map.put(malformedKey, new byte[] {'M', 'V', 'C', 'E', 1, 0});
    map.put(Datastore.createKey("hoge", 3), new byte[] {'M', 'V', 'C', 'E', 2});
    map.put(Datastore.createKey("hoge", 4), new byte[] {1, 2, 3, 4, 1});

    assertThat(MemcacheKeyUtil.conv(map).isEmpty(), is(true));
  }
}
