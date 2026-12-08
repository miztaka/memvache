package net.vvakame.memvache;

import static org.hamcrest.CoreMatchers.*;
import static org.junit.Assert.*;

import com.google.appengine.api.datastore.EntityTranslatorPublic;
import com.google.appengine.api.datastore.Key;
import com.google.appengine.api.datastore.KeyFactory;
import com.google.appengine.api.memcache.MemcacheService;
import com.google.appengine.api.memcache.MemcacheServiceFactory;
import com.google.apphosting.datastore_bytes.proto2api.DatastoreV3Pb.GetResponse;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import org.junit.Test;
import org.slim3.datastore.Datastore;
import org.slim3.tester.AppEngineTestCase;

public class MemcacheKeyUtilTest extends AppEngineTestCase {

  @Test
  public void createEntityKey_usesV2PrefixAndEncodedKey() {
    Key key = Datastore.createKey("hoge", 1);

    assertThat(
        MemcacheKeyUtil.createEntityKey(key),
        is("memvache:entity:v2:" + KeyFactory.keyToString(key)));
  }

  @Test
  public void putAndGetEntities_useVersionedKeyAndRawProtobufValue() throws Exception {
    Key key = Datastore.createKey("hoge", 1);
    GetResponse.Entity entity = createEntity(key);
    Map<Key, GetResponse.Entity> entities = new HashMap<Key, GetResponse.Entity>();
    entities.put(key, entity);
    MemcacheService memcache = MemcacheServiceFactory.getMemcacheService();

    MemcacheKeyUtil.putEntities(memcache, entities);

    Object cached = memcache.get(MemcacheKeyUtil.createEntityKey(key));
    assertThat(cached, instanceOf(byte[].class));
    assertThat((byte[]) cached, is(entity.toByteArray()));
    GetResponse.Entity decoded = MemcacheKeyUtil.getEntities(memcache, Arrays.asList(key)).get(key);
    assertThat(decoded, is(entity));
    assertThat(decoded.hasEntity(), is(true));
    assertThat(decoded.getEntity().getKey(), is(entity.getEntity().getKey()));
    assertThat(memcache.get(key), nullValue());
  }

  @Test
  public void putEntities_doesNotCacheKeyOnlyEntries() {
    Key key = Datastore.createKey("hoge", 1);
    GetResponse.Entity keyOnly =
        GetResponse.Entity.newBuilder().setKey(createEntity(key).getEntity().getKey()).build();
    Map<Key, GetResponse.Entity> entities = new HashMap<Key, GetResponse.Entity>();
    entities.put(key, keyOnly);
    MemcacheService memcache = MemcacheServiceFactory.getMemcacheService();

    MemcacheKeyUtil.putEntities(memcache, entities);

    assertThat(memcache.get(MemcacheKeyUtil.createEntityKey(key)), nullValue());
  }

  @Test
  public void getEntities_legacyAndMalformedValuesAreMisses() {
    Key legacyKey = Datastore.createKey("hoge", 1);
    Key malformedKey = Datastore.createKey("hoge", 2);
    MemcacheService memcache = MemcacheServiceFactory.getMemcacheService();
    memcache.put(legacyKey, createEntity(legacyKey));
    memcache.put(MemcacheKeyUtil.createEntityKey(malformedKey), new byte[] {1, 2, 3, 4});

    Map<Key, GetResponse.Entity> cached =
        MemcacheKeyUtil.getEntities(memcache, Arrays.asList(legacyKey, malformedKey));

    assertThat(cached.isEmpty(), is(true));
    assertThat(memcache.get(legacyKey), instanceOf(GetResponse.Entity.class));
    assertThat(memcache.get(MemcacheKeyUtil.createEntityKey(malformedKey)), nullValue());
  }

  @Test
  public void deleteEntities_deletesVersionedKeyOnly() {
    Key key = Datastore.createKey("hoge", 1);
    MemcacheService memcache = MemcacheServiceFactory.getMemcacheService();
    memcache.put(key, "legacy");
    memcache.put(MemcacheKeyUtil.createEntityKey(key), "current");

    MemcacheKeyUtil.deleteEntities(memcache, Arrays.asList(key));

    assertThat(memcache.get(MemcacheKeyUtil.createEntityKey(key)), nullValue());
    assertThat(memcache.get(key), is((Object) "legacy"));
  }

  private GetResponse.Entity createEntity(Key key) {
    com.google.appengine.api.datastore.Entity entity =
        new com.google.appengine.api.datastore.Entity(key);
    return GetResponse.Entity.newBuilder()
        .setEntity(EntityTranslatorPublic.convertToPb(entity))
        .build();
  }
}
