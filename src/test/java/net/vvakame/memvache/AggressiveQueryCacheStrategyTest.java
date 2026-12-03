package net.vvakame.memvache;

import static org.hamcrest.CoreMatchers.*;
import static org.junit.Assert.*;

import com.google.appengine.api.NamespaceManager;
import com.google.appengine.api.datastore.Entity;
import com.google.appengine.api.datastore.Key;
import com.google.appengine.api.memcache.MemcacheService;
import com.google.apphosting.datastore_bytes.proto2api.DatastoreV3Pb.Query;
import com.google.apphosting.datastore_bytes.proto2api.DatastoreV3Pb.QueryResult;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import net.vvakame.memvache.AggressiveQueryCacheStrategy.Settings;
import org.junit.Test;
import org.slim3.datastore.Datastore;
import org.slim3.datastore.EntityQuery;
import org.slim3.datastore.KindlessQuery;
import org.slim3.memcache.Memcache;
import org.slim3.tester.ControllerTestCase;

/**
 * {@link AggressiveQueryCacheStrategy} のテストケース。
 * @author vvakame
 */
public class AggressiveQueryCacheStrategyTest extends ControllerTestCase {

  MemvacheDelegate memvacheDelegate;

  RpcCounterDelegate countDelegate;

  /**
   * テストケース。
   * @author vvakame
   */
  @Test
  public void queryCache() {
    Datastore.query("hoge").asEntityList().size();

    final Map<String, Integer> countMap = countDelegate.countMap;
    // {memcache@Stats=2, datastore_v3@RunQuery=1, memcache@Get=3, memcache@Set=1}
    assertThat("Queryの回数", countMap.get("datastore_v3@RunQuery"), is(1));

    Datastore.query("hoge").asEntityList().size();

    assertThat("増えてない", countMap.get("datastore_v3@RunQuery"), is(1));
  }

  @Test
  public void queryCacheUsesBytesAndRejectsMalformedValues() throws Exception {
    AggressiveQueryCacheStrategy strategy = new AggressiveQueryCacheStrategy();
    Query query = Query.newBuilder().setApp("test").setKind("hoge").setCount(1000).build();
    QueryResult result = QueryResult.newBuilder().setMoreResults(false).build();
    MemcacheService memcache = MemvacheDelegate.getMemcache();
    String cacheKey = MemcacheKeyUtil.createQueryKey(memcache, query);

    strategy.post_datastore_v3_RunQuery(query, result);

    assertThat(memcache.get(cacheKey), instanceOf(byte[].class));
    Pair<byte[], byte[]> hit = strategy.pre_datastore_v3_RunQuery(query);
    assertThat(QueryResult.parseFrom(hit.response), is(result));

    memcache.put(cacheKey, new byte[] {(byte) 0x80});
    Pair<byte[], byte[]> miss = strategy.pre_datastore_v3_RunQuery(query);
    assertThat(miss.response, nullValue());
    assertThat(Query.parseFrom(miss.request), is(query));
  }

  /**
   * テストケース。
   * @author vvakame
   */
  @Test
  public void expireQueryCache() {
    queryCache();
    final Map<String, Integer> countMap = countDelegate.countMap;
    assertThat(countMap.get("datastore_v3@RunQuery"), is(1));

    Datastore.put(new Entity("hoge"));

    Datastore.query("hoge").asEntityList().size();

    assertThat("増えた", countMap.get("datastore_v3@RunQuery"), is(2));
  }

  /**
   * テストケース。
   * @author vvakame
   */
  @Test
  public void expireQueryCacheByAncester() {
    queryCache();
    final Map<String, Integer> countMap = countDelegate.countMap;
    assertThat(countMap.get("datastore_v3@RunQuery"), is(1));

    {
      Key parent = Datastore.createKey("hoge", 1);
      Key child = Datastore.createKey(parent, "foo", 1000);
      Datastore.put(new Entity(child));
    }
    Datastore.query("hoge").asEntityList().size();
    assertThat("増えてない", countMap.get("datastore_v3@RunQuery"), is(1));

    {
      Key parent = Datastore.createKey("foo", 1);
      Key child = Datastore.createKey(parent, "hoge", 1000);
      Datastore.put(new Entity(child));
    }

    Datastore.query("hoge").asEntityList().size();
    assertThat("増えた", countMap.get("datastore_v3@RunQuery"), is(2));
  }

  /**
   * テストケース。
   * @author vvakame
   */
  @Test
  public void notExpireQueryByOtherNamespace() {
    queryCache();
    final Map<String, Integer> countMap = countDelegate.countMap;
    assertThat(countMap.get("datastore_v3@RunQuery"), is(1));

    NamespaceManager.set("other");
    Datastore.put(new Entity("hoge"));

    NamespaceManager.set(null);

    Datastore.query("hoge").asEntityList().size();
    assertThat("増えない", countMap.get("datastore_v3@RunQuery"), is(1));
  }

  /**
   * テストケース。
   * @author vvakame
   */
  @Test
  public void expireQueryPutMultiKind() {
    Datastore.query("hoge").asEntityList().size();
    Datastore.query("fuga").asEntityList().size();

    final Map<String, Integer> countMap = countDelegate.countMap;
    assertThat(countMap.get("datastore_v3@RunQuery"), is(2));

    List<Entity> entities = new ArrayList<Entity>();
    entities.add(new Entity("hoge"));
    entities.add(new Entity("fuga"));
    entities.add(new Entity("hige"));
    Datastore.put(entities);

    Datastore.query("hoge").asEntityList().size();
    Datastore.query("fuga").asEntityList().size();

    assertThat(countMap.get("datastore_v3@RunQuery"), is(4));
  }

  /**
   * テストケース。
   * @author vvakame
   */
  @Test
  public void ignoreKind() {
    Settings settings = Settings.getInstance();

    settings.ignoreKinds.clear();
    settings.ignoreKinds.add("hoge");

    assertThat(Memcache.statistics().getItemCount(), is(0L));

    Datastore.put(new Entity("hoge"));
    Datastore.query("hoge").asEntityList().size();
    assertThat(Memcache.statistics().getItemCount(), is(0L));

    Datastore.query("fuga").asEntityList().size();
    assertThat(Memcache.statistics().getItemCount(), is(1L));

    settings.ignoreKinds.clear();
  }

  /**
   * テストケース。
   * @author vvakame
   */
  @Test
  public void kindlessAncestorQuery() {
    Entity parent = new Entity("parent", 1);
    Datastore.put(parent);
    for (int i = 1; i <= 2; i++) {
      Entity child = new Entity("child", i, parent.getKey());
      Datastore.put(child);
      for (int j = 1; j <= 2; j++) {
        Entity grandChild = new Entity("grandChild", i * 10 + j, child.getKey());
        Datastore.put(grandChild);
      }
    }
    KindlessQuery query = Datastore.query(parent.getKey());
    assertThat(query.asEntityList().size(), is(7));
  }

  /**
   * テストケース。
   * @author vvakame
   */
  @Test
  public void ancestorQuery() {
    Entity parent = new Entity("parent", 1);
    Datastore.put(parent);
    for (int i = 1; i <= 2; i++) {
      Entity child = new Entity("child", i, parent.getKey());
      Datastore.put(child);
      for (int j = 1; j <= 2; j++) {
        Entity grandChild = new Entity("grandChild", i * 10 + j, child.getKey());
        Datastore.put(grandChild);
      }
    }
    EntityQuery query = Datastore.query("child", parent.getKey());
    assertThat(query.asEntityList().size(), is(2));
  }

  /**
   * テストケース。
   * @author vvakame
   */
  @Test
  public void prefetchSize() {
    for (int i = 1; i <= 2; i++) {
      Entity child = new Entity("kind", i);
      Datastore.put(child);
    }
    EntityQuery query = Datastore.query("kind");
    // query.prefetchSize(1000);
    assertThat(query.asEntityList().size(), is(2));
  }

  @Override
  public void setUp() throws Exception {
    super.setUp();

    // かならず RpcCounterDelegate が最初
    countDelegate = RpcCounterDelegate.install();

    memvacheDelegate =
        MemvacheDelegate.install(
            StrategyBuilder.newBuilder()
                .addStrategy(MemvacheDelegate.DATASTORE_V3, AggressiveQueryCacheStrategy.class)
                .buid());
    // memvacheDelegate.strategies.get().clear();
    // memvacheDelegate.strategies.get().add(new AggressiveQueryCacheStrategy());
  }

  @Override
  public void tearDown() throws Exception {
    memvacheDelegate.uninstall();
    countDelegate.uninstall();

    super.tearDown();
  }
}
