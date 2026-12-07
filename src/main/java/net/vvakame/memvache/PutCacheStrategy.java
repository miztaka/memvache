package net.vvakame.memvache;

import com.google.appengine.api.datastore.Key;
import com.google.appengine.api.memcache.MemcacheService;
import com.google.appengine.repackaged.com.google.storage.onestore.v3_bytes.proto2api.OnestoreEntity.EntityProto;
import com.google.appengine.repackaged.com.google.storage.onestore.v3_bytes.proto2api.OnestoreEntity.Reference;
import com.google.apphosting.datastore_bytes.proto2api.DatastoreV3Pb.CommitResponse;
import com.google.apphosting.datastore_bytes.proto2api.DatastoreV3Pb.DeleteRequest;
import com.google.apphosting.datastore_bytes.proto2api.DatastoreV3Pb.GetRequest;
import com.google.apphosting.datastore_bytes.proto2api.DatastoreV3Pb.GetResponse;
import com.google.apphosting.datastore_bytes.proto2api.DatastoreV3Pb.GetResponse.Entity;
import com.google.apphosting.datastore_bytes.proto2api.DatastoreV3Pb.PutRequest;
import com.google.apphosting.datastore_bytes.proto2api.DatastoreV3Pb.PutResponse;
import com.google.apphosting.datastore_bytes.proto2api.DatastoreV3Pb.Transaction;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.logging.Logger;

/**
 * Entity単位でキャッシュに保存するStrategy.
 * バッチgetのときにアプリから利用される。
 *
 * バッチgetはEG単位でasync呼び出しされるため、
 * GetPutCacheStrategyではmemcache呼び出しが直列化してしまい、パフォーマンスが悪い。
 *
 * そのため、「キャッシュへの保存」のみをApiProxyで実現し、
 * 「キャッシュの利用」は上位のアプリに任せる。
 *
 * @author vvakame
 */
public class PutCacheStrategy extends RpcVisitor {

  private static final Logger logger = Logger.getLogger(PutCacheStrategy.class.getName());

  static final int PRIORITY = QueryKeysOnlyStrategy.PRIORITY + 1000;

  @Override
  public int getPriority() {
    return PRIORITY;
  }

  Map<Long, Map<Key, Entity>> putUnderTx = new HashMap<Long, Map<Key, Entity>>();

  /**
   * Getを行った後の動作として、Memcacheにキャッシュを作成する。
   * @return null
   */
  @Override
  public byte[] post_datastore_v3_Get(GetRequest requestPb, GetResponse responsePb) {

    if (requestPb.getTransaction().hasApp()) {
      // under transaction
      return null;
    }

    // Memcacheに蓄える
    Map<Key, Entity> newMap = new HashMap<Key, Entity>();
    // List<Reference> keys = requestPb.getKeyList();
    List<Entity> entitys = responsePb.getEntityList();

    for (int i = 0; i < entitys.size(); i++) {
      // Key key = PbKeyUtil.toKey(keys.get(i));
      Entity entity = entitys.get(i);
      Key key = null;
      try {
        key = PbKeyUtil.toKey(entity.getEntity().getKey());
      } catch (Exception e) {
        try {
          key = PbKeyUtil.toKey(entity.getKey());
        } catch (Exception e2) {
          logger.severe("Keyの取得に失敗しました。" + entity.toString());
        }
      }
      if (key != null) {
        newMap.put(key, entity);
      }
    }
    MemcacheService memcache = MemvacheDelegate.getMemcache();
    MemcacheKeyUtil.putEntities(memcache, newMap);
    logger.fine("get from datastore size: " + newMap.size());

    return null;
  }

  /**
   * Putを行った後の動作として、Memcacheにキャッシュを作成する。
   */
  @Override
  public byte[] post_datastore_v3_Put(PutRequest requestPb, PutResponse responsePb) {
    Transaction tx = requestPb.getTransaction();
    if (tx.hasApp()) {
      // Tx下の場合はDatastoreに反映されるまで、ローカル変数に結果を保持しておく。
      final long handle = tx.getHandle();
      Map<Key, Entity> newMap = extractCache(requestPb, responsePb);
      if (putUnderTx.containsKey(handle)) {
        Map<Key, Entity> cached = putUnderTx.get(handle);
        cached.putAll(newMap);
      } else {
        putUnderTx.put(handle, newMap);
      }
    } else {
      MemcacheService memcache = MemvacheDelegate.getMemcache();
      Map<Key, Entity> newMap = extractCache(requestPb, responsePb);
      MemcacheKeyUtil.putEntities(memcache, newMap);
      logger.fine("put entity to memcache: size=" + newMap.size());
    }
    return null;
  }

  private Map<Key, Entity> extractCache(PutRequest requestPb, PutResponse responsePb) {
    Map<Key, Entity> newMap = new HashMap<Key, Entity>();
    int size = requestPb.getEntityCount();
    List<EntityProto> entitys = requestPb.getEntityList();
    for (int i = 0; i < size; i++) {
      EntityProto proto = entitys.get(i);
      Reference reference = responsePb.getKey(i);
      Key key = PbKeyUtil.toKey(reference);
      EntityProto cachedProto = proto.toBuilder().setKey(reference).build();
      Entity entity = Entity.newBuilder().setEntity(cachedProto).setKey(reference).build();
      newMap.put(key, entity);
    }
    return newMap;
  }

  /**
   * Deleteを行う前の動作として、とりあえずMemcacheからキャッシュを削除する。
   */
  @Override
  public Pair<byte[], byte[]> pre_datastore_v3_Delete(DeleteRequest requestPb) {
    List<Key> keys = PbKeyUtil.toKeys(requestPb.getKeyList());
    MemcacheService memcache = MemvacheDelegate.getMemcache();
    MemcacheKeyUtil.deleteEntities(memcache, keys);

    return null;
  }

  /**
   * Commitを行った後の動作として、Putした時のキャッシュが存在していればMemcacheにキャッシュを作成する。
   */
  @Override
  public byte[] post_datastore_v3_Commit(Transaction requestPb, CommitResponse responsePb) {
    final long handle = requestPb.getHandle();
    if (putUnderTx.containsKey(handle)) {
      Map<Key, Entity> map = putUnderTx.remove(handle);
      MemcacheKeyUtil.putEntities(MemvacheDelegate.getMemcache(), map);
      return null;
    } else {
      return null;
    }
  }

  /**
   * Rollbackを行った後の動作として、Putした時のキャッシュが存在していればなかった事にする。
   */
  @Override
  public byte[] post_datastore_v3_Rollback(Transaction requestPb, CommitResponse responsePb) {
    final long handle = requestPb.getHandle();
    if (putUnderTx.containsKey(handle)) {
      putUnderTx.remove(handle);
    }
    return null;
  }
}
