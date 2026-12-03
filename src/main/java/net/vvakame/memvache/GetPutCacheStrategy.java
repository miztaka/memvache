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
import org.apache.commons.codec.digest.DigestUtils;

/**
 * "Datastore への 単一 Entity の Get & Put の置き換え" を実装するクラス。<br>
 * EntityがPutされる時は全てMemcacheに保持してDatastoreへ。<br>
 * EntityがGetされる時はTx有りの時は素通し、それ以外の時はMemcacheを参照して無ければDatastoreへ。
 * @author vvakame
 */
public class GetPutCacheStrategy extends RpcVisitor {

  private static final Logger logger = Logger.getLogger(GetPutCacheStrategy.class.getName());

  static final int PRIORITY = QueryKeysOnlyStrategy.PRIORITY + 1000;

  @Override
  public int getPriority() {
    return PRIORITY;
  }

  /** オリジナルのリクエストが要求しているKeyの一覧, リクエスト毎 */
  // Map<GetRequest, List<Key>> requestKeysMap = new HashMap<GetRequest, List<Key>>();
  Map<String, List<Key>> requestKeysMap = new HashMap<String, List<Key>>();

  /** Memcacheが持っていたEntityのキャッシュ, リクエスト毎 */
  // Map<GetRequest, Map<Key, Entity>> dataMap = new HashMap<GetRequest, Map<Key, Entity>>();
  Map<String, Map<Key, Entity>> dataMap = new HashMap<String, Map<Key, Entity>>();

  /** 同一操作を行ったカウント数, リクエスト毎 */
  // Map<GetRequest, Integer> requestCountMap = new HashMap<GetRequest, Integer>();

  Map<Long, Map<Key, Entity>> putUnderTx = new HashMap<Long, Map<Key, Entity>>();

  /**
   * Getを行う前の動作として、Memcacheから解決できる要素について処理を行う。<br>
   * Memcacheからの不足分のみでリクエストを再構成する。<br>
   * もし、Tx下であったら全てを素通しする。<br>
   * @return 何も処理をしなかった場合 null を返す。キャッシュから全て済ませた場合は {@link Pair} のFirst。requestPbを再構成した時は {@link Pair} のSecond。
   */
  @Override
  public Pair<byte[], byte[]> pre_datastore_v3_Get(GetRequest requestPb) {
    logger.fine("pre_datastore_v3_Get: " + Thread.currentThread().getId() + " " + this);
    if (requestPb.getTransaction().hasApp()) {
      // under transaction
      // 操作するEGに対してマークを付けさせるためにDatastoreに素通しする必要がある。
      return null;
    }

    List<Key> requestKeys = PbKeyUtil.toKeys(requestPb.getKeyList());
    Map<Key, Entity> data = new HashMap<Key, Entity>();

    // Memcacheにあるものはキャッシュで済ませる
    {
      final MemcacheService memcache = MemvacheDelegate.getMemcache();
      Map<Key, Object> all = memcache.getAll(requestKeys); // 存在しなかった場合Keyごと無い
      if (all == null) {
        logger.severe("memcache#getAll returns null. continue.");
        all = new HashMap<Key, Object>();
      }
      data.putAll(MemcacheKeyUtil.conv(all));
    }

    // もし全部取れた場合は Get動作を行わず結果を構成して返す。
    if (requestKeys.size() == data.size()) {
      GetResponse.Builder responsePb = GetResponse.newBuilder();
      for (Key key : requestKeys) {
        Entity entity = data.get(key);
        if (entity == null) {
          data.remove(key);
          continue;
        }
        responsePb.addEntity(entity);
      }
      logger.fine("all data was retrieved from memcache. finish.");
      return Pair.response(responsePb.build().toByteArray());
    }

    // MemcacheにないものだけPbを再構成して投げる
    GetRequest.Builder requestBuilder = requestPb.toBuilder();
    for (int i = requestKeys.size() - 1; 0 <= i; i--) {
      if (data.containsKey(requestKeys.get(i))) {
        requestBuilder.removeKey(i);
      }
    }
    logger.fine("key size: " + requestKeys.size() + " cache hit size: " + data.size());
    logger.fine("continue to get from datastore. ");

    // レスポンスのためにリクエストと紐付けてMapに持っておく
    byte[] requestByte = requestBuilder.build().toByteArray();
    String digest = DigestUtils.md5Hex(requestByte);
    requestKeysMap.put(digest, requestKeys);
    dataMap.put(digest, data);
    logger.fine("save data with digest: " + digest);
    return Pair.request(requestByte);

    /*
    // post_datastore_v3_Getで渡されるrequestPbは再構成後のものなので
    byte[] reconstructured = requestPb.toByteArray();
    {
    	GetRequest reconstRequest = new GetRequest();
    	reconstRequest.mergeFrom(reconstructured);
    	requestKeysMap.put(reconstRequest, requestKeys);
    	dataMap.put(reconstRequest, data);
    	Integer count = requestCountMap.get(reconstRequest);
    	if (count == null) {
    		count = 1;
    	} else {
    		count += 1;
    	}
    	requestCountMap.put(reconstRequest, count);
    }

    return Pair.request(reconstructured);
    */
  }

  /**
   * Getを行った後の動作として、前処理で抜いた分のリクエストと実際にRPCした結果をマージし返す。<br>
   * また、RPCして得られた結果についてMemcacheにキャッシュを作成する。
   * @return 処理結果 or null
   */
  @Override
  public byte[] post_datastore_v3_Get(GetRequest requestPb, GetResponse responsePb) {
    logger.fine("post_datastore_v3_Get: " + Thread.currentThread().getId() + " " + this);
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
    memcache.putAll(MemcacheKeyUtil.encode(newMap));
    logger.fine("get from datastore size: " + newMap.size());

    // ここで取れてきているのはキャッシュにないヤツだけなので再構成して返す必要がある
    byte[] requestByte = requestPb.toByteArray();
    String digest = DigestUtils.md5Hex(requestByte);
    logger.fine("digest = " + digest);
    logger.fine("dataMap size: " + dataMap.size());
    Map<Key, Entity> data = dataMap.remove(digest);
    List<Key> requestKeys = requestKeysMap.remove(digest);
    /*
    {
    	Integer count = requestCountMap.get(requestPb);
    	if (count == 1) {
    		data = dataMap.remove(requestPb);
    		requestKeys = requestKeysMap.remove(requestPb);
    		requestCountMap.put(requestPb, 0);
    	} else {
    		data = dataMap.get(requestPb);
    		requestKeys = requestKeysMap.get(requestPb);
    		requestCountMap.put(requestPb, count - 1);
    	}
    }
    */
    data.putAll(newMap);
    GetResponse.Builder responseBuilder = responsePb.toBuilder().clearEntity();
    for (Key key : requestKeys) {
      Entity entity = data.get(key);
      if (entity != null) {
        responseBuilder.addEntity(entity);
      }
    }

    return responseBuilder.build().toByteArray();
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
      memcache.putAll(MemcacheKeyUtil.encode(newMap));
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
    memcache.deleteAll(keys);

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
      MemvacheDelegate.getMemcache().putAll(MemcacheKeyUtil.encode(map));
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
