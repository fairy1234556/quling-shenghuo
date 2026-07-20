package com.hmdp.utils;


import cn.hutool.core.util.BooleanUtil;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.hmdp.entity.Shop;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static com.hmdp.utils.RedisConstants.*;

@Slf4j
@Component
public class CacheClient {
    private final StringRedisTemplate stringRedisTemplate;

    public CacheClient(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
    }

    public void set(String key, Object value, Long time, TimeUnit unit) {
        stringRedisTemplate.opsForValue().set(key, JSONUtil.toJsonStr(value),time,unit);
    }

    public void setWithLogicalExpire(String key, Object value, Long time, TimeUnit unit) {
        //设置逻辑过期
        RedisData redisData = new RedisData();
        redisData.setData(value);
        redisData.setExpireTime(LocalDateTime.now().plusSeconds(unit.toSeconds(time)));
        //写入Redis
        stringRedisTemplate.opsForValue().set(key, JSONUtil.toJsonStr(redisData));

    }
    //穿透
    public <R,ID> R  queryWithPassThrough(String keyPrefix , ID id, Class<R> type ,
                                          Function<ID,R> dbFallback,
                                          Long time , TimeUnit unit){
                                        //ID为参数，R为返回类型，传入函数
        String key = keyPrefix + id;

        String json = stringRedisTemplate.opsForValue().get(key);
        //命中redis
        if (StrUtil.isNotBlank(json)){
            return JSONUtil.toBean(json,type);
        }
        //命中空值
        if (json!=null){
            return null;
        }
        //查数据库
        R r=dbFallback.apply(id);
        //缓存空值
        if (r==null){
            stringRedisTemplate.opsForValue().set(key,"",CACHE_NULL_TTL,TimeUnit.MINUTES);
            return null;
        }
        this.set(key,r,time,unit);
        return r;
    }


    private static final ExecutorService CACHE_REBUILD_EXECUTOR = Executors.newFixedThreadPool (10);

    public <R,ID> R queryWithLogicalExpire(String keyPrefix, ID id, Class<R> type,
                                           Function<ID,R>dbFallback,
                                           Long time , TimeUnit unit){
        String key = keyPrefix + id;

        String json = stringRedisTemplate.opsForValue().get(key);
        //命中redis
        if (StrUtil.isBlank(json)){
            return null;
        }
        RedisData redisData =JSONUtil.toBean(json,RedisData.class);
        R r = JSONUtil.toBean((JSONObject) redisData.getData(),type);
        LocalDateTime expireTime = redisData.getExpireTime();
        if (expireTime.isAfter(LocalDateTime.now())){
            //未过期
            return r;
        }
        String lockKey = LOCK_SHOP_KEY + id;
        boolean isLock = tryLock(lockKey);
        if (isLock){
            //二次查验2
            //再次检测redis
            json = stringRedisTemplate.opsForValue().get(key);
            //命中redis
            if (StrUtil.isNotBlank(json)){
                return JSONUtil.toBean(json,type);
            }
            //命中空值
            if (json!=null){
                return null;
            }
            //开线程 重建缓存
            CACHE_REBUILD_EXECUTOR.submit(()->{
                try {
                    R r1 = dbFallback.apply(id);
                    this.setWithLogicalExpire(key,r1,time,unit);
                }
                catch (Exception e){
                    throw new RuntimeException(e);
                }finally {
                    unLock(lockKey);
                }

            });
        }
        return r;

    }

    //获取锁
    private boolean tryLock(String key){

        Boolean lock = stringRedisTemplate.opsForValue().setIfAbsent(key, "1", LOCK_SHOP_TTL, TimeUnit.MINUTES);
        return BooleanUtil.isTrue(lock);
    }
    //释放锁
    private void unLock(String key){

        stringRedisTemplate.delete(key);

    }
}
