package com.hmdp.utils;

import cn.hutool.core.util.BooleanUtil;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

public class SimpleRedisLock implements ILock{

    private String name;
    private StringRedisTemplate stringRedisTemplate;

    public SimpleRedisLock(String name, StringRedisTemplate stringRedisTemplate) {
        this.name = name;
        this.stringRedisTemplate = stringRedisTemplate;
    }

    private static final String KEY_PREFIX = "lock:";
    private static final String ID_PREFIX = UUID.randomUUID() +"-";
    @Override
    public boolean tryLock(long timeoutSec) {

        String threadId = ID_PREFIX+ Thread.currentThread().getId();

        Boolean success = stringRedisTemplate.opsForValue()
                .setIfAbsent(KEY_PREFIX + name, threadId + "", timeoutSec, TimeUnit.SECONDS);



        return BooleanUtil.isTrue(success);
    }

    @Override
    public void unlock() {
        String threadId = ID_PREFIX+ Thread.currentThread().getId();
        String id = stringRedisTemplate.opsForValue().get(KEY_PREFIX + name);
        //线程id一致就可以释放，防止释放别人的锁
        //原子性
        if (threadId.equals(id)){
            //线程阻塞  锁被释放  其他线程拿到锁   此时阻塞结束 锁被释放 其他线程很无奈

            stringRedisTemplate.delete(KEY_PREFIX + name);
        }


    }
}
