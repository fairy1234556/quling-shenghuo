package com.hmdp.utils;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;


//全局id
@Component
public class RedisIdWorker {
    private static final  long BEGIN_TIMESTAMP = 1640995200L;
    private static final  int COUNT_BITS = 32;

    @Resource
    private StringRedisTemplate stringRedisTemplate;


    //prefix 业务
    public long nextId(String keyPrefix){

        //1.时间戳
        LocalDateTime now = LocalDateTime.now();

        long nowSecond = now.toEpochSecond(ZoneOffset.UTC);

        long timeStamp = nowSecond - BEGIN_TIMESTAMP;

        //2.序列号
        //时间前缀
        String date = now.format(DateTimeFormatter.ofPattern("yyyyMMdd"));
        //自增
        Long count = this.stringRedisTemplate.opsForValue().increment("icr:" + keyPrefix + ":" + date);

        //时间戳左移32位
        return timeStamp << COUNT_BITS | count ;

    }

    public static void main(String[] args) {
        LocalDateTime time = LocalDateTime.of(2022,1,1,0,0,0);
        long second = time.toEpochSecond(ZoneOffset.UTC);
        System.out.println(second);
    }
}
