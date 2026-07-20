package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import lombok.extern.slf4j.Slf4j;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.annotation.Before;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.aop.framework.AopContext;
import org.springframework.context.annotation.Bean;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.stream.*;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.PostConstruct;
import javax.annotation.Resource;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Slf4j
@Service
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {



    @Resource
    private ISeckillVoucherService seckillVoucherService;

    @Resource
    RedisIdWorker redisIdWorker;

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Resource
    private RedissonClient redissonClient;

//    private BlockingQueue<VoucherOrder> orderTasks = new ArrayBlockingQueue<>(1024*1024);

    //线程池
    private static final ExecutorService SECKILL_ORDER_EXECUTOR = Executors.newSingleThreadExecutor();

    //创建初始化 运行 阻塞队列
    @PostConstruct
    private void init(){

        SECKILL_ORDER_EXECUTOR.submit(new VoucherOrderHandler());
    }
    //获取redis消息队列处理
    private class VoucherOrderHandler implements Runnable{

        private String queueName="stream.orders";
        @Override
        public void run() {

            while(true){
                //死循环
                try {
                    //获取消息队列的订单 判断是否成功
                    List<MapRecord<String, Object, Object>> list =
                            stringRedisTemplate.opsForStream().read(
                                    Consumer.from("g1", "c1"),
                                    StreamReadOptions.empty().count(1).block(Duration.ofSeconds(2)),
                                    StreamOffset.create(queueName, ReadOffset.lastConsumed())
                            );
                    if (list==null||list.isEmpty()){
                        continue;
                    }
                    MapRecord<String, Object, Object> record = list.get(0);
                    Map<Object, Object> values = record.getValue();
                    VoucherOrder voucherOrder = BeanUtil.fillBeanWithMap(values, new VoucherOrder(), true);
                    handleVoucherOrder(voucherOrder);
                    //确认处理

                    stringRedisTemplate.opsForStream().acknowledge(queueName,"g1",record.getId());

                } catch (Exception e) {
                    log.error("处理订单异常",e);
                    handlePendingList();
                }
                //创建订单
            }
        }

        private void handlePendingList() {
            while(true){
                //死循环
                try {
                    //获取消息队列的订单 判断是否成功
                    List<MapRecord<String, Object, Object>> list =
                            stringRedisTemplate.opsForStream().read(
                                    Consumer.from("g1", "c1"),
                                    StreamReadOptions.empty().count(1),
                                    StreamOffset.create(queueName, ReadOffset.from("0"))
                            );
                    if (list==null||list.isEmpty()){
                        break;
                    }
                    MapRecord<String, Object, Object> record = list.get(0);
                    Map<Object, Object> values = record.getValue();
                    VoucherOrder voucherOrder = BeanUtil.fillBeanWithMap(values, new VoucherOrder(), true);
                    handleVoucherOrder(voucherOrder);
                    //确认处理

                    stringRedisTemplate.opsForStream().acknowledge(queueName,"g1",record.getId());

                } catch (Exception e) {
                    log.error("处理pending-list订单异常",e);
                    try {
                        Thread.sleep(20);
                    } catch (InterruptedException ex) {
                        ex.printStackTrace();
                    }
                }
                //创建订单
            }

        }
    }
//    private class VoucherOrderHandler implements Runnable{
//        @Override
//        public void run() {
//
//            while(true){
//                //死循环
//                try {
//                    VoucherOrder voucherOrder = orderTasks.take();
//
//                    handleVoucherOrder(voucherOrder);
//                } catch (Exception e) {
//                   log.error("处理订单异常",e);
//                }
//                //创建订单
//            }
//        }
//    }

    private void handleVoucherOrder(VoucherOrder voucherOrder) {
        Long userId = voucherOrder.getUserId();
        //一人一单
        RLock redisLock = redissonClient.getLock("lock:order:" + userId);

        boolean isLock = redisLock.tryLock();
        if (isLock){
            log.error("不允许重新下单");
        }
        try {
            proxy.createVoucherOrder(voucherOrder);

        }finally {
            redisLock.unlock();
        }

    }


    private static final DefaultRedisScript<Long> SECKILL_SCRIPT;
    static {
        SECKILL_SCRIPT = new DefaultRedisScript<>();
        SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
        SECKILL_SCRIPT.setResultType(Long.class);
    }


    private IVoucherOrderService proxy ;


    @Override
    public Result seckillVoucher(Long voucherId) {

        //lua脚本
        Long userId = UserHolder.getUser().getId();
        long orderId = redisIdWorker.nextId("order");
        //判断和发送订单消息
        Long result = stringRedisTemplate.execute(
                SECKILL_SCRIPT,
                Collections.emptyList(),
                voucherId.toString(), userId.toString(),String.valueOf(orderId)
        );
        int r = result.intValue();
        if (r !=0){
            return Result.fail(r==1?"库存不足":"不能重复下单");
        }
        //剩下的交给消息接受者
//        VoucherOrder voucherOrder = new VoucherOrder();
//
//
//        voucherOrder.setId(orderId);
//
//        voucherOrder.setUserId(userId);
//
//        voucherOrder.setVoucherId(voucherId);
//
//        //放到阻塞队列 扣库存 创建订单
//        orderTasks.add(voucherOrder);

        proxy = (IVoucherOrderService) AopContext.currentProxy();
        return Result.ok(orderId);


    }

//    @Override
//    public Result seckillVoucher(Long voucherId) {
//        //lua脚本
//        Long userId = UserHolder.getUser().getId();
//        Long result = stringRedisTemplate.execute(
//                SECKILL_SCRIPT,
//                Collections.emptyList(),
//                voucherId.toString(), userId.toString()
//        );
//        int r = result.intValue();
//        if (r !=0){
//            return Result.fail(r==1?"库存不足":"不能重复下单");
//        }
//
//        VoucherOrder voucherOrder = new VoucherOrder();
//
//        long orderId = redisIdWorker.nextId("order");
//
//        voucherOrder.setId(orderId);
//
//        voucherOrder.setUserId(userId);
//
//        voucherOrder.setVoucherId(voucherId);
//
//        //放到阻塞队列 扣库存 创建订单
//        orderTasks.add(voucherOrder);
//
//        proxy = (IVoucherOrderService) AopContext.currentProxy();
//        return Result.ok(orderId);
//
//
//    }














    @Transactional
    public void createVoucherOrder(VoucherOrder voucherOrder) {
        //一人一单
        Long userId = voucherOrder.getUserId();

        int count = query().eq("user_id", userId).eq("voucher_id",voucherOrder.getVoucherId()).count();

        if ( count > 0) {
            //已经购买过
            log.error("已经购买过了！！");
            return ;
        }


        //扣除库存 //CAS 比较之前查出的库存 防止超买问题
        boolean success = seckillVoucherService.update()
                .setSql("stock = stock - 1 ")
                .eq("voucher_id", voucherOrder.getVoucherId())
                .gt("stock",0)    //乐观锁
                .update();
        if (!success){
            log.error("库存不足！！");
            return;
        }


        //船舰订单

        save(voucherOrder);


    }


}
//        //查询
//        SeckillVoucher voucher = seckillVoucherService.getById(voucherId);
//
//        //判断日期是否开始
//        if (voucher.getBeginTime().isAfter(LocalDateTime.now())) {
//            return Result.fail("秒杀未开始！！");
//        }
//
//        //判断秒杀是否结束
//        if (voucher.getEndTime().isBefore(LocalDateTime.now())) {
//            return Result.fail("秒杀已结束！！");
//        }
//
//
//        //判断库存
//        if (voucher.getStock() < 1 ){
//            return Result.fail("库存不足！！");
//        }
//
//        return createVoucherOrder(voucherId);


//        try{
////        //同一个用户同一把锁  但是单机系统 jvm
////        synchronized(userId.toString().intern()) {
//            //spring 事务代理对象
//            IVoucherOrderService proxy = (IVoucherOrderService) AopContext.currentProxy();
//            return proxy.createVoucherOrder(voucherId);
//        }finally {
//            lock.unlock();
//        }