package com.hmdp.config;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.KeyExpirationEventMessageListener;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;

@Configuration
public class RedisConfiguration {
    RedisConfiguration(){
    }
    @Autowired
    private RedisConnectionFactory redisConnectionFactory;

    // 创建一个 RedisMessageListenerContainer 对象
    @Bean
    public RedisMessageListenerContainer redisMessageListenerContainer() {
        RedisMessageListenerContainer redisMessageListenerContainer = new RedisMessageListenerContainer();
        redisMessageListenerContainer.setConnectionFactory(redisConnectionFactory);
        return redisMessageListenerContainer;
    }

    // 创建一个 KeyExpirationEventMessageListener 的子类
    @Bean
    public KeyExpirationEventMessageListener keyExpiredListener() {
        return new KeyExpirationEventMessageListener(redisMessageListenerContainer()) {
            // 重写 onMessage 方法，处理过期事件的逻辑
            @Override
            public void onMessage(Message message, byte[] pattern) {
                // 获取过期的 key
                String expiredKey = message.toString();
                System.out.println("过期 key: " + expiredKey);
                // 根据 key 的前缀或者后缀判断是否是抢购成功的用户
                if (expiredKey.startsWith("user:") || expiredKey.endsWith(":user")) {
                    // 从 key 中解析出用户 ID 和商品 ID
                    String[] parts = expiredKey.split(":");
                    String userId = parts[1];
                    String productId = parts[2];
                    // 判断用户是否已经完成付款，如果没有，则退还资格并更新库存
                    if (!checkPayment(userId, productId)) {
                        returnQualification(userId, productId);
                        updateStock(productId);
                    }
                }
            }

            // 模拟检查用户是否已经完成付款的方法
            private boolean checkPayment(String userId, String productId) {
                // 这里可以调用数据库或者第三方支付平台的接口，判断用户是否已经付款
                // 这里为了简单起见，假设用户都没有付款
                return false;
            }

            // 模拟退还用户抢购资格的方法
            private void returnQualification(String userId, String productId) {
                // 这里可以调用数据库或者缓存的接口，将用户从抢购成功的列表中移除
                System.out.println("退还用户 " + userId + " 的抢购资格");
            }

            // 模拟更新商品库存的方法
            private void updateStock(String productId) {
                // 这里可以调用数据库或者缓存的接口，将商品的库存加一
                System.out.println("更新商品 " + productId + " 的库存");
            }
        };
    }
}
