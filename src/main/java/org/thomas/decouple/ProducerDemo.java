package org.thomas.decouple;

import org.apache.kafka.clients.producer.*;
import java.util.Properties;

/**
 * Kafka 生产者 —— 消息发送方（解耦：只发不管谁收）
 */
public class ProducerDemo {
    // Kafka 地址
    private static final String BROKER_SERVER = "localhost:9092";
    // 主题名称
    private static final String TOPIC = "test_decouple_topic";

    public static void main(String[] args) {
        // 1. 配置生产者参数
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BROKER_SERVER);
        // key 序列化器
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        // value 序列化器
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");

        // 2. 创建生产者对象
        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        // 3. 发送消息（解耦核心：发送后不关心消费逻辑）
        for (int i = 1; i <= 5; i++) {
            String message = "解耦消息 => 订单ID：" + i;
            ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, message);

            // 异步发送
            producer.send(record, (metadata, exception) -> {
                if (exception == null) {
                    System.out.println("【生产者】消息发送成功：" + message);
                } else {
                    exception.printStackTrace();
                }
            });
        }

        // 4. 关闭资源
        producer.flush();
        producer.close();
    }
}