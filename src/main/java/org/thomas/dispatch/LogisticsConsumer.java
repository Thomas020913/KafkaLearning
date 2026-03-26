package org.thomas.dispatch;

import org.apache.kafka.clients.consumer.*;
import java.util.Collections;
import java.util.Properties;

// 物流系统
public class LogisticsConsumer {
    private static final String BROKER = "localhost:9092";
    private static final String TOPIC = "order_topic";
    private static final String GROUP_ID = "logistics_group"; // 不同组

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BROKER);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(TOPIC));

        System.out.println("【物流系统】等待订单消息...");

        while (true) {
            ConsumerRecords<String, String> records = consumer.poll(100);
            for (ConsumerRecord<String, String> record : records) {
                System.out.println("【物流系统】创建运单：" + record.value());
            }
        }
    }
}