package org.thomas.peak;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import java.util.Collections;
import java.util.Properties;

// 消费者：匀速消费（削峰核心）
public class ConsumerDemo {
    private static final String BROKER = "localhost:9092";
    private static final String TOPIC = "peak_topic";
    private static final String GROUP_ID = "peak_group";

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BROKER);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);

        // 削峰关键配置 👇
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 5); // 每次最多拉 5 条
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");

        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(TOPIC));

        System.out.println("削峰消费者启动，匀速处理...");

        while (true) {
            ConsumerRecords<String, String> records = consumer.poll(100);

            for (ConsumerRecord<String, String> record : records) {
                System.out.println("正在处理：" + record.value());

                // 模拟业务慢（比如写库、调用接口）
                try { Thread.sleep(200); } catch (Exception ignored) {}
            }
        }
    }
}